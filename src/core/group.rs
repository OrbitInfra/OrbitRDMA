//! Shared completion group with O(1) direct array dispatch (zero HashMap).
//!
//! Each member QP is assigned a 16-bit slot index `tag` encoded into bits `[48..64)`
//! of every `wr_id`. On completion, `CqGroup::poll` indexes directly into
//! `self.members[tag]` and verifies `cqe.qpn == member.qp.qpn()`, avoiding
//! SipHash lookups entirely on the hot path.
#![forbid(unsafe_code)]

use crate::core::cq::CompletionQueue;
use crate::core::device::ProtectionDomain;
use crate::core::qp::{Init, Qp, QpBuilder, Rts};
use crate::core::ring::WrId;
use crate::core::srq::SRQ_TAG;
use crate::core::wr::{Completed, Cqe, PostOutcome, RecvWr, SendWr};
use crate::resource::Result;
use crate::{ConnectionParams, Error, QueueCapabilities};

/// Stable handle identifying one member QP inside a [`CqGroup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MemberId {
    slot: u16,
    generation: u32,
    qpn: u32,
}

impl MemberId {
    #[inline]
    pub const fn qpn(self) -> u32 {
        self.qpn
    }
}

enum MemberQp<T> {
    Init(Qp<Init, T>),
    Rts(Qp<Rts, T>),
}

struct MemberSlot<T> {
    generation: u32,
    reserved_cqes: u32,
    qp: Option<MemberQp<T>>,
}

/// Multiple RC QPs sharing one physical CQ and one poller with O(1) dispatch.
pub struct CqGroup<T> {
    pd: ProtectionDomain,
    cq: CompletionQueue,
    members: Vec<MemberSlot<T>>,
    reserved: u32,
    fenced: bool,
}

impl ProtectionDomain {
    /// Create a shared completion group backed by one CQ of `capacity` entries.
    pub fn create_cq_group<T>(&self, capacity: u32, with_channel: bool) -> Result<CqGroup<T>> {
        let cq = self.create_cq_inner(capacity, with_channel, true)?;
        Ok(CqGroup {
            pd: self.clone(),
            cq,
            members: Vec::new(),
            reserved: 0,
            fenced: false,
        })
    }
}

impl<T> CqGroup<T> {
    /// Add a new member QP in `Init` state sharing this group's CQ.
    pub fn add(&mut self, builder: QpBuilder<T>) -> Result<MemberId> {
        if self.fenced {
            return Err(Error::Closed);
        }
        let needed = builder
            .send_depth
            .checked_add(builder.recv_depth)
            .filter(|&n| n <= self.cq.capacity().saturating_sub(self.reserved))
            .ok_or(Error::Exhausted("shared CQ reservations"))?;

        // Reuse a vacant member slot if available, otherwise append.
        let slot_idx = if let Some(idx) = self.members.iter().position(|m| m.qp.is_none()) {
            idx
        } else {
            let idx = self.members.len();
            if idx >= SRQ_TAG as usize {
                return Err(Error::Exhausted("shared CQ members"));
            }
            self.members
                .try_reserve(1)
                .map_err(|_| Error::Exhausted("shared CQ members"))?;
            self.members.push(MemberSlot {
                generation: 0,
                reserved_cqes: 0,
                qp: None,
            });
            idx
        };

        let tag = slot_idx as u16;
        let qp = builder.build_with_cq(&self.pd, &self.cq, &self.cq, tag)?;
        let qpn = qp.qpn();
        let slot = &mut self.members[slot_idx];
        let generation = slot.generation.wrapping_add(1).max(1);
        slot.generation = generation;
        slot.reserved_cqes = needed;
        slot.qp = Some(MemberQp::Init(qp));
        self.reserved += needed;

        Ok(MemberId {
            slot: tag,
            generation,
            qpn,
        })
    }

    #[inline]
    fn slot_mut(&mut self, id: MemberId) -> Result<&mut MemberSlot<T>> {
        let slot = self
            .members
            .get_mut(id.slot as usize)
            .ok_or(Error::Invalid("stale shared CQ member"))?;
        if slot.generation != id.generation || slot.qp.is_none() {
            return Err(Error::Invalid("stale shared CQ member"));
        }
        Ok(slot)
    }

    pub fn params(&mut self, id: MemberId) -> Result<ConnectionParams> {
        match self.slot_mut(id)?.qp.as_ref() {
            Some(MemberQp::Init(q)) => Ok(q.params()),
            Some(MemberQp::Rts(q)) => Ok(q.params()),
            None => Err(Error::Closed),
        }
    }

    pub fn capabilities(&mut self, id: MemberId) -> Result<QueueCapabilities> {
        match self.slot_mut(id)?.qp.as_ref() {
            Some(MemberQp::Init(q)) => Ok(q.capabilities()),
            Some(MemberQp::Rts(q)) => Ok(q.capabilities()),
            None => Err(Error::Closed),
        }
    }

    /// Connect an `Init` member QP to its peer, transitioning it to `Rts`.
    pub fn connect(&mut self, id: MemberId, peer: &ConnectionParams) -> Result<()> {
        let slot = self.slot_mut(id)?;
        let qp = slot.qp.take().ok_or(Error::Closed)?;
        match qp {
            MemberQp::Init(init) => match init.connect(peer) {
                Ok(rts) => {
                    slot.qp = Some(MemberQp::Rts(rts));
                    Ok(())
                }
                Err(err) => {
                    let freed = std::mem::take(&mut slot.reserved_cqes);
                    self.reserved -= freed;
                    Err(err)
                }
            },
            MemberQp::Rts(rts) => {
                slot.qp = Some(MemberQp::Rts(rts));
                Err(Error::Invalid("QP is already connected"))
            }
        }
    }

    /// Borrow a connected `Rts` member QP directly for zero-overhead posting.
    #[inline]
    pub fn qp_mut(&mut self, id: MemberId) -> Result<&mut Qp<Rts, T>> {
        if self.fenced {
            return Err(Error::Closed);
        }
        match self.slot_mut(id)?.qp.as_mut() {
            Some(MemberQp::Rts(q)) => Ok(q),
            Some(MemberQp::Init(_)) => Err(Error::Invalid("QP has not reached RTS")),
            None => Err(Error::Closed),
        }
    }

    /// Convenience zero-alloc single send on a connected member QP.
    #[inline]
    pub fn post_send_one(
        &mut self,
        id: MemberId,
        wr: SendWr<'_>,
        token: T,
    ) -> std::result::Result<(u64, PostOutcome), (Error, T)> {
        match self.qp_mut(id) {
            Ok(qp) => qp.post_send_one(wr, token),
            Err(e) => Err((e, token)),
        }
    }

    /// Convenience zero-alloc single receive on an `Init` or `Rts` member QP.
    #[inline]
    pub fn post_recv_one(
        &mut self,
        id: MemberId,
        wr: RecvWr<'_>,
        token: T,
    ) -> std::result::Result<(u64, PostOutcome), (Error, T)> {
        if self.fenced {
            return Err((Error::Closed, token));
        }
        match self.slot_mut(id) {
            Ok(slot) => match slot.qp.as_mut() {
                Some(MemberQp::Init(q)) => q.post_recv_one(wr, token),
                Some(MemberQp::Rts(q)) => q.post_recv_one(wr, token),
                None => Err((Error::Closed, token)),
            },
            Err(e) => Err((e, token)),
        }
    }

    /// Poll up to 32 CQEs and route each completion in O(1) via `WrId::tag`.
    #[inline]
    pub fn poll(&mut self, mut on_done: impl FnMut(MemberId, Completed<T>)) -> Result<usize> {
        let mut cqes = [Cqe::default(); 32];
        let count = self
            .cq
            .poll(&mut cqes)
            .inspect_err(|_| self.fenced = true)?;
        let mut first_err = None;
        for &cqe in &cqes[..count] {
            let tag = WrId::tag(cqe.wr_id) as usize;
            let dispatched = match self.members.get_mut(tag) {
                Some(slot) => match slot.qp.as_mut() {
                    Some(MemberQp::Rts(qp)) => {
                        let id = MemberId {
                            slot: tag as u16,
                            generation: slot.generation,
                            qpn: qp.qpn(),
                        };
                        qp.complete_cqe(cqe, |done| on_done(id, done))
                    }
                    _ => Err(Error::Invalid("completion for non-RTS or closed member")),
                },
                None => Err(Error::Invalid("foreign shared CQ tag")),
            };
            if let Err(err) = dispatched {
                self.fenced = true;
                first_err.get_or_insert(err);
            }
        }
        first_err.map_or(Ok(count), Err)
    }

    /// Asynchronously wait on the shared CQ's completion channel and dispatch completions in O(1).
    #[cfg(feature = "tokio")]
    pub async fn wait_progress_async(
        &mut self,
        mut on_done: impl FnMut(MemberId, Completed<T>),
    ) -> Result<usize> {
        loop {
            let n = self.poll(&mut on_done)?;
            if n > 0 {
                return Ok(n);
            }
            self.cq.arm()?;
            let n = self.poll(&mut on_done)?;
            if n > 0 {
                return Ok(n);
            }
            self.cq.wait_event_async().await?;
        }
    }

    /// Close one member QP and return any drained tokens.
    pub fn close_member(&mut self, id: MemberId) -> Result<Vec<Completed<T>>> {
        let slot = self.slot_mut(id)?;
        let qp = slot.qp.take().ok_or(Error::Closed)?;
        let freed = std::mem::take(&mut slot.reserved_cqes);
        self.reserved -= freed;
        let drained = match qp {
            MemberQp::Init(q) => q.close()?,
            MemberQp::Rts(q) => q.close()?,
        };
        Ok(drained)
    }

    /// Close every member QP first, then destroy the shared CQ.
    pub fn close(mut self) -> Result<Vec<Completed<T>>> {
        self.fenced = true;
        let mut drained = Vec::new();
        for slot in &mut self.members {
            if let Some(qp) = slot.qp.take() {
                let mut d = match qp {
                    MemberQp::Init(q) => q.close()?,
                    MemberQp::Rts(q) => q.close()?,
                };
                drained.append(&mut d);
                self.reserved -= slot.reserved_cqes;
                slot.reserved_cqes = 0;
            }
        }
        self.cq.close()?;
        Ok(drained)
    }
}
