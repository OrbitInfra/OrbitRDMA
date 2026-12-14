//! Shared receive queue backed by the same zero-allocation O(1) [`SlotRing`].
#![forbid(unsafe_code)]

use crate::core::device::{PdInner, ProtectionDomain};
use crate::core::ring::{NONE, SlotOp, SlotRing};
use crate::core::wr::{Completed, CompletionStatus, Cqe, Sge};
use crate::resource::{Cleanup, Fault, Owner, Result};
use crate::{Error, sys};
use std::sync::{Arc, Mutex};

struct SrqNative {
    pd: Arc<PdInner>,
    srq: Option<sys::shared::Srq>,
    destroy: sys::shared::DestroySrq,
}

impl Cleanup for SrqNative {
    fn cleanup(&mut self) -> std::result::Result<(), Fault> {
        sys::destroy(&mut self.srq, "ibv_destroy_srq", self.destroy)?;
        self.pd.budget.release_shared_rq();
        Ok(())
    }
}

struct SrqInner<T> {
    api: &'static sys::Native,
    native: Owner<SrqNative>,
    ring: SlotRing<T>,
    attached: usize,
}

/// A shared receive queue usable across multiple RC QPs on the same PD.
///
/// Uses a fixed-capacity O(1) [`SlotRing`] with a dedicated `tag` so CQE
/// dispatch is O(1) with zero heap allocations.
pub struct SharedReceiveQueue<T> {
    inner: Arc<Mutex<SrqInner<T>>>,
    depth: u32,
}

impl<T> Clone for SharedReceiveQueue<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            depth: self.depth,
        }
    }
}

/// Tag reserved for SRQ work request IDs so QPs can distinguish SRQ receives in O(1).
pub(crate) const SRQ_TAG: u16 = u16::MAX;

impl ProtectionDomain {
    /// Create a shared receive queue with `depth` receive slots.
    pub fn create_srq<T>(&self, depth: u32) -> Result<SharedReceiveQueue<T>> {
        if depth == 0 || depth > self.inner.caps.max_srq_wr {
            return Err(Error::Invalid("SRQ depth"));
        }
        let (api, _, pd) = self.inner.native()?;
        self.inner.budget.reserve_shared_rq()?;
        let (srq, destroy, enough) = match api.create_srq(pd, depth) {
            Ok(v) => v,
            Err(err) => {
                self.inner.budget.release_shared_rq();
                return Err(err);
            }
        };
        let mut native = Owner::new(SrqNative {
            pd: self.inner.clone(),
            srq: Some(srq),
            destroy,
        });
        if !enough {
            return Err(native.rollback(Error::Unsupported("requested SRQ depth")));
        }
        let ring = match SlotRing::new(depth as usize, SRQ_TAG) {
            Ok(r) => r,
            Err(err) => return Err(native.rollback(err)),
        };
        Ok(SharedReceiveQueue {
            inner: Arc::new(Mutex::new(SrqInner {
                api,
                native,
                ring,
                attached: 0,
            })),
            depth,
        })
    }
}

impl<T> SharedReceiveQueue<T> {
    #[inline]
    pub const fn depth(&self) -> u32 {
        self.depth
    }

    pub fn in_flight(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .ring
            .in_flight()
    }

    /// Post one registered receive buffer onto this shared receive queue.
    ///
    /// Returns `Ok((wr_id, uncertain))`. On a proven rejection (`accepted == 0`),
    /// returns `Err((error, token))` with the caller's token intact. On an
    /// uncertain post, retains the token inside the fenced ring and returns `uncertain = true`.
    pub fn post_recv(&self, sge: Sge, token: T) -> std::result::Result<(u64, bool), (Error, T)> {
        if sge.len == 0 || sge.addr.checked_add(u64::from(sge.len)).is_none() {
            return Err((Error::Invalid("SRQ receive range"), token));
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let srq = match guard.native.get().and_then(|n| n.srq.ok_or(Error::Closed)) {
            Ok(srq) => srq,
            Err(e) => return Err((e, token)),
        };
        let pd = match guard.native.get() {
            Ok(n) => n.pd.clone(),
            Err(e) => return Err((e, token)),
        };
        if let Err(e) = pd.budget.reserve_payload(sge.len as usize, true) {
            return Err((e, token));
        }
        let (idx, wr_id) = match guard
            .ring
            .reserve_one(SlotOp::Receive, sge.len, true, NONE, token)
        {
            Ok(pair) => pair,
            Err((e, token)) => {
                pd.budget.release_payload(sge.len as usize, true);
                return Err((e, token));
            }
        };
        let api = guard.api;
        let receipt = match api.post_srq(srq, wr_id, sge.addr, sge.len, sge.lkey) {
            Ok(r) => r,
            Err(e) => {
                let tok = guard
                    .ring
                    .commit_one(idx, Some(false))
                    .expect("reserved slot has token");
                pd.budget.release_payload(sge.len as usize, true);
                return Err((e, tok));
            }
        };
        match (receipt.code, receipt.accepted) {
            (0, Some(1)) => {
                guard.ring.commit_one(idx, Some(true));
                Ok((wr_id, false))
            }
            (code, Some(0)) => {
                let tok = guard
                    .ring
                    .commit_one(idx, Some(false))
                    .expect("reserved slot has token");
                pd.budget.release_payload(sge.len as usize, true);
                Err((
                    Error::Native {
                        operation: "ibv_post_srq_recv",
                        code,
                    },
                    tok,
                ))
            }
            (_, _) => {
                // Uncertain: keep token and budget retained in fenced ring; report uncertain=true.
                guard.ring.commit_one(idx, None);
                Ok((wr_id, true))
            }
        }
    }

    pub(crate) fn attach(&self, pd: &Arc<PdInner>) -> Result<(sys::shared::Srq, u32)> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let native = guard.native.get()?;
        if !Arc::ptr_eq(&native.pd, pd) {
            return Err(Error::Invalid("foreign SRQ protection domain"));
        }
        let srq = native.srq.ok_or(Error::Closed)?;
        guard.attached += 1;
        Ok((srq, self.depth))
    }

    pub(crate) fn detach(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.attached = guard.attached.saturating_sub(1);
    }

    /// Dispatch a CQE whose `WrId::tag` equals [`SRQ_TAG`].
    pub(crate) fn complete_cqe(&self, cqe: Cqe) -> Result<Completed<T>> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let pd = guard.native.get()?.pd.clone();
        if !cqe.is_success() {
            let r = guard.ring.complete_error(cqe.wr_id)?;
            pd.budget.release_payload(r.length as usize, true);
            return Ok(Completed {
                wr_id: r.wr_id,
                op: r.op,
                status: CompletionStatus::Error {
                    status: cqe.status,
                    vendor_err: cqe.vendor_err,
                    remote_effect_unknown: false,
                },
                token: r.token,
            });
        }
        let (op, expected_len, _) = guard.ring.peek(cqe.wr_id)?;
        let write_with_imm = sys::Native::is_recv_rdma_with_imm(cqe.opcode);
        if (!write_with_imm && cqe.opcode != sys::Native::expected_wc_opcode(op))
            || (write_with_imm && cqe.imm.is_none())
            || (!write_with_imm && cqe.bytes > expected_len)
        {
            return Err(Error::Invalid("malformed SRQ completion"));
        }
        let mut out = None;
        guard.ring.complete_success(cqe.wr_id, |r| {
            pd.budget.release_payload(r.length as usize, true);
            out = Some(Completed {
                wr_id: r.wr_id,
                op: r.op,
                status: CompletionStatus::Success {
                    bytes: if write_with_imm { 0 } else { cqe.bytes },
                    imm: cqe.imm,
                    write_with_imm,
                    invalidated_rkey: cqe.invalidated_rkey,
                    source_qp: None,
                },
                token: r.token,
            });
        })?;
        out.ok_or(Error::Invalid("missing SRQ completion slot"))
    }

    /// Destroy the SRQ (fails with `Error::Busy` if QPs are still attached) and drain remaining slots.
    pub fn close(&self) -> Result<Vec<Completed<T>>> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.attached != 0 {
            return Err(Error::Busy);
        }
        let pd = guard.native.get()?.pd.clone();
        guard.native.release()?;
        let mut drained = Vec::new();
        guard.ring.drain(|r| {
            pd.budget.release_payload(r.length as usize, true);
            drained.push(Completed {
                wr_id: r.wr_id,
                op: r.op,
                status: CompletionStatus::Drained {
                    remote_effect_unknown: false,
                },
                token: r.token,
            });
        });
        Ok(drained)
    }
}
