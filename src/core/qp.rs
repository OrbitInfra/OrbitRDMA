//! Type-State RC Queue Pair (`Qp<Init, T>` -> `Qp<Rts, T>`) with zero-allocation
//! O(1) slot rings and unified work-request submission.
#![forbid(unsafe_code)]

use crate::core::cq::{CompletionQueue, CqAnchor};
use crate::core::device::{PdInner, ProtectionDomain};
use crate::core::mr::{MemoryRegion, MemoryWindow};
use crate::core::ring::{NONE, SlotOp, SlotRing, WrId};
use crate::core::srq::{SRQ_TAG, SharedReceiveQueue};
use crate::core::wr::{
    Completed, CompletionStatus, Cqe, PostOutcome, RecvWr, SendFlags, SendOp, SendWr,
};
use crate::resource::{Cleanup, Fault, Owner, Result};
use crate::{ConnectionParams, Error, QueueCapabilities, RemoteAccess, sys};
use std::io::{Read, Write};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

const STACK_CAP: usize = 32;

/// Small stack-backed buffer (`<= 32` elements zero-alloc, bounded `Vec` fallback above 32).
enum SmallBuf<V: Copy + Default> {
    Stack { buf: [V; STACK_CAP], len: usize },
    Heap(Vec<V>),
}

impl<V: Copy + Default> SmallBuf<V> {
    #[inline]
    fn with_len(n: usize) -> Result<Self> {
        if n <= STACK_CAP {
            Ok(Self::Stack {
                buf: [V::default(); STACK_CAP],
                len: n,
            })
        } else {
            let mut v = Vec::new();
            v.try_reserve_exact(n)
                .map_err(|_| Error::Exhausted("work request batch storage"))?;
            v.resize(n, V::default());
            Ok(Self::Heap(v))
        }
    }

    #[inline]
    fn as_slice(&self) -> &[V] {
        match self {
            Self::Stack { buf, len } => &buf[..*len],
            Self::Heap(v) => v,
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [V] {
        match self {
            Self::Stack { buf, len } => &mut buf[..*len],
            Self::Heap(v) => v,
        }
    }
}

/// Shared commit helper for every single-WR post (send, recv, window bind/inv).
#[inline]
fn finish_single_post<T>(
    ring: &mut SlotRing<T>,
    idx: u16,
    wr_id: u64,
    op_name: &'static str,
    receipt: Result<sys::transfer::PostReceipt>,
    on_rollback: impl FnOnce(),
) -> std::result::Result<(u64, PostOutcome), (Error, T)> {
    let receipt = match receipt {
        Ok(r) => r,
        Err(err) => {
            let tok = ring
                .commit_one(idx, Some(false))
                .expect("reserved slot has token");
            on_rollback();
            return Err((err, tok));
        }
    };
    match (receipt.code, receipt.accepted) {
        (0, Some(1)) => {
            ring.commit_one(idx, Some(true));
            Ok((
                wr_id,
                PostOutcome {
                    accepted: 1,
                    rejected: 0,
                    uncertain: false,
                    code: 0,
                },
            ))
        }
        (code, Some(0)) => {
            let tok = ring
                .commit_one(idx, Some(false))
                .expect("reserved slot has token");
            on_rollback();
            Err((
                Error::Native {
                    operation: op_name,
                    code,
                },
                tok,
            ))
        }
        (code, _) => {
            ring.commit_one(idx, None);
            Ok((
                wr_id,
                PostOutcome {
                    accepted: 1,
                    rejected: 0,
                    uncertain: true,
                    code,
                },
            ))
        }
    }
}

/// Type-state marker: QP is in `INIT` (ready to pre-post receives and connect).
pub struct Init;

/// Type-state marker: QP is in `RTS` (ready for full RDMA READ/WRITE/SEND/RECV).
pub struct Rts;

/// Builder for creating a `Qp<Init, T>` with negotiated capabilities.
pub struct QpBuilder<T> {
    pub send_depth: u32,
    pub recv_depth: u32,
    pub max_sge: u32,
    pub max_inline_data: u32,
    pub read_depth: u8,
    pub signal_interval: u32,
    pub psn: u32,
    pub remote_atomics: bool,
    pub event_channel: bool,
    srq: Option<SharedReceiveQueue<T>>,
}

impl<T> Default for QpBuilder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> QpBuilder<T> {
    pub fn new() -> Self {
        Self {
            send_depth: 64,
            recv_depth: 64,
            max_sge: 1,
            max_inline_data: 0,
            read_depth: 16,
            signal_interval: 1,
            psn: 0,
            remote_atomics: false,
            event_channel: false,
            srq: None,
        }
    }

    pub fn send_depth(mut self, depth: u32) -> Self {
        self.send_depth = depth;
        self
    }

    pub fn recv_depth(mut self, depth: u32) -> Self {
        self.recv_depth = depth;
        self
    }

    pub fn max_sge(mut self, max_sge: u32) -> Self {
        self.max_sge = max_sge;
        self
    }

    pub fn max_inline_data(mut self, bytes: u32) -> Self {
        self.max_inline_data = bytes;
        self
    }

    pub fn read_depth(mut self, depth: u8) -> Self {
        self.read_depth = depth;
        self
    }

    pub fn signal_interval(mut self, interval: u32) -> Self {
        self.signal_interval = interval;
        self
    }

    pub fn psn(mut self, psn: u32) -> Self {
        self.psn = psn;
        self
    }

    pub fn remote_atomics(mut self, enabled: bool) -> Self {
        self.remote_atomics = enabled;
        self
    }

    pub fn with_event_channel(mut self, enabled: bool) -> Self {
        self.event_channel = enabled;
        self
    }

    pub fn with_srq(mut self, srq: SharedReceiveQueue<T>) -> Self {
        self.srq = Some(srq);
        self
    }

    /// Build a standalone RC QP owning its own private [`CompletionQueue`].
    pub fn build(self, pd: &ProtectionDomain) -> Result<Qp<Init, T>> {
        let cq_depth = self
            .send_depth
            .checked_add(self.srq.as_ref().map_or(self.recv_depth, |s| s.depth()))
            .ok_or(Error::Invalid("completion queue depth"))?;
        let cq = pd.create_cq(cq_depth, self.event_channel)?;
        let anchor = cq.anchor();
        self.build_with_anchors(pd, Some(cq), anchor.clone(), anchor, 0)
    }

    /// Build an RC QP attached to caller-owned send/receive [`CompletionQueue`]s.
    pub fn build_with_cq(
        self,
        pd: &ProtectionDomain,
        send_cq: &CompletionQueue,
        recv_cq: &CompletionQueue,
        tag: u16,
    ) -> Result<Qp<Init, T>> {
        if tag == SRQ_TAG {
            return Err(Error::Invalid("reserved SRQ queue tag"));
        }
        let send_anchor = send_cq.anchor();
        let recv_anchor = recv_cq.anchor();
        if !Arc::ptr_eq(send_anchor.pd(), &pd.inner) || !Arc::ptr_eq(recv_anchor.pd(), &pd.inner) {
            return Err(Error::Invalid("foreign CQ protection domain"));
        }
        send_anchor.is_live()?;
        recv_anchor.is_live()?;
        self.build_with_anchors(pd, None, send_anchor, recv_anchor, tag)
    }

    pub(crate) fn build_with_anchors(
        self,
        pd: &ProtectionDomain,
        owned_cq: Option<CompletionQueue>,
        send_cq: Arc<CqAnchor>,
        recv_cq: Arc<CqAnchor>,
        tag: u16,
    ) -> Result<Qp<Init, T>> {
        let caps = pd.capabilities();
        if self.remote_atomics && (!caps.remote_atomics || self.read_depth == 0) {
            return Err(Error::Unsupported("RC atomic operations"));
        }
        if self.max_sge == 0 || self.max_sge > caps.max_sge {
            return Err(Error::Unsupported("requested QP scatter/gather limit"));
        }
        if self.psn > 0xff_ffff
            || self.send_depth == 0
            || self.recv_depth == 0
            || self.signal_interval == 0
            || self.send_depth.max(self.recv_depth) > caps.max_qp_wr
        {
            return Err(Error::Invalid("RC queue configuration"));
        }
        pd.verify_port()?;
        let (api, _, raw_pd) = pd.inner.native()?;

        let sq = SlotRing::new(self.send_depth as usize, tag)?;
        let rq = if self.srq.is_none() {
            Some(SlotRing::new(self.recv_depth as usize, tag)?)
        } else {
            None
        };
        let (srq_handle, srq_attached) = match &self.srq {
            Some(srq) => {
                let (h, counter) = srq.attach(&pd.inner)?;
                (Some(h), Some(counter))
            }
            None => (None, None),
        };
        if let Err(err) = pd.inner.budget.reserve_qp() {
            if let Some(counter) = srq_attached {
                counter.fetch_sub(1, Ordering::AcqRel);
            }
            return Err(err);
        }
        let mut native = Owner::new(QpNative {
            pd: pd.inner.clone(),
            api,
            qp: None,
            _send_cq: send_cq.clone(),
            _recv_cq: recv_cq.clone(),
            srq_attached,
            #[cfg(feature = "cm")]
            cm: None,
        });
        let creation = sys::Creation {
            send_depth: self.send_depth,
            receive_depth: self.recv_depth,
            max_sge: self.max_sge,
            max_inline_data: self.max_inline_data,
            srq: srq_handle,
            kind: sys::ffi::IBV_QPT_RC,
        };
        let init = (|| {
            let (qp, qpn, granted) =
                api.qp(raw_pd, send_cq.raw_cq(), recv_cq.raw_cq(), creation)?;
            native.get_mut()?.qp = Some(qp);
            if !creation.satisfied_by(granted) {
                return Err(Error::Unsupported("requested QP capabilities"));
            }
            let port = pd.port();
            let local = ConnectionParams {
                qpn,
                psn: self.psn,
                link: port.link,
                lid: port.lid,
                gid: port.gid,
                mtu: port.mtu,
                initiator_depth: self.read_depth.min(caps.max_initiator_depth),
                responder_depth: self.read_depth.min(caps.max_responder_depth),
            };
            local.validate(port.link)?;
            let access = sys::RC_READ_WRITE
                | if self.remote_atomics {
                    sys::ffi::IBV_ACCESS_REMOTE_ATOMIC
                } else {
                    0
                };
            api.init(qp, port.number, access)?;
            Ok((local, granted))
        })();
        let (local, granted) = match init {
            Ok(v) => v,
            Err(err) => return Err(native.rollback(err)),
        };

        Ok(Qp {
            native,
            owned_cq,
            sq,
            rq,
            srq: self.srq,
            local,
            peer: None,
            caps: granted,
            signal_interval: self.signal_interval,
            max_sge: self.max_sge,
            atomics: self.remote_atomics,
            last_read: false,
            _state: PhantomData,
        })
    }
}

struct QpNative {
    pd: Arc<PdInner>,
    api: &'static sys::Native,
    qp: Option<sys::Qp>,
    _send_cq: Arc<CqAnchor>,
    _recv_cq: Arc<CqAnchor>,
    srq_attached: Option<Arc<AtomicUsize>>,
    #[cfg(feature = "cm")]
    cm: Option<sys::cm::Endpoint>,
}

impl Cleanup for QpNative {
    fn cleanup(&mut self) -> std::result::Result<(), Fault> {
        sys::destroy(&mut self.qp, "ibv_destroy_qp", self.api.ibv_destroy_qp)?;
        #[cfg(feature = "cm")]
        self.cm.take();
        if let Some(attached) = self.srq_attached.take() {
            attached.fetch_sub(1, Ordering::AcqRel);
        }
        self.pd.budget.release_qp();
        Ok(())
    }
}

/// Type-State reliable connected queue pair (`Qp<Init, T>` or `Qp<Rts, T>`).
pub struct Qp<S, T> {
    native: Owner<QpNative>,
    owned_cq: Option<CompletionQueue>,
    sq: SlotRing<T>,
    rq: Option<SlotRing<T>>,
    srq: Option<SharedReceiveQueue<T>>,
    local: ConnectionParams,
    peer: Option<ConnectionParams>,
    caps: QueueCapabilities,
    signal_interval: u32,
    max_sge: u32,
    atomics: bool,
    last_read: bool,
    _state: PhantomData<S>,
}

impl<S, T> Qp<S, T> {
    #[inline]
    pub const fn params(&self) -> ConnectionParams {
        self.local
    }

    #[inline]
    pub const fn capabilities(&self) -> QueueCapabilities {
        self.caps
    }

    #[inline]
    pub const fn qpn(&self) -> u32 {
        self.local.qpn
    }

    #[inline]
    pub fn send_in_flight(&self) -> usize {
        self.sq.in_flight()
    }

    #[inline]
    pub fn recv_in_flight(&self) -> usize {
        self.rq.as_ref().map_or(0, SlotRing::in_flight)
    }

    #[inline]
    pub fn cq_mut(&mut self) -> Option<&mut CompletionQueue> {
        self.owned_cq.as_mut()
    }

    #[inline]
    fn live_qp(&self) -> Result<(&'static sys::Native, sys::Qp, Arc<PdInner>)> {
        let d = self.native.get()?;
        Ok((d.api, d.qp.ok_or(Error::Closed)?, d.pd.clone()))
    }

    /// Post one receive work request (legal in both `Init` and `Rts` per IB spec).
    #[inline]
    pub fn post_recv_one(
        &mut self,
        wr: RecvWr<'_>,
        token: T,
    ) -> std::result::Result<(u64, PostOutcome), (Error, T)> {
        if wr.sges.is_inline() || wr.sges.sge_count() > self.max_sge as usize {
            return Err((Error::Invalid("receive SGE configuration"), token));
        }
        let len = match wr.sges.total_len() {
            Ok(n) => n,
            Err(e) => return Err((e, token)),
        };
        let (api, qp, pd) = match self.live_qp() {
            Ok(v) => v,
            Err(e) => return Err((e, token)),
        };
        let Some(rq) = self.rq.as_mut() else {
            return Err((
                Error::Invalid("post receives on the shared receive queue"),
                token,
            ));
        };
        if let Err(e) = pd.budget.reserve_payload(len as usize, true) {
            return Err((e, token));
        }
        let (idx, wr_id) = match rq.reserve_one(SlotOp::Receive, len, true, NONE, token) {
            Ok(pair) => pair,
            Err((e, token)) => {
                pd.budget.release_payload(len as usize, true);
                return Err((e, token));
            }
        };
        let receipt = api.post_recv_core(qp, &[wr_id], &[wr]);
        finish_single_post(rq, idx, wr_id, "ibv_post_recv", receipt, || {
            pd.budget.release_payload(len as usize, true);
        })
    }

    /// Post a chained batch of receive work requests (zero heap allocation for `<= 32` WRs).
    pub fn post_recv(
        &mut self,
        wrs: &[RecvWr<'_>],
        tokens: &mut [Option<T>],
    ) -> Result<PostOutcome> {
        let n = wrs.len();
        if n == 0 || tokens.len() != n {
            return Err(Error::Invalid("receive batch length mismatch"));
        }
        let (api, qp, pd) = self.live_qp()?;
        let rq = self
            .rq
            .as_mut()
            .ok_or(Error::Invalid("post receives on the shared receive queue"))?;
        rq.check_capacity(n)?;
        let mut lengths = SmallBuf::<u32>::with_len(n)?;
        let mut total_bytes = 0usize;
        for (i, wr) in wrs.iter().enumerate() {
            if wr.sges.is_inline() || wr.sges.sge_count() > self.max_sge as usize {
                return Err(Error::Invalid("receive SGE configuration"));
            }
            if tokens[i].is_none() {
                return Err(Error::Invalid("missing receive token"));
            }
            let len = wr.sges.total_len()?;
            total_bytes = total_bytes
                .checked_add(len as usize)
                .ok_or(Error::Invalid("receive batch byte overflow"))?;
            lengths.as_mut_slice()[i] = len;
        }
        let mut indices = SmallBuf::<u16>::with_len(n)?;
        let mut ids = SmallBuf::<u64>::with_len(n)?;
        pd.budget.reserve_payload_batch(n, total_bytes, true)?;
        for (i, slot) in tokens.iter_mut().enumerate().take(n) {
            let tok = slot.take().expect("validated above");
            let (idx, id) = rq
                .reserve_one(SlotOp::Receive, lengths.as_slice()[i], true, NONE, tok)
                .map_err(|(e, _)| e)?;
            indices.as_mut_slice()[i] = idx;
            ids.as_mut_slice()[i] = id;
        }
        let receipt = match api.post_recv_core(qp, ids.as_slice(), wrs) {
            Ok(r) => r,
            Err(err) => {
                let mut pos = 0;
                rq.commit_batch(indices.as_slice(), Some(0), libc::EIO, |t| {
                    tokens[pos] = Some(t);
                    pos += 1;
                });
                pd.budget.release_payload_batch(n, total_bytes, true);
                return Err(err);
            }
        };
        let mut rejected_bytes = 0usize;
        let mut next_slot = receipt.accepted.unwrap_or(n).min(n);
        let (owed, uncertain) =
            rq.commit_batch(indices.as_slice(), receipt.accepted, receipt.code, |t| {
                rejected_bytes += lengths.as_slice()[next_slot] as usize;
                tokens[next_slot] = Some(t);
                next_slot += 1;
            });
        let rejected = n - owed;
        if rejected != 0 {
            pd.budget
                .release_payload_batch(rejected, rejected_bytes, true);
        }
        if owed == 0 && !uncertain {
            return Err(Error::Native {
                operation: "ibv_post_recv",
                code: receipt.code,
            });
        }
        Ok(PostOutcome {
            accepted: owed,
            rejected,
            uncertain,
            code: receipt.code,
        })
    }

    /// Destroy the QP and return all drained tokens after proven hardware teardown.
    pub fn close(mut self) -> Result<Vec<Completed<T>>> {
        let pd = self.native.get()?.pd.clone();
        self.native.release()?;
        let mut drained = Vec::new();
        self.sq.drain(|r| {
            pd.budget.release_payload(r.length as usize, false);
            drained.push(Completed {
                wr_id: r.wr_id,
                op: r.op,
                status: CompletionStatus::Drained {
                    remote_effect_unknown: r.op.affects_peer(),
                },
                token: r.token,
            });
        });
        if let Some(rq) = self.rq.as_mut() {
            rq.drain(|r| {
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
        }
        if let Some(cq) = self.owned_cq.take() {
            cq.close()?;
        }
        Ok(drained)
    }
}

impl<T> Qp<Init, T> {
    /// Transition `INIT -> RTR -> RTS` using the peer's [`ConnectionParams`].
    pub fn connect(mut self, peer: &ConnectionParams) -> Result<Qp<Rts, T>> {
        peer.validate(self.local.link)?;
        let (api, qp, pd) = self.live_qp()?;
        let port = pd.port;
        let (_, ctx, _) = pd.native()?;
        if api.port(ctx, port.number, port.gid_index)? != port {
            return Err(Error::Invalid("selected route changed"));
        }
        if let Err(err) = api.connect(
            qp,
            sys::RcPath {
                port: port.number,
                gid_index: port.gid_index,
                global: port.link != crate::Link::InfiniBand || peer.gid != [0; 16],
                mtu: self.local.mtu.min(peer.mtu),
                remote_qpn: peer.qpn,
                remote_psn: peer.psn,
                local_psn: self.local.psn,
                lid: peer.lid,
                gid: peer.gid,
                initiator: self.local.initiator_depth.min(peer.responder_depth),
                responder: self.local.responder_depth.min(peer.initiator_depth),
                service_level: 0,
                traffic_class: 0,
                hop_limit: 64,
            },
        ) {
            return Err(self.native.rollback(err));
        }
        Ok(Qp {
            native: self.native,
            owned_cq: self.owned_cq,
            sq: self.sq,
            rq: self.rq,
            srq: self.srq,
            local: self.local,
            peer: Some(*peer),
            caps: self.caps,
            signal_interval: self.signal_interval,
            max_sge: self.max_sge,
            atomics: self.atomics,
            last_read: self.last_read,
            _state: PhantomData,
        })
    }

    /// Exchange fixed 30-byte [`ConnectionParams`] over a control stream and reach `RTS`.
    pub fn connect_over(self, stream: &mut (impl Read + Write)) -> Result<Qp<Rts, T>> {
        stream
            .write_all(&self.local.to_bytes())
            .map_err(Error::ControlIo)?;
        stream.flush().map_err(Error::ControlIo)?;
        let mut peer_bytes = [0u8; ConnectionParams::WIRE_LEN];
        stream
            .read_exact(&mut peer_bytes)
            .map_err(Error::ControlIo)?;
        self.connect(&ConnectionParams::from_bytes(&peer_bytes)?)
    }

    /// Connect this `Init` QP to a remote [`crate::cm::CmListener`] using standard RDMA-CM.
    #[cfg(feature = "cm")]
    pub fn connect_cm(self, addr: std::net::SocketAddr) -> Result<Qp<Rts, T>> {
        let ep = sys::cm::Endpoint::create(addr, false, false)?;
        self.establish_cm(ep, false)
    }

    #[cfg(feature = "cm")]
    pub(crate) fn establish_cm(
        mut self,
        endpoint: sys::cm::Endpoint,
        passive: bool,
    ) -> Result<Qp<Rts, T>> {
        let (_, qp, pd) = self.live_qp()?;
        let (local, peer) = match endpoint.establish_core_qp(
            &pd,
            qp,
            self.srq.is_some(),
            self.atomics,
            self.local,
            passive,
        ) {
            Ok(pair) => pair,
            Err(err) => {
                drop(endpoint);
                return Err(self.native.rollback(err));
            }
        };
        if let Ok(r) = self.native.get_mut() {
            r.cm = Some(endpoint);
        }
        Ok(Qp {
            native: self.native,
            owned_cq: self.owned_cq,
            sq: self.sq,
            rq: self.rq,
            srq: self.srq,
            local,
            peer: Some(peer),
            caps: self.caps,
            signal_interval: self.signal_interval,
            max_sge: self.max_sge,
            atomics: self.atomics,
            last_read: self.last_read,
            _state: PhantomData,
        })
    }
}

impl<T> Qp<Rts, T> {
    #[inline]
    pub fn peer(&self) -> ConnectionParams {
        self.peer.expect("Rts QP always has peer params")
    }

    #[inline]
    fn validate_send_wr(&self, wr: &SendWr<'_>) -> Result<u32> {
        let len = wr.sges.total_len()?;
        if wr.sges.is_inline() {
            if !matches!(
                wr.op,
                SendOp::Send
                    | SendOp::SendWithImm(_)
                    | SendOp::Write(_)
                    | SendOp::WriteWithImm { .. }
            ) {
                return Err(Error::Invalid("inline requires SEND or WRITE"));
            }
            if len > self.caps.max_inline_data {
                return Err(Error::Unsupported("QP inline data length"));
            }
        } else if wr.sges.sge_count() > self.max_sge as usize {
            return Err(Error::Unsupported("QP scatter/gather limit"));
        }
        match wr.op {
            SendOp::Read(remote) => {
                if self.local.initiator_depth.min(self.peer().responder_depth) == 0 {
                    return Err(Error::Unsupported("RDMA read depth"));
                }
                if remote.rkey == 0 || remote.addr.checked_add(u64::from(len)).is_none() {
                    return Err(Error::Invalid("remote read target"));
                }
            }
            SendOp::Write(remote) | SendOp::WriteWithImm { remote, .. } => {
                if remote.rkey == 0 || remote.addr.checked_add(u64::from(len)).is_none() {
                    return Err(Error::Invalid("remote write target"));
                }
            }
            SendOp::Atomic { remote, .. } => {
                if !self.atomics {
                    return Err(Error::Unsupported("RC atomic operations"));
                }
                if remote.rkey == 0 || remote.addr % 8 != 0 || len != 8 {
                    return Err(Error::Invalid("atomic alignment or width"));
                }
            }
            SendOp::Send | SendOp::SendWithImm(_) | SendOp::SendWithInv(_) => {}
        }
        Ok(len)
    }

    /// Ultra-fast zero-allocation single send WR submission.
    #[inline]
    pub fn post_send_one(
        &mut self,
        wr: SendWr<'_>,
        token: T,
    ) -> std::result::Result<(u64, PostOutcome), (Error, T)> {
        let len = match self.validate_send_wr(&wr) {
            Ok(n) => n,
            Err(e) => return Err((e, token)),
        };
        let (api, qp, pd) = match self.live_qp() {
            Ok(v) => v,
            Err(e) => return Err((e, token)),
        };
        if let Err(e) = pd.budget.reserve_payload(len as usize, false) {
            return Err((e, token));
        }
        let fenced = self.last_read || wr.flags.contains(SendFlags::FENCED);
        let (idx, wr_id) = match self.sq.reserve_one(wr.op.slot_op(), len, true, NONE, token) {
            Ok(pair) => pair,
            Err((e, token)) => {
                pd.budget.release_payload(len as usize, false);
                return Err((e, token));
            }
        };
        let receipt = api.post_send_core(qp, &[wr_id], &[wr], &[true], &[fenced]);
        let res = finish_single_post(&mut self.sq, idx, wr_id, "ibv_post_send", receipt, || {
            pd.budget.release_payload(len as usize, false);
        });
        if res.is_ok() {
            self.last_read = wr.op.requires_fence_after();
        }
        res
    }

    /// Zero-allocation chained send batch post (stack-allocated for `<= 32` WRs).
    pub fn post_send(
        &mut self,
        wrs: &[SendWr<'_>],
        tokens: &mut [Option<T>],
    ) -> Result<PostOutcome> {
        let n = wrs.len();
        if n == 0 || tokens.len() != n {
            return Err(Error::Invalid("send batch length mismatch"));
        }
        let (api, qp, pd) = self.live_qp()?;
        self.sq.check_capacity(n)?;
        let mut lengths = SmallBuf::<u32>::with_len(n)?;
        let mut total_bytes = 0usize;
        for (i, wr) in wrs.iter().enumerate() {
            if tokens[i].is_none() {
                return Err(Error::Invalid("missing send token"));
            }
            let len = self.validate_send_wr(wr)?;
            total_bytes = total_bytes
                .checked_add(len as usize)
                .ok_or(Error::Invalid("send batch byte overflow"))?;
            lengths.as_mut_slice()[i] = len;
        }
        let mut indices = SmallBuf::<u16>::with_len(n)?;
        let mut ids = SmallBuf::<u64>::with_len(n)?;
        let mut sigs = SmallBuf::<bool>::with_len(n)?;
        let mut fences = SmallBuf::<bool>::with_len(n)?;
        pd.budget.reserve_payload_batch(n, total_bytes, false)?;

        let interval = self
            .signal_interval
            .min((self.sq.capacity() as u32 / 2).max(1)) as usize;
        let mut group_prev = NONE;
        let mut group_len = 0usize;
        let mut next_fence = self.last_read;
        for i in 0..n {
            let wr = &wrs[i];
            let next_breaks = wrs
                .get(i + 1)
                .is_none_or(|next| next.op.requires_fence_after());
            let must_signal = wr.flags.contains(SendFlags::SIGNALED)
                || wr.op.requires_fence_after()
                || next_breaks
                || (group_len + 1) >= interval;
            let fenced = next_fence || wr.flags.contains(SendFlags::FENCED);
            let tok = tokens[i].take().expect("validated above");
            let (idx, id) = self
                .sq
                .reserve_one(
                    wr.op.slot_op(),
                    lengths.as_slice()[i],
                    must_signal,
                    group_prev,
                    tok,
                )
                .map_err(|(e, _)| e)?;
            indices.as_mut_slice()[i] = idx;
            ids.as_mut_slice()[i] = id;
            sigs.as_mut_slice()[i] = must_signal;
            fences.as_mut_slice()[i] = fenced;
            next_fence = wr.op.requires_fence_after();
            if must_signal {
                group_prev = NONE;
                group_len = 0;
            } else {
                group_prev = idx;
                group_len += 1;
            }
        }

        let receipt =
            match api.post_send_core(qp, ids.as_slice(), wrs, sigs.as_slice(), fences.as_slice()) {
                Ok(r) => r,
                Err(err) => {
                    let mut pos = 0;
                    self.sq
                        .commit_batch(indices.as_slice(), Some(0), libc::EIO, |t| {
                            tokens[pos] = Some(t);
                            pos += 1;
                        });
                    pd.budget.release_payload_batch(n, total_bytes, false);
                    return Err(err);
                }
            };

        let mut rejected_bytes = 0usize;
        let mut next_slot = receipt.accepted.unwrap_or(n).min(n);
        let (owed, uncertain) =
            self.sq
                .commit_batch(indices.as_slice(), receipt.accepted, receipt.code, |t| {
                    rejected_bytes += lengths.as_slice()[next_slot] as usize;
                    tokens[next_slot] = Some(t);
                    next_slot += 1;
                });
        let rejected = n - owed;
        if rejected != 0 {
            pd.budget
                .release_payload_batch(rejected, rejected_bytes, false);
        }
        if owed == 0 && !uncertain {
            return Err(Error::Native {
                operation: "ibv_post_send",
                code: receipt.code,
            });
        }
        if owed > 0 {
            self.last_read = wrs[owed - 1].op.requires_fence_after();
        }
        Ok(PostOutcome {
            accepted: owed,
            rejected,
            uncertain,
            code: receipt.code,
        })
    }

    /// Post an optional Type-2B memory window `BIND_MW` on this QP.
    pub fn bind_window(
        &mut self,
        mw: &MemoryWindow,
        mr: &MemoryRegion,
        offset: usize,
        len: usize,
        access: RemoteAccess,
        token: T,
    ) -> std::result::Result<(u64, PostOutcome), (Error, T)> {
        if len == 0 || offset.checked_add(len).is_none_or(|e| e > mr.len()) {
            return Err((Error::Invalid("window range"), token));
        }
        let (_, qp, pd) = match self.live_qp() {
            Ok(v) => v,
            Err(e) => return Err((e, token)),
        };
        let (raw_mw, raw_mr, mr_pd) = match (mw.native_mw(), mr.native_mr(), mr.pd_inner()) {
            (Ok(w), Ok(m), Ok(p)) => (w, m, p),
            (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => return Err((e, token)),
        };
        if !Arc::ptr_eq(mr_pd, &pd) {
            return Err((Error::Invalid("foreign MR protection domain"), token));
        }
        let (idx, wr_id) = match self.sq.reserve_one(SlotOp::BindMw, 0, true, NONE, token) {
            Ok(pair) => pair,
            Err((e, token)) => return Err((e, token)),
        };
        let native_access = match access {
            RemoteAccess::Read => sys::ffi::IBV_ACCESS_REMOTE_READ,
            RemoteAccess::Write => sys::ffi::IBV_ACCESS_REMOTE_WRITE,
        };
        let receipt = sys::post_window(
            qp,
            wr_id,
            mw.rkey(),
            Some(sys::WindowBind {
                mw: raw_mw,
                mr: raw_mr,
                address: mr.addr() + offset as u64,
                length: len,
                access: native_access,
            }),
        );
        finish_single_post(
            &mut self.sq,
            idx,
            wr_id,
            "ibv_post_send window bind",
            receipt,
            || {},
        )
    }

    /// Post an optional Type-2B memory window `LOCAL_INV` on this QP.
    pub fn invalidate_window(
        &mut self,
        rkey: u32,
        token: T,
    ) -> std::result::Result<(u64, PostOutcome), (Error, T)> {
        let (_, qp, _) = match self.live_qp() {
            Ok(v) => v,
            Err(e) => return Err((e, token)),
        };
        let (idx, wr_id) = match self.sq.reserve_one(SlotOp::LocalInv, 0, true, NONE, token) {
            Ok(pair) => pair,
            Err((e, token)) => return Err((e, token)),
        };
        let receipt = sys::post_window(qp, wr_id, rkey, None);
        finish_single_post(
            &mut self.sq,
            idx,
            wr_id,
            "ibv_post_send window invalidate",
            receipt,
            || {},
        )
    }

    /// Retire one CQE belonging to this QP in O(1) (O(group) for selective signaling).
    #[inline]
    pub fn complete_cqe(&mut self, cqe: Cqe, mut on_done: impl FnMut(Completed<T>)) -> Result<()> {
        if cqe.qpn != self.local.qpn {
            return Err(Error::Invalid("foreign completion QP"));
        }
        if WrId::tag(cqe.wr_id) == SRQ_TAG {
            let srq = self
                .srq
                .as_ref()
                .ok_or(Error::Invalid("unexpected SRQ completion"))?;
            on_done(srq.complete_cqe(cqe)?);
            return Ok(());
        }
        let pd = self.native.get()?.pd.clone();
        let is_sq = self.sq.peek(cqe.wr_id).is_ok();
        let ring = if is_sq {
            &mut self.sq
        } else if let Some(rq) = self.rq.as_mut() {
            rq
        } else {
            return Err(Error::Invalid("stale or duplicate WR completion"));
        };

        if !cqe.is_success() {
            let r = ring.complete_error(cqe.wr_id)?;
            if r.length != 0 {
                pd.budget.release_payload(r.length as usize, !is_sq);
            }
            on_done(Completed {
                wr_id: r.wr_id,
                op: r.op,
                status: CompletionStatus::Error {
                    status: cqe.status,
                    vendor_err: cqe.vendor_err,
                    remote_effect_unknown: r.op.affects_peer(),
                },
                token: r.token,
            });
            return Ok(());
        }

        let (op, expected_len, signaled) = ring.peek(cqe.wr_id)?;
        let received = op == SlotOp::Receive;
        let write_with_imm = received && sys::Native::is_recv_rdma_with_imm(cqe.opcode);
        if !signaled
            || (!write_with_imm && cqe.opcode != sys::Native::expected_wc_opcode(op))
            || (received && sys::Native::has_wc_with_imm(cqe.flags) && cqe.imm.is_none())
            || (write_with_imm && cqe.imm.is_none())
            || (op == SlotOp::Read && cqe.bytes != expected_len)
            || (received && !write_with_imm && cqe.bytes > expected_len)
        {
            return Err(Error::Invalid("completion opcode, signaling or byte count"));
        }

        let tail_wr_id = cqe.wr_id;
        ring.complete_success(tail_wr_id, |r| {
            if r.length != 0 {
                pd.budget.release_payload(r.length as usize, !is_sq);
            }
            let is_tail = r.wr_id == tail_wr_id;
            let bytes = if write_with_imm {
                0
            } else if received {
                cqe.bytes
            } else {
                r.length
            };
            on_done(Completed {
                wr_id: r.wr_id,
                op: r.op,
                status: CompletionStatus::Success {
                    bytes,
                    imm: if is_tail { cqe.imm } else { None },
                    write_with_imm: is_tail && write_with_imm,
                    invalidated_rkey: if is_tail && received {
                        cqe.invalidated_rkey
                    } else {
                        None
                    },
                    source_qp: if is_tail { cqe.source_qp } else { None },
                },
                token: r.token,
            });
        })?;
        Ok(())
    }

    /// Poll up to 32 completions from this QP's owned private CQ with zero allocation.
    #[inline]
    pub fn poll(&mut self, mut on_done: impl FnMut(Completed<T>)) -> Result<usize> {
        let mut cqes = [Cqe::default(); STACK_CAP];
        let count = {
            let cq = self
                .owned_cq
                .as_mut()
                .ok_or(Error::Invalid("QP uses an external shared CQ"))?;
            cq.poll(&mut cqes)?
        };
        let mut first_err = None;
        for &cqe in &cqes[..count] {
            if let Err(err) = self.complete_cqe(cqe, &mut on_done) {
                first_err.get_or_insert(err);
            }
        }
        first_err.map_or(Ok(count), Err)
    }

    /// Poll-then-arm blocking wait on this QP's owned completion channel until progress or deadline.
    pub fn wait_progress(
        &mut self,
        deadline: Instant,
        mut on_done: impl FnMut(Completed<T>),
    ) -> Result<usize> {
        loop {
            let n = self.poll(&mut on_done)?;
            if n > 0 || Instant::now() >= deadline {
                return Ok(n);
            }
            {
                let cq = self
                    .owned_cq
                    .as_mut()
                    .ok_or(Error::Invalid("QP uses an external shared CQ"))?;
                cq.arm()?;
            }
            let n = self.poll(&mut on_done)?;
            if n > 0 {
                return Ok(n);
            }
            let woken = {
                let cq = self
                    .owned_cq
                    .as_mut()
                    .ok_or(Error::Invalid("QP uses an external shared CQ"))?;
                cq.wait_event(deadline)?
            };
            if !woken {
                return self.poll(&mut on_done);
            }
        }
    }

    /// Asynchronously drive this QP's owned completion channel on a Tokio I/O runtime.
    ///
    /// Returns immediately with `0` if no work is in flight, or after completing at least one CQE.
    #[cfg(feature = "tokio")]
    pub async fn wait_progress_async(
        &mut self,
        mut on_done: impl FnMut(Completed<T>),
    ) -> Result<usize> {
        loop {
            let n = self.poll(&mut on_done)?;
            if n > 0 || (self.send_in_flight() == 0 && self.recv_in_flight() == 0) {
                return Ok(n);
            }
            {
                let cq = self
                    .owned_cq
                    .as_mut()
                    .ok_or(Error::Invalid("QP uses an external shared CQ"))?;
                cq.arm()?;
            }
            let n = self.poll(&mut on_done)?;
            if n > 0 {
                return Ok(n);
            }
            {
                let cq = self
                    .owned_cq
                    .as_mut()
                    .ok_or(Error::Invalid("QP uses an external shared CQ"))?;
                cq.wait_event_async().await?;
            }
        }
    }
}
