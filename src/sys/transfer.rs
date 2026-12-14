//! Zero-allocation payload WR chains and CQ polling over the loaded verbs table.
use super::*;
use crate::core::ring::SlotOp;
use crate::core::types::AtomicOperation;
use crate::core::wr::{Cqe, RecvWr, SendOp, SendWr, Sge, SgeList};
use std::time::Instant;

const STACK_BATCH: usize = 32;

// Compile-time proof that `core::wr::Sge` is layout-identical to `ffi::ibv_sge`.
const _: () = {
    assert!(size_of::<Sge>() == size_of::<ffi::ibv_sge>());
    assert!(align_of::<Sge>() == align_of::<ffi::ibv_sge>());
    assert!(std::mem::offset_of!(Sge, addr) == std::mem::offset_of!(ffi::ibv_sge, addr));
    assert!(std::mem::offset_of!(Sge, len) == std::mem::offset_of!(ffi::ibv_sge, length));
    assert!(std::mem::offset_of!(Sge, lkey) == std::mem::offset_of!(ffi::ibv_sge, lkey));
};

pub(crate) fn local_key(mr: Mr) -> u32 {
    // SAFETY: the in-flight loan holds this MR and its immutable local key.
    unsafe { (*mr.0.as_ptr()).lkey }
}

/// The synchronous result of a single native post.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PostReceipt {
    /// Exact accepted prefix, or `None` when the entire chain may be in flight.
    pub accepted: Option<usize>,
    /// Provider status, or `EPROTO` for a contradictory success receipt.
    pub code: i32,
}

impl PostReceipt {
    pub(super) fn receipt<T>(code: i32, bad: *mut T, chain: &[T]) -> Self {
        if code == 0 {
            return if bad.is_null() {
                Self {
                    accepted: Some(chain.len()),
                    code,
                }
            } else {
                Self {
                    accepted: None,
                    code: libc::EPROTO,
                }
            };
        }
        // A provider may return a foreign pointer. Never dereference or subtract it.
        Self {
            accepted: chain.iter().position(|wr| std::ptr::eq(wr, bad)),
            code,
        }
    }
}

pub(crate) fn storage<T>(capacity: usize) -> RdmaResult<Vec<T>> {
    let mut v = Vec::new();
    v.try_reserve_exact(capacity)
        .map_err(|_| Error::Exhausted("work request storage"))?;
    Ok(v)
}

fn empty_wc() -> ffi::ibv_wc {
    ffi::ibv_wc {
        status: ffi::IBV_WC_GENERAL_ERR,
        opcode: ffi::IBV_WC_LOCAL_INV,
        ..Default::default()
    }
}

fn decode_cqe(wc: &ffi::ibv_wc, datagram: bool) -> Cqe {
    if wc.status != ffi::IBV_WC_SUCCESS {
        return Cqe {
            wr_id: wc.wr_id,
            qpn: wc.qp_num,
            status: wc.status,
            opcode: 0,
            bytes: 0,
            flags: 0,
            imm: None,
            invalidated_rkey: None,
            source_qp: None,
            vendor_err: wc.vendor_err,
        };
    }
    let imm = if wc.wc_flags & ffi::IBV_WC_WITH_IMM != 0
        && wc.wc_flags & ffi::IBV_WC_WITH_INV == 0
        && matches!(wc.opcode, ffi::IBV_WC_RECV | ffi::IBV_WC_RECV_RDMA_WITH_IMM)
    {
        // SAFETY: successful receive with WITH_IMM selects the network-order immediate union member.
        Some(u32::from_be(unsafe { wc.__bindgen_anon_1.imm_data }))
    } else {
        None
    };
    let invalidated_rkey =
        if wc.wc_flags & (ffi::IBV_WC_WITH_INV | ffi::IBV_WC_WITH_IMM) == ffi::IBV_WC_WITH_INV {
            // SAFETY: the flags on this successful CQE select the host-order key in the initialized union.
            Some(unsafe { wc.__bindgen_anon_1.invalidated_rkey })
        } else {
            None
        };
    let source_qp = if datagram && wc.opcode == ffi::IBV_WC_RECV {
        Some(wc.src_qp)
    } else {
        None
    };
    Cqe {
        wr_id: wc.wr_id,
        qpn: wc.qp_num,
        status: 0,
        opcode: wc.opcode,
        bytes: wc.byte_len,
        flags: wc.wc_flags,
        imm,
        invalidated_rkey,
        source_qp,
        vendor_err: 0,
    }
}

#[inline]
unsafe fn poll_into(cq: NonNull<c_void>, entries: &mut [ffi::ibv_wc]) -> Result<usize, Error> {
    let cq = cq.cast::<ffi::ibv_cq>().as_ptr();
    // SAFETY: the caller retains this CQ and its context throughout the call.
    let poll = unsafe { (*(*cq).context).ops.poll_cq }.ok_or(Error::Unsupported("ibv_poll_cq"))?;
    // SAFETY: caller provides 1..=32 writable entries and owns CQ dispatch.
    let count = unsafe { poll(cq, entries.len() as i32, entries.as_mut_ptr()) };
    if count < 0 || count as usize > entries.len() {
        return Err(Error::Native {
            operation: "ibv_poll_cq",
            code: count,
        });
    }
    Ok(count as usize)
}

#[inline]
fn fill_send_wr(
    dst: &mut ffi::ibv_send_wr,
    sge_slot: &mut ffi::ibv_sge,
    wr_id: u64,
    wr: &SendWr<'_>,
    signaled: bool,
    fenced: bool,
) {
    dst.wr_id = wr_id;
    let mut flags = 0u32;
    if signaled {
        flags |= ffi::IBV_SEND_SIGNALED;
    }
    if fenced {
        flags |= ffi::IBV_SEND_FENCE;
    }
    match wr.sges {
        SgeList::One(s) => {
            *sge_slot = ffi::ibv_sge {
                addr: s.addr,
                length: s.len,
                lkey: s.lkey,
            };
            dst.sg_list = sge_slot;
            dst.num_sge = 1;
        }
        SgeList::Slice(slice) => {
            dst.sg_list = slice.as_ptr().cast_mut().cast::<ffi::ibv_sge>();
            dst.num_sge = slice.len() as i32;
        }
        SgeList::Inline(bytes) => {
            *sge_slot = ffi::ibv_sge {
                addr: bytes.as_ptr() as usize as u64,
                length: bytes.len() as u32,
                lkey: 0,
            };
            dst.sg_list = sge_slot;
            dst.num_sge = 1;
            flags |= ffi::IBV_SEND_INLINE;
        }
    }
    dst.send_flags = flags;
    match wr.op {
        SendOp::Read(remote) => {
            dst.opcode = ffi::IBV_WR_RDMA_READ;
            dst.wr.rdma.remote_addr = remote.addr;
            dst.wr.rdma.rkey = remote.rkey;
        }
        SendOp::Write(remote) => {
            dst.opcode = ffi::IBV_WR_RDMA_WRITE;
            dst.wr.rdma.remote_addr = remote.addr;
            dst.wr.rdma.rkey = remote.rkey;
        }
        SendOp::WriteWithImm { remote, imm } => {
            dst.opcode = ffi::IBV_WR_RDMA_WRITE_WITH_IMM;
            dst.wr.rdma.remote_addr = remote.addr;
            dst.wr.rdma.rkey = remote.rkey;
            dst.__bindgen_anon_1.imm_data = imm.to_be();
        }
        SendOp::Send => {
            dst.opcode = ffi::IBV_WR_SEND;
        }
        SendOp::SendWithImm(imm) => {
            dst.opcode = ffi::IBV_WR_SEND_WITH_IMM;
            dst.__bindgen_anon_1.imm_data = imm.to_be();
        }
        SendOp::SendWithInv(rkey) => {
            dst.opcode = ffi::IBV_WR_SEND_WITH_INV;
            dst.__bindgen_anon_1.invalidate_rkey = rkey;
        }
        SendOp::Atomic { remote, op } => {
            dst.wr.atomic.remote_addr = remote.addr;
            dst.wr.atomic.rkey = remote.rkey;
            match op {
                AtomicOperation::FetchAdd(add) => {
                    dst.opcode = ffi::IBV_WR_ATOMIC_FETCH_AND_ADD;
                    dst.wr.atomic.compare_add = add;
                    dst.wr.atomic.swap = 0;
                }
                AtomicOperation::CompareSwap { compare, swap } => {
                    dst.opcode = ffi::IBV_WR_ATOMIC_CMP_AND_SWP;
                    dst.wr.atomic.compare_add = compare;
                    dst.wr.atomic.swap = swap;
                }
            }
        }
    }
}

fn last_error(operation: &'static str) -> Error {
    Error::Native {
        operation,
        code: io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EIO),
    }
}

impl Native {
    /// Zero-allocation stack-chained send post for up to 32 WRs; bounded Vec fallback beyond 32.
    #[inline]
    pub(crate) fn post_send_core(
        &self,
        qp: Qp,
        wr_ids: &[u64],
        wrs: &[SendWr<'_>],
        signaled: &[bool],
        fenced: &[bool],
    ) -> RdmaResult<PostReceipt> {
        debug_assert_eq!(wr_ids.len(), wrs.len());
        debug_assert_eq!(signaled.len(), wrs.len());
        debug_assert_eq!(fenced.len(), wrs.len());
        let ptr = qp.0.as_ptr();
        // SAFETY: the owning QP retains this handle and provider context throughout the post.
        let submit = unsafe { (*(*ptr).context).ops.post_send }
            .ok_or(Error::Unsupported("ibv_post_send"))?;
        let n = wrs.len();
        if n <= STACK_BATCH {
            let mut native =
                std::array::from_fn::<_, STACK_BATCH, _>(|_| ffi::ibv_send_wr::default());
            let mut sges = std::array::from_fn::<_, STACK_BATCH, _>(|_| ffi::ibv_sge::default());
            let mut next = std::ptr::null_mut();
            for i in (0..n).rev() {
                fill_send_wr(
                    &mut native[i],
                    &mut sges[i],
                    wr_ids[i],
                    &wrs[i],
                    signaled[i],
                    fenced[i],
                );
                native[i].next = next;
                next = &mut native[i];
            }
            let mut bad = std::ptr::null_mut();
            // SAFETY: stack WRs and SGEs stay stationary across this synchronous provider call.
            let code = unsafe { submit(ptr, next, &mut bad) };
            return Ok(PostReceipt::receipt(code, bad, &native[..n]));
        }
        let mut native = storage(n)?;
        native.resize_with(n, ffi::ibv_send_wr::default);
        let mut sges = storage(n)?;
        sges.resize_with(n, ffi::ibv_sge::default);
        let mut next = std::ptr::null_mut();
        for i in (0..n).rev() {
            fill_send_wr(
                &mut native[i],
                &mut sges[i],
                wr_ids[i],
                &wrs[i],
                signaled[i],
                fenced[i],
            );
            native[i].next = next;
            next = &mut native[i];
        }
        let mut bad = std::ptr::null_mut();
        // SAFETY: heap WRs and SGEs stay stationary across this synchronous provider call.
        let code = unsafe { submit(ptr, next, &mut bad) };
        Ok(PostReceipt::receipt(code, bad, &native))
    }

    /// Zero-allocation stack-chained receive post for up to 32 WRs; bounded Vec fallback beyond 32.
    #[inline]
    pub(crate) fn post_recv_core(
        &self,
        qp: Qp,
        wr_ids: &[u64],
        wrs: &[RecvWr<'_>],
    ) -> RdmaResult<PostReceipt> {
        debug_assert_eq!(wr_ids.len(), wrs.len());
        let ptr = qp.0.as_ptr();
        // SAFETY: the owning QP retains this handle and provider context throughout the post.
        let submit = unsafe { (*(*ptr).context).ops.post_recv }
            .ok_or(Error::Unsupported("ibv_post_recv"))?;
        let n = wrs.len();
        let fill =
            |dst: &mut ffi::ibv_recv_wr, sge_slot: &mut ffi::ibv_sge, id: u64, wr: &RecvWr<'_>| {
                dst.wr_id = id;
                match wr.sges {
                    SgeList::One(s) => {
                        *sge_slot = ffi::ibv_sge {
                            addr: s.addr,
                            length: s.len,
                            lkey: s.lkey,
                        };
                        dst.sg_list = sge_slot;
                        dst.num_sge = 1;
                    }
                    SgeList::Slice(slice) => {
                        dst.sg_list = slice.as_ptr().cast_mut().cast::<ffi::ibv_sge>();
                        dst.num_sge = slice.len() as i32;
                    }
                    SgeList::Inline(_) => {
                        dst.sg_list = std::ptr::null_mut();
                        dst.num_sge = 0;
                    }
                }
            };
        if n <= STACK_BATCH {
            let mut native =
                std::array::from_fn::<_, STACK_BATCH, _>(|_| ffi::ibv_recv_wr::default());
            let mut sges = std::array::from_fn::<_, STACK_BATCH, _>(|_| ffi::ibv_sge::default());
            let mut next = std::ptr::null_mut();
            for i in (0..n).rev() {
                fill(&mut native[i], &mut sges[i], wr_ids[i], &wrs[i]);
                native[i].next = next;
                next = &mut native[i];
            }
            let mut bad = std::ptr::null_mut();
            // SAFETY: stack WRs and SGEs stay stationary across this synchronous provider call.
            let code = unsafe { submit(ptr, next, &mut bad) };
            return Ok(PostReceipt::receipt(code, bad, &native[..n]));
        }
        let mut native = storage(n)?;
        native.resize_with(n, ffi::ibv_recv_wr::default);
        let mut sges = storage(n)?;
        sges.resize_with(n, ffi::ibv_sge::default);
        let mut next = std::ptr::null_mut();
        for i in (0..n).rev() {
            fill(&mut native[i], &mut sges[i], wr_ids[i], &wrs[i]);
            native[i].next = next;
            next = &mut native[i];
        }
        let mut bad = std::ptr::null_mut();
        // SAFETY: heap WRs and SGEs stay stationary across this synchronous provider call.
        let code = unsafe { submit(ptr, next, &mut bad) };
        Ok(PostReceipt::receipt(code, bad, &native))
    }

    /// Zero-allocation batch CQ poll into a caller-supplied slice of [`Cqe`].
    #[inline]
    pub(crate) fn poll_cq_core(
        &self,
        cq: Cq,
        out: &mut [Cqe],
        datagram: bool,
    ) -> RdmaResult<usize> {
        let limit = out.len().min(STACK_BATCH);
        if limit == 0 {
            return Ok(0);
        }
        let mut raw = std::array::from_fn::<_, STACK_BATCH, _>(|_| empty_wc());
        // SAFETY: the owning CQ retains its context and dispatches all returned entries.
        let count = unsafe { poll_into(cq.0.cast(), &mut raw[..limit]) }?;
        for (dst, wc) in out[..count].iter_mut().zip(&raw[..count]) {
            *dst = decode_cqe(wc, datagram);
        }
        Ok(count)
    }

    pub(crate) fn arm(&self, cq: Cq) -> RdmaResult<()> {
        // SAFETY: the CQ owner serializes its one-shot arm and polling.
        let notify = unsafe { (*(*cq.0.as_ptr()).context).ops.req_notify_cq }
            .ok_or(Error::Unsupported("ibv_req_notify_cq"))?;
        // SAFETY: the CQ remains live and zero requests notification for any completion.
        check("ibv_req_notify_cq", unsafe { notify(cq.0.as_ptr(), 0) })
    }

    fn nonblocking_fd(ch: Channel) -> RdmaResult<std::os::fd::RawFd> {
        // SAFETY: this dedicated channel retains the fd for the duration of the wait.
        let fd = unsafe { (*ch.0.as_ptr()).fd };
        if fd < 0 {
            return Err(Error::Invalid("completion channel fd"));
        }
        // SAFETY: both fcntl commands target the live privately owned channel fd.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags < 0 {
            return Err(last_error("completion channel flags"));
        }
        if flags & libc::O_NONBLOCK == 0 {
            // SAFETY: preserve all existing flags on the private fd.
            if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
                return Err(last_error("nonblocking completion channel"));
            }
        }
        Ok(fd)
    }

    #[cfg(feature = "tokio")]
    pub(crate) fn notification_fd(ch: Channel) -> RdmaResult<std::os::fd::OwnedFd> {
        let fd = Self::nonblocking_fd(ch)?;
        // SAFETY: the CQ owner retains the channel while we duplicate its fd.
        let borrowed = unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) };
        borrowed.try_clone_to_owned().map_err(|err| Error::Native {
            operation: "duplicate completion channel fd",
            code: err.raw_os_error().unwrap_or(libc::EIO),
        })
    }

    pub(crate) fn wait_event(&self, ch: Channel, cq: Cq, deadline: Instant) -> RdmaResult<bool> {
        let fd = Self::nonblocking_fd(ch)?;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(false);
            }
            let ms = remaining
                .as_nanos()
                .div_ceil(1_000_000)
                .min(i32::MAX as u128) as i32;
            let mut pfd = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: poll receives exactly one writable pollfd with the retained channel fd.
            let n = unsafe { libc::poll(&mut pfd, 1, ms) };
            if n < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(last_error("poll completion channel"));
            }
            if n == 0 {
                continue;
            }
            if pfd.revents & libc::POLLIN == 0 {
                return Err(Error::Native {
                    operation: "completion channel",
                    code: libc::EIO,
                });
            }
            if self.consume_event(ch, cq)? {
                return Ok(true);
            }
        }
    }

    /// The caller has set `O_NONBLOCK`. Another readiness edge may arrive after `EAGAIN`.
    pub(crate) fn consume_event(&self, ch: Channel, cq: Cq) -> RdmaResult<bool> {
        loop {
            let (mut got, mut context) = (std::ptr::null_mut(), std::ptr::null_mut());
            // SAFETY: both outputs are writable, and no other poller consumes this channel.
            if unsafe { (self.ibv_get_cq_event)(ch.0.as_ptr(), &mut got, &mut context) } != 0 {
                match io::Error::last_os_error().kind() {
                    io::ErrorKind::WouldBlock => return Ok(false),
                    io::ErrorKind::Interrupted => continue,
                    _ => return Err(last_error("ibv_get_cq_event")),
                }
            }
            if got.is_null() {
                return Err(Error::Invalid("null completion event CQ"));
            }
            // SAFETY: a successful get returned a live provider CQ; acknowledge exactly that event.
            unsafe { (self.ibv_ack_cq_events)(got, 1) };
            if got != cq.0.as_ptr() {
                return Err(Error::Invalid("foreign completion event CQ"));
            }
            return Ok(true);
        }
    }

    pub(crate) fn expected_wc_opcode(op: SlotOp) -> u32 {
        match op {
            SlotOp::Read => ffi::IBV_WC_RDMA_READ,
            SlotOp::Write | SlotOp::WriteWithImm => ffi::IBV_WC_RDMA_WRITE,
            SlotOp::Send | SlotOp::SendWithImm | SlotOp::SendWithInv => ffi::IBV_WC_SEND,
            SlotOp::Receive => ffi::IBV_WC_RECV,
            SlotOp::FetchAdd => ffi::IBV_WC_FETCH_ADD,
            SlotOp::CompareSwap => ffi::IBV_WC_COMP_SWAP,
            SlotOp::BindMw => ffi::IBV_WC_BIND_MW,
            SlotOp::LocalInv => ffi::IBV_WC_LOCAL_INV,
        }
    }

    pub(crate) const fn is_recv_rdma_with_imm(opcode: u32) -> bool {
        opcode == ffi::IBV_WC_RECV_RDMA_WITH_IMM
    }

    pub(crate) const fn has_wc_with_imm(flags: u32) -> bool {
        flags & ffi::IBV_WC_WITH_IMM != 0
    }
}
