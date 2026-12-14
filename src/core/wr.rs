//! Unified, zero-allocation work-request and completion descriptors.
//!
//! Replaces the old 7-method submission surface (`submit`, `submit_one`,
//! `submit_vectored`, `submit_with_immediate`, `submit_atomic`, `send_inline`,
//! `send_and_poll`) with a single orthogonal descriptor model that lives
//! entirely on the stack.
#![forbid(unsafe_code)]

use crate::core::ring::SlotOp;
use crate::{AtomicOperation, Error};

/// One contiguous local scatter/gather segment.
///
/// Layout matches `ibv_sge` (`addr: u64, length: u32, lkey: u32`) so `&[Sge]`
/// can be handed directly to verbs without copying or allocating.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sge {
    pub addr: u64,
    pub len: u32,
    pub lkey: u32,
}

impl Sge {
    #[inline]
    pub const fn new(addr: u64, len: u32, lkey: u32) -> Self {
        Self { addr, len, lkey }
    }
}

/// Local payload source/destination for a work request (zero heap allocation).
#[derive(Clone, Copy, Debug)]
pub enum SgeList<'a> {
    /// Single registered segment (most common path, inline on stack).
    One(Sge),
    /// Borrowed scatter/gather slice (zero allocation).
    Slice(&'a [Sge]),
    /// Unregistered inline payload copied directly into the SQ WQE (SEND/WRITE only).
    Inline(&'a [u8]),
}

impl SgeList<'_> {
    /// Compute total byte length and validate non-empty, non-overflowing ranges.
    #[inline]
    pub fn total_len(&self) -> Result<u32, Error> {
        match *self {
            Self::One(s) => {
                if s.len == 0 || s.addr.checked_add(u64::from(s.len)).is_none() {
                    return Err(Error::Invalid("SGE range"));
                }
                Ok(s.len)
            }
            Self::Slice(slice) => {
                if slice.is_empty() || slice.len() > i32::MAX as usize {
                    return Err(Error::Invalid("SGE list length"));
                }
                let mut total = 0u32;
                for s in slice {
                    if s.len == 0 || s.addr.checked_add(u64::from(s.len)).is_none() {
                        return Err(Error::Invalid("SGE range"));
                    }
                    total = total
                        .checked_add(s.len)
                        .ok_or(Error::Invalid("SGE total length overflow"))?;
                }
                Ok(total)
            }
            Self::Inline(bytes) => {
                let len =
                    u32::try_from(bytes.len()).map_err(|_| Error::Invalid("inline length"))?;
                if len == 0 {
                    return Err(Error::Invalid("empty inline payload"));
                }
                Ok(len)
            }
        }
    }

    #[inline]
    pub const fn is_inline(&self) -> bool {
        matches!(self, Self::Inline(_))
    }

    #[inline]
    pub const fn sge_count(&self) -> usize {
        match self {
            Self::One(_) | Self::Inline(_) => 1,
            Self::Slice(s) => s.len(),
        }
    }
}

/// Remote virtual address and `rkey` for one-sided RDMA operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemoteAddr {
    pub addr: u64,
    pub rkey: u32,
}

impl RemoteAddr {
    #[inline]
    pub const fn new(addr: u64, rkey: u32) -> Self {
        Self { addr, rkey }
    }
}

impl From<crate::core::types::RemoteDescriptor> for RemoteAddr {
    #[inline]
    fn from(d: crate::core::types::RemoteDescriptor) -> Self {
        Self {
            addr: d.address,
            rkey: d.rkey,
        }
    }
}

/// Operation kind for a send-queue work request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendOp {
    Read(RemoteAddr),
    Write(RemoteAddr),
    WriteWithImm {
        remote: RemoteAddr,
        imm: u32,
    },
    Send,
    SendWithImm(u32),
    SendWithInv(u32),
    Atomic {
        remote: RemoteAddr,
        op: AtomicOperation,
    },
}

impl SendOp {
    #[inline]
    pub const fn slot_op(self) -> SlotOp {
        match self {
            Self::Read(_) => SlotOp::Read,
            Self::Write(_) => SlotOp::Write,
            Self::WriteWithImm { .. } => SlotOp::WriteWithImm,
            Self::Send => SlotOp::Send,
            Self::SendWithImm(_) => SlotOp::SendWithImm,
            Self::SendWithInv(_) => SlotOp::SendWithInv,
            Self::Atomic {
                op: AtomicOperation::FetchAdd(_),
                ..
            } => SlotOp::FetchAdd,
            Self::Atomic {
                op: AtomicOperation::CompareSwap { .. },
                ..
            } => SlotOp::CompareSwap,
        }
    }

    #[inline]
    pub const fn requires_fence_after(self) -> bool {
        matches!(self, Self::Read(_) | Self::Atomic { .. })
    }
}

/// Send-queue work request flags.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SendFlags(u8);

impl SendFlags {
    pub const NONE: Self = Self(0);
    pub const SIGNALED: Self = Self(1 << 0);
    pub const FENCED: Self = Self(1 << 1);

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    #[inline]
    pub const fn with(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

/// Unified stack-allocated send work request.
#[derive(Clone, Copy, Debug)]
pub struct SendWr<'a> {
    pub op: SendOp,
    pub sges: SgeList<'a>,
    pub flags: SendFlags,
}

impl<'a> SendWr<'a> {
    #[inline]
    pub const fn read(local: Sge, remote: RemoteAddr) -> Self {
        Self {
            op: SendOp::Read(remote),
            sges: SgeList::One(local),
            flags: SendFlags::SIGNALED,
        }
    }

    #[inline]
    pub const fn write(local: Sge, remote: RemoteAddr) -> Self {
        Self {
            op: SendOp::Write(remote),
            sges: SgeList::One(local),
            flags: SendFlags::SIGNALED,
        }
    }

    #[inline]
    pub const fn write_with_imm(local: Sge, remote: RemoteAddr, imm: u32) -> Self {
        Self {
            op: SendOp::WriteWithImm { remote, imm },
            sges: SgeList::One(local),
            flags: SendFlags::SIGNALED,
        }
    }

    #[inline]
    pub const fn send(local: Sge) -> Self {
        Self {
            op: SendOp::Send,
            sges: SgeList::One(local),
            flags: SendFlags::SIGNALED,
        }
    }

    #[inline]
    pub const fn send_inline(bytes: &'a [u8]) -> Self {
        Self {
            op: SendOp::Send,
            sges: SgeList::Inline(bytes),
            flags: SendFlags::SIGNALED,
        }
    }

    #[inline]
    pub const fn send_with_imm(local: Sge, imm: u32) -> Self {
        Self {
            op: SendOp::SendWithImm(imm),
            sges: SgeList::One(local),
            flags: SendFlags::SIGNALED,
        }
    }

    #[inline]
    pub const fn send_with_inv(local: Sge, rkey: u32) -> Self {
        Self {
            op: SendOp::SendWithInv(rkey),
            sges: SgeList::One(local),
            flags: SendFlags::SIGNALED,
        }
    }

    #[inline]
    pub const fn atomic(result: Sge, remote: RemoteAddr, op: AtomicOperation) -> Self {
        Self {
            op: SendOp::Atomic { remote, op },
            sges: SgeList::One(result),
            flags: SendFlags::SIGNALED,
        }
    }

    #[inline]
    pub const fn with_sges(mut self, sges: &'a [Sge]) -> Self {
        self.sges = SgeList::Slice(sges);
        self
    }

    #[inline]
    pub const fn unsignaled(mut self) -> Self {
        self.flags = SendFlags(self.flags.0 & !SendFlags::SIGNALED.0);
        self
    }

    #[inline]
    pub const fn fenced(mut self) -> Self {
        self.flags = self.flags.with(SendFlags::FENCED);
        self
    }
}

/// Unified stack-allocated receive work request.
#[derive(Clone, Copy, Debug)]
pub struct RecvWr<'a> {
    pub sges: SgeList<'a>,
}

impl<'a> RecvWr<'a> {
    #[inline]
    pub const fn one(sge: Sge) -> Self {
        Self {
            sges: SgeList::One(sge),
        }
    }

    #[inline]
    pub const fn scatter(sges: &'a [Sge]) -> Self {
        Self {
            sges: SgeList::Slice(sges),
        }
    }
}

/// Synchronous result of a batch post call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PostOutcome {
    /// Number of leading WRs retained in the QP's slot ring (accepted or possibly accepted).
    pub accepted: usize,
    /// Number of trailing WRs proven unposted and immediately returned.
    pub rejected: usize,
    /// `true` when the provider failed without identifying `bad_wr`; QP is now fenced.
    pub uncertain: bool,
    /// Provider errno (`0` on complete success).
    pub code: i32,
}

impl PostOutcome {
    #[inline]
    pub const fn is_complete(self) -> bool {
        self.code == 0 && self.rejected == 0 && !self.uncertain
    }
}

/// Compact decoded verbs completion entry (`Copy`, zero allocation).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cqe {
    pub wr_id: u64,
    pub qpn: u32,
    pub status: u32,
    pub opcode: u32,
    pub bytes: u32,
    pub flags: u32,
    pub imm: Option<u32>,
    pub invalidated_rkey: Option<u32>,
    pub source_qp: Option<u32>,
    pub vendor_err: u32,
}

impl Cqe {
    #[inline]
    pub const fn is_success(self) -> bool {
        self.status == 0
    }
}

/// Logical outcome delivered to a caller callback when a slot retires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompletionStatus {
    Success {
        bytes: u32,
        imm: Option<u32>,
        write_with_imm: bool,
        invalidated_rkey: Option<u32>,
        source_qp: Option<u32>,
    },
    Error {
        status: u32,
        vendor_err: u32,
        remote_effect_unknown: bool,
    },
    Drained {
        remote_effect_unknown: bool,
    },
}

/// Retired work request delivered directly to caller with zero Mutex/Arc overhead.
#[derive(Debug, PartialEq, Eq)]
pub struct Completed<T> {
    pub wr_id: u64,
    pub op: SlotOp,
    pub status: CompletionStatus,
    pub token: T,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sge_list_validates_bounds_and_overflow() {
        assert_eq!(
            SgeList::One(Sge::new(0x1000, 64, 1)).total_len().unwrap(),
            64
        );
        assert!(SgeList::One(Sge::new(0x1000, 0, 1)).total_len().is_err());
        assert!(SgeList::One(Sge::new(u64::MAX, 1, 1)).total_len().is_err());

        let sges = [Sge::new(0x1000, 128, 7), Sge::new(0x2000, 256, 7)];
        assert_eq!(SgeList::Slice(&sges).total_len().unwrap(), 384);
        assert_eq!(SgeList::Slice(&sges).sge_count(), 2);

        let empty: &[Sge] = &[];
        assert!(SgeList::Slice(empty).total_len().is_err());

        let overflow = [Sge::new(0x1000, u32::MAX, 1), Sge::new(0x2000, 1, 1)];
        assert!(SgeList::Slice(&overflow).total_len().is_err());

        assert_eq!(SgeList::Inline(b"hello").total_len().unwrap(), 5);
        assert!(SgeList::Inline(b"").total_len().is_err());
    }

    #[test]
    fn send_wr_builders_set_flags_and_ops() {
        let sge = Sge::new(0x1000, 4096, 42);
        let remote = RemoteAddr::new(0x8000, 99);

        let w = SendWr::write(sge, remote).unsignaled().fenced();
        assert!(!w.flags.contains(SendFlags::SIGNALED));
        assert!(w.flags.contains(SendFlags::FENCED));
        assert_eq!(w.op.slot_op(), SlotOp::Write);
        assert!(!w.op.requires_fence_after());

        let r = SendWr::read(sge, remote);
        assert!(r.flags.contains(SendFlags::SIGNALED));
        assert!(r.op.requires_fence_after());

        let inline = SendWr::send_inline(b"ping");
        assert!(inline.sges.is_inline());
        assert_eq!(inline.op.slot_op(), SlotOp::Send);
    }
}
