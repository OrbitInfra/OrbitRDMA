//! Unified, zero-allocation RDMA core layer shared by both transfer engines
//! (such as OrbiTE) and the safe host-buffer API.
//!
//! Architecture:
//! - [`ProtectionDomain`]: device context, port/GID, lock-free atomic [`Limits`]/[`Usage`], async events
//! - [`MemoryRegion`]: first-class static slab MR (0-RTT `rkey`, host/GPU raw ptr, IOVA `dmabuf`)
//! - [`MemoryWindow`]: optional Type-2B memory window with PD-scoped `KeyHistory`
//! - [`CompletionQueue`]: zero-alloc batch polling and poll-arm-wait completion channel
//! - [`Qp`]: Type-State RC queue pair (`Qp<Init, T>` -> `Qp<Rts, T>`) backed by O(1) [`SlotRing`]
//! - [`CqGroup`]: shared CQ with O(1) flat array dispatch via `WrId::tag` (zero `HashMap`)
//! - [`SharedReceiveQueue`]: shared receive pool backed by the same [`SlotRing`]

pub mod budget;
#[cfg(target_os = "linux")]
pub mod cq;
#[cfg(target_os = "linux")]
pub mod device;
#[cfg(target_os = "linux")]
pub mod group;
#[cfg(target_os = "linux")]
pub mod mr;
#[cfg(target_os = "linux")]
pub mod qp;
pub mod ring;
#[cfg(target_os = "linux")]
pub mod srq;
pub mod wr;

pub use budget::{Limits, Usage};
#[cfg(target_os = "linux")]
pub use cq::CompletionQueue;
#[cfg(target_os = "linux")]
pub use device::{AsyncEvent, ProtectionDomain};
#[cfg(target_os = "linux")]
pub use group::{CqGroup, MemberId};
#[cfg(target_os = "linux")]
pub use mr::{AccessFlags, MemoryRegion, MemoryWindow};
#[cfg(target_os = "linux")]
pub use qp::{Init, Qp, QpBuilder, Rts};
pub use ring::{MAX_SLOTS, NONE, Retired, SlotOp, SlotRing, WrId};
#[cfg(target_os = "linux")]
pub use srq::SharedReceiveQueue;
pub use wr::{
    Completed, CompletionStatus, Cqe, PostOutcome, RecvWr, RemoteAddr, SendFlags, SendOp, SendWr,
    Sge, SgeList,
};
