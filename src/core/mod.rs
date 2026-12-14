//! Unified zero-allocation RDMA core engine.
//!
//! Layers directly over `src/sys/` with:
//! - O(1) fixed-capacity [`SlotRing`] with intrusive freelist & `(tag, gen, slot)` `wr_id` encoding
//! - Lock-free atomic [`Budget`] accounting
//! - First-class static-slab [`MemoryRegion`] (0-RTT RDMA READ/WRITE) + optional Type-2B [`MemoryWindow`]
//! - Type-State RC Queue Pair ([`Qp<Init, T>`] -> [`Qp<Rts, T>`])
//! - Shared CQ [`CqGroup<T>`] with O(1) tag-indexed dispatch (zero `HashMap`)
//! - Shared Receive Queue [`SharedReceiveQueue<T>`]
//! - Linux sysfs/devfs [`inventory`] discovery and port link-speed queries
#![forbid(unsafe_code)]

pub mod budget;
pub mod cq;
pub mod device;
pub mod group;
pub mod inventory;
pub mod mr;
pub mod qp;
pub mod ring;
pub mod srq;
pub mod types;
pub mod wr;

pub use budget::Budget;
pub use cq::CompletionQueue;
pub use device::{AsyncEvent, ProtectionDomain};
pub use group::{CqGroup, MemberId};
pub use inventory::{PortAddress, link_speed_mbps};
pub use mr::{AccessFlags, MemoryRegion, MemoryWindow};
pub use qp::{Init, Qp, QpBuilder, Rts};
pub use ring::{SlotOp, SlotRing, WrId};
pub use srq::SharedReceiveQueue;
pub use types::{
    AtomicOperation, ConnectionParams, DeviceCapabilities, Limits, Link, Port, PortAttributes,
    QueueCapabilities, RemoteAccess, RemoteDescriptor, SharedQueueUsage, Usage,
};
pub use wr::{
    Completed, CompletionStatus, Cqe, PostOutcome, RecvWr, RemoteAddr, SendFlags, SendOp, SendWr,
    Sge, SgeList,
};
