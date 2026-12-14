//! Unified zero-allocation RDMA core engine.
//!
//! Layers directly over `src/sys/` with:
//! - O(1) fixed-capacity [`SlotRing`] with intrusive freelist & `(tag, gen, slot)` `wr_id` encoding
//! - Lock-free atomic budget accounting ([`Limits`], [`Usage`])
//! - First-class static-slab [`MemoryRegion`] (0-RTT RDMA READ/WRITE) + optional Type-2B [`MemoryWindow`]
//! - Type-State RC Queue Pair ([`Qp`] with [`Init`] -> [`Rts`])
//! - Shared CQ [`CqGroup`] with O(1) tag-indexed dispatch (zero `HashMap`)
//! - Shared Receive Queue [`SharedReceiveQueue`]
//! - Linux sysfs/devfs [`inventory`] discovery and port link-speed queries
#![deny(unsafe_code)]

pub(crate) mod budget;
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

pub use budget::{Limits, SharedQueueUsage, Usage};
pub use cq::CompletionQueue;
pub use device::{AsyncEvent, ProtectionDomain};
pub use group::{CqGroup, MemberId};
pub use inventory::{PortAddress, link_speed_mbps};
pub use mr::{AccessFlags, MemoryRegion, MemoryWindow};
pub use qp::{Init, Qp, QpBuilder, Rts};
pub use ring::{SlotOp, SlotRing, WrId};
pub use srq::SharedReceiveQueue;
pub use types::{
    AtomicOperation, ConnectionParams, DeviceCapabilities, Link, Port, PortAttributes,
    QueueCapabilities, RemoteAccess, RemoteDescriptor,
};
pub use wr::{
    Completed, CompletionStatus, Cqe, PostOutcome, RecvWr, RemoteAddr, SendFlags, SendOp, SendWr,
    Sge, SgeList,
};
