//! High-performance Linux RDMA library built on a unified zero-allocation core.
//!
//! Architecture:
//! - [`core`]: zero-allocation, lock-free O(1) slot rings, static slab [`MemoryRegion`]
//!   (0-RTT RDMA READ/WRITE) + optional Type-2B [`MemoryWindow`], Type-State RC QPs
//!   ([`Qp<Init, T>`] -> [`Qp<Rts, T>`]), O(1) tag-routed [`CqGroup<T>`], and
//!   [`SharedReceiveQueue<T>`].
//! - [`safe`]: thin lock-free safe host-buffer facade ([`HostBuffer`], [`RegisteredBuffer`],
//!   [`BufferLoan`]) directly over [`core`].
//! - [`cm`] *(optional feature `cm`)*: blocking standard RDMA-CM connection management.
#![deny(unsafe_code)]

#[cfg(not(target_os = "linux"))]
compile_error!("orbit-rdma requires a Linux target and rdma-core development headers");

#[cfg(target_os = "linux")]
pub mod core;
#[cfg(target_os = "linux")]
mod handshake;
#[cfg(target_os = "linux")]
mod keys;
#[cfg(target_os = "linux")]
mod resource;
#[cfg(target_os = "linux")]
pub mod safe;
#[cfg(target_os = "linux")]
mod sys;

#[cfg(target_os = "linux")]
pub use core::{
    AccessFlags, AsyncEvent, AtomicOperation, Budget, Completed, CompletionQueue, CompletionStatus,
    ConnectionParams, CqGroup, Cqe, DeviceCapabilities, Init, Limits, Link, MemberId, MemoryRegion,
    MemoryWindow, Port, PortAddress, PortAttributes, PostOutcome, ProtectionDomain, Qp, QpBuilder,
    QueueCapabilities, RecvWr, RemoteAccess, RemoteAddr, RemoteDescriptor, Rts, SendFlags, SendOp,
    SendWr, Sge, SgeList, SharedQueueUsage, SharedReceiveQueue, SlotOp, SlotRing, Usage, WrId,
    inventory, link_speed_mbps,
};
#[cfg(target_os = "linux")]
pub use safe::{BufferLoan, HostBuffer, ReadGuard, RegisteredBuffer, WriteGuard};

/// Blocking standard RDMA-CM connection management.
#[cfg(all(target_os = "linux", feature = "cm"))]
pub mod cm {
    pub use crate::sys::cm::{CmConnection, CmListener, CmMessage};
}

use std::{error, ffi::OsString, fmt, io};

/// Failure to load the host's verbs function table.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum LoadError {
    /// The dynamic loader's diagnostic for `libibverbs.so.1`.
    Unavailable(String),
    /// A required export was absent from the loaded library.
    MissingSymbol(&'static str),
}

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(reason) => write!(f, "could not load libibverbs.so.1: {reason}"),
            Self::MissingSymbol(name) => write!(f, "libibverbs.so.1 is missing {name}"),
        }
    }
}

impl error::Error for LoadError {}

/// Device discovery, native resource, or ownership error.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The verbs runtime could not be initialized.
    Load(LoadError),
    /// Device enumeration failed after the runtime had loaded.
    DeviceList(io::Error),
    /// The caller's control stream failed during connection setup.
    ControlIo(io::Error),
    DeviceNotFound(OsString),
    Invalid(&'static str),
    Unsupported(&'static str),
    Exhausted(&'static str),
    Busy,
    Closed,
    PermissionDenied,
    Native {
        operation: &'static str,
        code: i32,
    },
    /// A native destructor failed. Its dependent owners remain quarantined.
    Unquiesced {
        operation: &'static str,
        code: i32,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Load(error) => error.fmt(f),
            Self::DeviceList(error) => write!(f, "could not enumerate RDMA devices: {error}"),
            Self::ControlIo(error) => write!(f, "RDMA control stream: {error}"),
            Self::DeviceNotFound(name) => write!(f, "RDMA device {name:?} was not found"),
            Self::Invalid(what) => write!(f, "invalid {what}"),
            Self::Unsupported(what) => write!(f, "provider does not support {what}"),
            Self::Exhausted(what) => write!(f, "{what} limit reached"),
            Self::Busy => f.write_str("resource is still in use"),
            Self::Closed => f.write_str("resource is closed"),
            Self::PermissionDenied => f.write_str("registration does not permit this access"),
            Self::Native { operation, code } => write!(f, "{operation} failed ({code})"),
            Self::Unquiesced { operation, code } => {
                write!(f, "{operation} failed ({code}), native owners retained")
            }
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        Some(match self {
            Self::Load(error) => error,
            Self::DeviceList(error) | Self::ControlIo(error) => error,
            _ => return None,
        })
    }
}

/// Lists device names reported by `libibverbs`, without opening a device.
///
/// The first call loads the runtime and caches the result for the process
/// lifetime. Each successful call takes a fresh inventory. An empty list is a
/// successful enumeration on a host with no visible RDMA devices.
///
/// ```no_run
/// for name in orbit_rdma::devices()? {
///     println!("{}", name.to_string_lossy());
/// }
/// # Ok::<(), orbit_rdma::Error>(())
/// ```
#[cfg(target_os = "linux")]
pub fn devices() -> Result<Vec<OsString>, Error> {
    sys::get()
        .map_err(Error::Load)?
        .devices()
        .map_err(Error::DeviceList)
}
