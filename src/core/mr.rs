//! Static slab memory regions (0-RTT RDMA) and optional Type-2B memory windows.
//!
//! Unlike the legacy owned-only API, [`MemoryRegion`] is a first-class, zero-lock
//! registration supporting:
//! - static remote keys (`rkey`) for 0-RTT one-sided RDMA READ/WRITE,
//! - caller-owned host or CUDA (peermem) pointers via [`ProtectionDomain::register_raw`],
//! - standard rdma-core IOVA-aware dma-buf imports (with the `dmabuf` feature),
//! - optional Type-2B [`MemoryWindow`] allocation when per-grant revocation is desired.
#![allow(unsafe_code)]

use crate::core::device::{PdInner, ProtectionDomain};
use crate::core::wr::{RemoteAddr, Sge};
use crate::resource::{Cleanup, Fault, Owner, Result};
use crate::{Error, sys};
use std::any::Any;
use std::ffi::c_void;
#[cfg(feature = "dmabuf")]
use std::os::fd::RawFd;
use std::sync::Arc;

/// Access flags for registering a [`MemoryRegion`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccessFlags(u32);

impl AccessFlags {
    pub const LOCAL_WRITE: Self = Self(sys::ffi::IBV_ACCESS_LOCAL_WRITE);
    pub const REMOTE_READ: Self = Self(sys::ffi::IBV_ACCESS_REMOTE_READ);
    pub const REMOTE_WRITE: Self = Self(sys::ffi::IBV_ACCESS_REMOTE_WRITE);
    pub const REMOTE_ATOMIC: Self = Self(sys::ffi::IBV_ACCESS_REMOTE_ATOMIC);
    pub const MW_BIND: Self = Self(sys::ffi::IBV_ACCESS_MW_BIND);

    /// Standard 0-RTT slab permissions: local write + remote read + remote write.
    pub const SLAB_RW: Self = Self(
        sys::ffi::IBV_ACCESS_LOCAL_WRITE
            | sys::ffi::IBV_ACCESS_REMOTE_READ
            | sys::ffi::IBV_ACCESS_REMOTE_WRITE,
    );

    #[inline]
    pub const fn bits(self) -> u32 {
        self.0
    }

    #[inline]
    pub const fn with(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

struct MrNative {
    pd: Arc<PdInner>,
    api: &'static sys::Native,
    mr: Option<sys::Mr>,
    len: usize,
    owner: Option<Box<dyn Any + Send + Sync>>,
}

impl Cleanup for MrNative {
    fn cleanup(&mut self) -> std::result::Result<(), Fault> {
        sys::destroy(&mut self.mr, "ibv_dereg_mr", self.api.ibv_dereg_mr)?;
        self.pd.budget.release_region(self.len);
        Ok(())
    }
}

/// A registered RDMA memory region with immutable `lkey`, `rkey`, and registered IOVA.
///
/// Constructing [`Sge`] or [`RemoteAddr`] slices from a `MemoryRegion` is lock-free
/// and O(1). Failed deregistration returns [`Error::Unquiesced`] and retains the
/// PD, optional backing owner, and capacity charge without retrying.
pub struct MemoryRegion {
    native: Owner<MrNative>,
    iova: u64,
    len: usize,
    lkey: u32,
    rkey: u32,
    access: AccessFlags,
}

impl ProtectionDomain {
    /// Register an externally owned host or GPU (peermem) memory range.
    ///
    /// # Safety
    /// The caller must guarantee that `[addr, addr + len)` remains valid, pinned/mapped
    /// at the same virtual address, and alive until [`MemoryRegion::deregister`] succeeds
    /// (or forever if deregistration returns [`Error::Unquiesced`]). If `owner` is
    /// provided, it is kept alive until successful deregistration.
    pub unsafe fn register_raw(
        &self,
        addr: *mut c_void,
        len: usize,
        access: AccessFlags,
        owner: Option<Box<dyn Any + Send + Sync>>,
    ) -> Result<MemoryRegion> {
        let iova = addr as usize as u64;
        if len == 0 || iova == 0 || iova.checked_add(len as u64).is_none() {
            return Err(Error::Invalid("memory region range"));
        }
        if access.contains(AccessFlags::MW_BIND) && !self.inner.caps.type_2b_windows {
            return Err(Error::Unsupported("type 2B memory windows"));
        }
        let (api, _, pd) = self.inner.native()?;
        self.inner.budget.reserve_region(len)?;
        let mr = match api.register_access(pd, addr, len, access.bits()) {
            Ok(mr) => mr,
            Err(err) => {
                self.inner.budget.release_region(len);
                return Err(err);
            }
        };
        let lkey = sys::local_key(mr);
        let rkey = sys::Native::remote_key(mr);
        Ok(MemoryRegion {
            native: Owner::new(MrNative {
                pd: self.inner.clone(),
                api,
                mr: Some(mr),
                len,
                owner,
            }),
            iova,
            len,
            lkey,
            rkey,
            access,
        })
    }

    /// Register an exported dma-buf allocation via `ibv_reg_dmabuf_mr`.
    ///
    /// `iova` is the device/virtual address paired with `offset` inside `fd`.
    /// All [`MemoryRegion::sge`] and [`MemoryRegion::remote`] bounds use `iova`
    /// (even when libibverbs records the export offset in `ibv_mr::addr`).
    ///
    /// # Safety
    /// The caller must keep the underlying allocation and `fd` valid until
    /// [`MemoryRegion::deregister`] succeeds (or forever on [`Error::Unquiesced`]).
    #[cfg(feature = "dmabuf")]
    pub unsafe fn register_dmabuf(
        &self,
        iova: u64,
        offset: u64,
        len: usize,
        fd: RawFd,
        access: AccessFlags,
        owner: Option<Box<dyn Any + Send + Sync>>,
    ) -> Result<MemoryRegion> {
        if len == 0
            || iova.checked_add(len as u64).is_none()
            || offset.checked_add(len as u64).is_none()
        {
            return Err(Error::Invalid("dmabuf range"));
        }
        let (api, _, pd) = self.inner.native()?;
        self.inner.budget.reserve_region(len)?;
        let mr = match api.register_dmabuf(pd, offset, len, iova, fd, access.bits()) {
            Ok(mr) => mr,
            Err(err) => {
                self.inner.budget.release_region(len);
                return Err(err);
            }
        };
        let lkey = sys::local_key(mr);
        let rkey = sys::Native::remote_key(mr);
        Ok(MemoryRegion {
            native: Owner::new(MrNative {
                pd: self.inner.clone(),
                api,
                mr: Some(mr),
                len,
                owner,
            }),
            iova,
            len,
            lkey,
            rkey,
            access,
        })
    }
}

impl MemoryRegion {
    /// Registered base IOVA (host pointer or dma-buf IOVA).
    #[inline]
    pub const fn addr(&self) -> u64 {
        self.iova
    }

    /// Registered length in bytes.
    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Local key (`ibv_mr::lkey`).
    #[inline]
    pub const fn lkey(&self) -> u32 {
        self.lkey
    }

    /// Static remote key (`ibv_mr::rkey`) for 0-RTT one-sided RDMA.
    #[inline]
    pub const fn rkey(&self) -> u32 {
        self.rkey
    }

    /// Access flags granted when this MR was registered.
    #[inline]
    pub const fn access(&self) -> AccessFlags {
        self.access
    }

    /// Build a bounds-checked local [`Sge`] in O(1) without locking.
    #[inline]
    pub fn sge(&self, offset: usize, len: u32) -> Result<Sge> {
        if len == 0 {
            return Err(Error::Invalid("zero SGE length"));
        }
        let end = offset
            .checked_add(len as usize)
            .ok_or(Error::Invalid("SGE offset overflow"))?;
        if end > self.len {
            return Err(Error::Invalid("SGE out of MR bounds"));
        }
        Ok(Sge::new(self.iova + offset as u64, len, self.lkey))
    }

    /// Build a bounds-checked [`RemoteAddr`] using this MR's static `rkey`.
    #[inline]
    pub fn remote(&self, offset: usize, len: usize) -> Result<RemoteAddr> {
        if len == 0 {
            return Err(Error::Invalid("zero remote range"));
        }
        let end = offset
            .checked_add(len)
            .ok_or(Error::Invalid("remote offset overflow"))?;
        if end > self.len {
            return Err(Error::Invalid("remote range out of MR bounds"));
        }
        Ok(RemoteAddr::new(self.iova + offset as u64, self.rkey))
    }

    pub(crate) fn native_mr(&self) -> Result<sys::Mr> {
        self.native.get()?.mr.ok_or(Error::Closed)
    }

    pub(crate) fn pd_inner(&self) -> Result<&Arc<PdInner>> {
        Ok(&self.native.get()?.pd)
    }

    /// Explicitly deregister this MR. On failure returns [`Error::Unquiesced`]
    /// and retains the PD, optional backing owner, and budget charge.
    pub fn deregister(mut self) -> Result<()> {
        self.native.release()?;
        Ok(())
    }

    /// Explicitly deregister this MR and return the caller-supplied `owner` on success.
    pub fn deregister_owner(mut self) -> Result<Option<Box<dyn Any + Send + Sync>>> {
        Ok(self.native.release()?.and_then(|mut n| n.owner.take()))
    }
}

struct MwNative {
    pd: Arc<PdInner>,
    api: &'static sys::Native,
    mw: Option<sys::Mw>,
}

impl Cleanup for MwNative {
    fn cleanup(&mut self) -> std::result::Result<(), Fault> {
        self.api.free_window(&mut self.mw)?;
        self.pd.budget.release_window();
        Ok(())
    }
}

/// Optional Type-2B memory window allocated on a [`ProtectionDomain`].
///
/// Burned keys are tracked in the PD's cold-path `KeyHistory` so recycled
/// provider indices never collide with previously revoked rkeys.
pub struct MemoryWindow {
    native: Owner<MwNative>,
    rkey: u32,
}

impl ProtectionDomain {
    /// Allocate an optional Type-2B memory window with a fresh, non-colliding `rkey`.
    pub fn allocate_window(&self) -> Result<MemoryWindow> {
        if !self.inner.caps.type_2b_windows {
            return Err(Error::Unsupported("type 2B memory windows"));
        }
        let (api, _, pd) = self.inner.native()?;
        self.inner.budget.reserve_window()?;
        let (mw, seed) = match api.window(pd) {
            Ok(pair) => pair,
            Err(err) => {
                self.inner.budget.release_window();
                return Err(err);
            }
        };
        let mut native = Owner::new(MwNative {
            pd: self.inner.clone(),
            api,
            mw: Some(mw),
        });
        let rkey = match self.inner.burn_key(seed) {
            Ok(key) => key,
            Err(err) => return Err(native.rollback(err)),
        };
        Ok(MemoryWindow { native, rkey })
    }
}

impl MemoryWindow {
    /// Fresh burned `rkey` assigned to this window for binding.
    #[inline]
    pub const fn rkey(&self) -> u32 {
        self.rkey
    }

    pub(crate) fn native_mw(&self) -> Result<sys::Mw> {
        self.native.get()?.mw.ok_or(Error::Closed)
    }

    /// Deallocate this Type-2B window after invalidation or QP reset.
    pub fn close(mut self) -> Result<()> {
        self.native.release()?;
        Ok(())
    }
}
