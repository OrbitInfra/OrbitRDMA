//! Device context, port selection, protection domain, and asynchronous events.
#![forbid(unsafe_code)]

use crate::core::budget::{Budget, Limits, Usage};
use crate::keys::KeyHistory;
use crate::resource::{Cleanup, Fault, Owner, Result};
use crate::{DeviceCapabilities, Error, Port, sys};
use std::ffi::OsStr;
use std::os::fd::RawFd;
use std::sync::{Arc, Mutex};

/// Decoded asynchronous verbs device/port event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AsyncEvent {
    pub kind: u32,
    pub port: u8,
}

struct PdNative {
    api: &'static sys::Native,
    ctx: Option<sys::Context>,
    pd: Option<sys::Pd>,
}

impl Cleanup for PdNative {
    fn cleanup(&mut self) -> std::result::Result<(), Fault> {
        sys::destroy(&mut self.pd, "ibv_dealloc_pd", self.api.ibv_dealloc_pd)?;
        sys::destroy(&mut self.ctx, "ibv_close_device", self.api.ibv_close_device)
    }
}

pub(crate) struct PdInner {
    native: Owner<PdNative>,
    pub(crate) caps: DeviceCapabilities,
    pub(crate) port: Port,
    pub(crate) budget: Budget,
    /// Cold-path Type-2B MW key history; completely off the data-plane hot path.
    keys: Mutex<KeyHistory>,
}

impl PdInner {
    pub(crate) fn native(&self) -> Result<(&'static sys::Native, sys::Context, sys::Pd)> {
        let d = self.native.get()?;
        Ok((
            d.api,
            d.ctx.ok_or(Error::Closed)?,
            d.pd.ok_or(Error::Closed)?,
        ))
    }

    pub(crate) fn burn_key(&self, seed: u32) -> Result<u32> {
        let mut keys = self.keys.lock().unwrap_or_else(|e| e.into_inner());
        keys.burn(seed)
    }

    pub(crate) fn key_indices(&self) -> usize {
        self.keys.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

/// An open verbs device context, selected port/GID, and protection domain.
///
/// Cloning shares the same underlying protection domain; children (MRs, CQs,
/// QPs, SRQs, MWs) keep the PD alive through physical retirement.
#[derive(Clone)]
pub struct ProtectionDomain {
    pub(crate) inner: Arc<PdInner>,
}

impl ProtectionDomain {
    /// Open an RDMA device on the specified active port and GID index.
    pub fn open(
        name: impl AsRef<OsStr>,
        port_num: u8,
        gid_index: u8,
        limits: Limits,
    ) -> Result<Self> {
        if port_num == 0 {
            return Err(Error::Invalid("port number"));
        }
        let api = sys::get().map_err(Error::Load)?;
        let ctx = api.open(name.as_ref())?;
        let mut native = Owner::new(PdNative {
            api,
            ctx: Some(ctx),
            pd: None,
        });
        let init = (|| {
            let caps = api.caps(ctx)?;
            if port_num > caps.physical_ports {
                return Err(Error::Invalid("port number"));
            }
            let port = api.port(ctx, port_num, gid_index)?;
            native.get_mut()?.pd = Some(api.pd(ctx)?);
            Ok((caps, port))
        })();
        let (caps, port) = init.map_err(|err| native.rollback(err))?;
        Ok(Self {
            inner: Arc::new(PdInner {
                native,
                caps,
                port,
                budget: Budget::new(limits),
                keys: Mutex::new(KeyHistory::new(limits.key_indices)),
            }),
        })
    }

    /// Device-wide verbs capabilities reported by `ibv_query_device`.
    #[inline]
    pub fn capabilities(&self) -> DeviceCapabilities {
        self.inner.caps
    }

    /// Active port, link layer, LID, GID, and MTU selected at open time.
    #[inline]
    pub fn port(&self) -> Port {
        self.inner.port
    }

    /// Configured admission limits for this protection domain.
    #[inline]
    pub fn limits(&self) -> Limits {
        self.inner.budget.limits()
    }

    /// Lock-free snapshot of live and quarantined resource usage.
    pub fn usage(&self) -> Usage {
        self.inner.budget.snapshot(self.inner.key_indices())
    }

    /// Non-blocking file descriptor for asynchronous verbs events (`ibv_context::async_fd`).
    pub fn async_fd(&self) -> Result<RawFd> {
        let (_, ctx, _) = self.inner.native()?;
        sys::Native::async_fd(ctx)
    }

    /// Poll one pending asynchronous device/port event without blocking.
    pub fn poll_async_event(&self) -> Result<Option<AsyncEvent>> {
        let (api, ctx, _) = self.inner.native()?;
        Ok(api
            .poll_async_event(ctx)?
            .map(|(kind, port)| AsyncEvent { kind, port }))
    }

    /// Verify the selected port/GID still matches the configuration observed at open time.
    pub fn verify_port(&self) -> Result<()> {
        let (api, ctx, _) = self.inner.native()?;
        if api.port(ctx, self.inner.port.number, self.inner.port.gid_index)? != self.inner.port {
            return Err(Error::Invalid("selected route changed"));
        }
        Ok(())
    }

    /// Query raw `ibv_query_port` attributes for the selected port.
    pub fn query_port_attributes(&self) -> Result<crate::PortAttributes> {
        let (api, ctx, _) = self.inner.native()?;
        api.query_port_attributes(ctx, self.inner.port.number)
    }

    /// Query the effective port link speed in Mb/s via `ibv_query_port_speed`, if exported.
    pub fn query_port_speed(&self) -> Result<Option<u64>> {
        let (api, ctx, _) = self.inner.native()?;
        api.query_port_speed(ctx, self.inner.port.number)
    }

    /// Close this protection domain. Returns `Error::Busy` while any child handle
    /// or clone still references it.
    pub fn close(mut self) -> Result<()> {
        let inner = Arc::get_mut(&mut self.inner).ok_or(Error::Busy)?;
        inner.native.release()?;
        Ok(())
    }

    /// Returns `true` if both handles refer to the same underlying protection domain.
    #[inline]
    pub fn same_pd(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}
