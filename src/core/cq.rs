//! Completion queue and optional completion channel for polling or event-driven waits.
#![forbid(unsafe_code)]

use crate::core::device::{PdInner, ProtectionDomain};
use crate::core::wr::Cqe;
use crate::resource::{Cleanup, Fault, Owner, Result};
use crate::{Error, sys};
use std::sync::{Arc, Mutex};
use std::time::Instant;

struct CqNative {
    pd: Arc<PdInner>,
    api: &'static sys::Native,
    cq: Option<sys::Cq>,
    channel: Option<sys::Channel>,
    shared_charge: bool,
}

impl Cleanup for CqNative {
    fn cleanup(&mut self) -> std::result::Result<(), Fault> {
        sys::destroy(&mut self.cq, "ibv_destroy_cq", self.api.ibv_destroy_cq)?;
        sys::destroy(
            &mut self.channel,
            "ibv_destroy_comp_channel",
            self.api.ibv_destroy_comp_channel,
        )?;
        if self.shared_charge {
            self.pd.budget.release_shared_cq();
        }
        Ok(())
    }
}

/// Shared lifetime anchor for a verbs CQ so QPs can never outlive their CQ.
pub(crate) struct CqAnchor {
    native: Mutex<Owner<CqNative>>,
    cq: sys::Cq,
    channel: Option<sys::Channel>,
    api: &'static sys::Native,
    pd: Arc<PdInner>,
}

impl CqAnchor {
    #[inline]
    pub(crate) fn raw_cq(&self) -> sys::Cq {
        self.cq
    }

    #[inline]
    pub(crate) fn pd(&self) -> &Arc<PdInner> {
        &self.pd
    }

    pub(crate) fn is_live(&self) -> Result<()> {
        let guard = self.native.lock().unwrap_or_else(|e| e.into_inner());
        guard.get().map(|_| ())
    }

    pub(crate) fn close(&self) -> Result<()> {
        let mut guard = self.native.lock().unwrap_or_else(|e| e.into_inner());
        guard.release().map(|_| ())
    }
}

#[cfg(feature = "tokio")]
struct AsyncNotifier {
    runtime: tokio::runtime::Id,
    channel: tokio::io::unix::AsyncFd<std::os::fd::OwnedFd>,
}

/// Owned verbs completion queue with optional completion-event channel.
///
/// Supports zero-allocation batch polling ([`CompletionQueue::poll`]) and
/// adaptive poll-then-arm event waiting ([`CompletionQueue::wait_event`]).
/// Because `CompletionQueue` holds exclusive polling ownership while QPs retain
/// an internal lifetime anchor, hot-path `poll()` takes **zero locks**.
pub struct CompletionQueue {
    anchor: Arc<CqAnchor>,
    capacity: u32,
    armed: bool,
    #[cfg(feature = "tokio")]
    notifier: Option<AsyncNotifier>,
}

impl ProtectionDomain {
    /// Create a completion queue with at least `capacity` CQE slots.
    pub fn create_cq(&self, capacity: u32, with_channel: bool) -> Result<CompletionQueue> {
        self.create_cq_inner(capacity, with_channel, false)
    }

    pub(crate) fn create_cq_inner(
        &self,
        capacity: u32,
        with_channel: bool,
        shared_charge: bool,
    ) -> Result<CompletionQueue> {
        if capacity == 0 || capacity > self.inner.caps.max_cq_entries || capacity > i32::MAX as u32
        {
            return Err(Error::Invalid("completion queue depth"));
        }
        let (api, ctx, _) = self.inner.native()?;
        if shared_charge {
            self.inner.budget.reserve_shared_cq()?;
        }
        let mut native = Owner::new(CqNative {
            pd: self.inner.clone(),
            api,
            cq: None,
            channel: None,
            shared_charge,
        });
        let init = (|| {
            let r = native.get_mut()?;
            let channel = if with_channel {
                let ch = api.channel(ctx)?;
                r.channel = Some(ch);
                Some(ch)
            } else {
                None
            };
            let (cq, enough) = api.cq(ctx, channel, capacity as i32)?;
            r.cq = Some(cq);
            if !enough {
                return Err(Error::Unsupported("requested CQ depth"));
            }
            Ok((cq, channel))
        })();
        let (cq, channel) = match init {
            Ok(pair) => pair,
            Err(err) => return Err(native.rollback(err)),
        };
        Ok(CompletionQueue {
            anchor: Arc::new(CqAnchor {
                native: Mutex::new(native),
                cq,
                channel,
                api,
                pd: self.inner.clone(),
            }),
            capacity,
            armed: false,
            #[cfg(feature = "tokio")]
            notifier: None,
        })
    }
}

impl CompletionQueue {
    /// Requested CQE capacity of this completion queue.
    #[inline]
    pub const fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Whether this CQ owns a completion channel for blocking/async waits.
    #[inline]
    pub fn has_channel(&self) -> bool {
        self.anchor.channel.is_some()
    }

    pub(crate) fn anchor(&self) -> Arc<CqAnchor> {
        self.anchor.clone()
    }

    /// Zero-allocation, lock-free batch poll (up to `out.len().min(32)` entries).
    #[inline]
    pub fn poll(&mut self, out: &mut [Cqe]) -> Result<usize> {
        self.anchor.api.poll_cq_core(self.anchor.cq, out, false)
    }

    /// Zero-allocation, lock-free batch poll decoding UD source QPNs.
    #[inline]
    pub fn poll_datagram(&mut self, out: &mut [Cqe]) -> Result<usize> {
        self.anchor.api.poll_cq_core(self.anchor.cq, out, true)
    }

    /// Arm the completion queue for its next completion event (one-shot).
    pub fn arm(&mut self) -> Result<()> {
        if self.armed {
            return Ok(());
        }
        self.anchor.api.arm(self.anchor.cq)?;
        self.armed = true;
        Ok(())
    }

    /// Block until a completion event arrives or `deadline` expires.
    pub fn wait_event(&mut self, deadline: Instant) -> Result<bool> {
        let ch = self
            .anchor
            .channel
            .ok_or(Error::Unsupported("completion channel"))?;
        let woken = self.anchor.api.wait_event(ch, self.anchor.cq, deadline)?;
        if woken {
            self.armed = false;
        }
        Ok(woken)
    }

    /// Duplicate the non-blocking completion channel fd for Tokio `AsyncFd` registration.
    #[cfg(feature = "tokio")]
    pub fn notification_fd(&self) -> Result<std::os::fd::OwnedFd> {
        let ch = self
            .anchor
            .channel
            .ok_or(Error::Unsupported("completion channel"))?;
        sys::Native::notification_fd(ch)
    }

    /// Consume one non-blocking completion event after reactor readiness.
    #[cfg(feature = "tokio")]
    pub fn consume_event(&mut self) -> Result<bool> {
        let ch = self
            .anchor
            .channel
            .ok_or(Error::Unsupported("completion channel"))?;
        let got = self.anchor.api.consume_event(ch, self.anchor.cq)?;
        if got {
            self.armed = false;
        }
        Ok(got)
    }

    /// Asynchronously wait for one completion channel notification on a Tokio I/O runtime.
    #[cfg(feature = "tokio")]
    pub async fn wait_event_async(&mut self) -> Result<()> {
        use tokio::io::{Interest, unix::AsyncFd};
        use tokio::runtime::Handle;

        const CHANNEL_READY: Interest = Interest::READABLE.add(Interest::ERROR);
        let reactor_error = |error: std::io::Error| Error::Native {
            operation: "Tokio completion channel",
            code: error.raw_os_error().unwrap_or(libc::EIO),
        };

        let ch = self
            .anchor
            .channel
            .ok_or(Error::Unsupported("completion channel"))?;
        loop {
            let runtime = Handle::try_current()
                .map_err(|_| Error::Invalid("Tokio I/O runtime required"))?
                .id();
            let notifier = match &mut self.notifier {
                Some(notifier) if notifier.runtime == runtime => notifier,
                slot => {
                    let fd = sys::Native::notification_fd(ch)?;
                    let channel =
                        AsyncFd::with_interest(fd, CHANNEL_READY).map_err(reactor_error)?;
                    slot.insert(AsyncNotifier { runtime, channel })
                }
            };
            let mut ready = notifier
                .channel
                .ready(CHANNEL_READY)
                .await
                .map_err(reactor_error)?;
            match self.anchor.api.consume_event(ch, self.anchor.cq) {
                Ok(true) => {
                    self.armed = false;
                    return Ok(());
                }
                Ok(false) if ready.ready().is_error() || ready.ready().is_read_closed() => {
                    return Err(Error::Native {
                        operation: "completion channel closed",
                        code: libc::EIO,
                    });
                }
                Ok(false) => ready.clear_ready(),
                Err(err) => return Err(err),
            }
        }
    }

    /// Explicitly destroy this CQ. Returns `Error::Busy` while any QP still references it.
    pub fn close(self) -> Result<()> {
        if Arc::strong_count(&self.anchor) > 1 {
            return Err(Error::Busy);
        }
        self.anchor.close()?;
        Ok(())
    }
}
