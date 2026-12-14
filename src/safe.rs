//! Thin, zero-mutex safe host-buffer facade directly over [`crate::core`].
//!
//! Applications that want OrbitRDMA to manage host-memory lifetimes safely without
//! writing `unsafe` register a [`HostBuffer`] into a [`RegisteredBuffer`] and obtain
//! lock-free [`BufferLoan`] tokens to attach directly to [`crate::core::Qp`] or
//! [`crate::core::CqGroup`]. Concurrent reads share the buffer without blocking;
//! writes and deregistration enforce exclusive ownership atomically.
#![allow(unsafe_code)]

use crate::Error;
use crate::core::device::ProtectionDomain;
use crate::core::mr::{AccessFlags, MemoryRegion};
use crate::core::wr::{RemoteAddr, Sge};
use crate::resource::Result;
use std::fmt;
use std::ops::{Deref, DerefMut, Range};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};

/// Exclusive ownership of initialized host storage at a stable virtual address.
pub struct HostBuffer {
    address: NonNull<u8>,
    len: usize,
    _owner: Box<dyn Send + Sync>,
}

// SAFETY: construction transfers exclusive ownership of stable initialized storage.
unsafe impl Send for HostBuffer {}
// SAFETY: safe mutation requires exclusivity (`&mut self`), and shared access is read-only.
unsafe impl Sync for HostBuffer {}

impl HostBuffer {
    /// Adopts a non-empty `Vec<u8>` without copying its bytes.
    pub fn from_vec(mut bytes: Vec<u8>) -> Result<Self> {
        if bytes.is_empty() {
            return Err(Error::Invalid("empty host buffer"));
        }
        let address = NonNull::new(bytes.as_mut_ptr()).ok_or(Error::Invalid("host address"))?;
        Ok(Self {
            address,
            len: bytes.len(),
            _owner: Box::new(bytes),
        })
    }

    /// Adopts an external owner's exclusive loan of initialized host memory.
    ///
    /// # Safety
    /// The allocation at `address` must remain writable and at the same address
    /// for `len` bytes until `owner` drops, even if this object is forgotten.
    /// The caller must exclude every other CPU and DMA access to those bytes
    /// for that entire lifetime.
    pub unsafe fn from_external<T: Send + Sync + 'static>(
        owner: T,
        address: NonNull<u8>,
        len: usize,
    ) -> Result<Self> {
        if len == 0
            || len > isize::MAX as usize
            || (address.as_ptr() as usize).checked_add(len).is_none()
        {
            return Err(Error::Invalid("external host range"));
        }
        Ok(Self {
            address,
            len,
            _owner: Box::new(owner),
        })
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl fmt::Debug for HostBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostBuffer")
            .field("addr", &self.address)
            .field("len", &self.len)
            .finish()
    }
}

impl AsRef<[u8]> for HostBuffer {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: an unregistered HostBuffer has exclusive ownership of its initialized bytes.
        unsafe { std::slice::from_raw_parts(self.address.as_ptr(), self.len) }
    }
}

impl AsMut<[u8]> for HostBuffer {
    #[inline]
    fn as_mut(&mut self) -> &mut [u8] {
        // SAFETY: `&mut self` guarantees exclusive access to the initialized bytes.
        unsafe { std::slice::from_raw_parts_mut(self.address.as_ptr(), self.len) }
    }
}

/// Lock-free reader/writer lease counter:
/// - `0`: idle
/// - `> 0`: active concurrent read leases (CPU reads and/or outbound RDMA SEND/WRITE)
/// - `-1`: exclusive write lease (CPU write or inbound RDMA RECV/READ target)
struct LeaseState {
    count: AtomicIsize,
}

impl LeaseState {
    fn new() -> Self {
        Self {
            count: AtomicIsize::new(0),
        }
    }

    #[inline]
    fn acquire_read(&self) -> Result<()> {
        let mut cur = self.count.load(Ordering::Acquire);
        loop {
            if cur < 0 || cur == isize::MAX {
                return Err(Error::Busy);
            }
            match self.count.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(next) => cur = next,
            }
        }
    }

    #[inline]
    fn release_read(&self) {
        let prev = self.count.fetch_sub(1, Ordering::Release);
        debug_assert!(prev > 0);
    }

    #[inline]
    fn acquire_write(&self) -> Result<()> {
        self.count
            .compare_exchange(0, -1, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| Error::Busy)
    }

    #[inline]
    fn release_write(&self) {
        let prev = self.count.swap(0, Ordering::Release);
        debug_assert_eq!(prev, -1);
    }

    #[inline]
    fn is_idle(&self) -> bool {
        self.count.load(Ordering::Acquire) == 0
    }
}

struct RegisteredInner {
    mr: MemoryRegion,
    lease: LeaseState,
}

/// An owned host buffer registered with a [`ProtectionDomain`].
///
/// Uses a lock-free atomic read/write lease counter: multiple concurrent CPU reads
/// and outbound DMA reads (SEND / RDMA WRITE) succeed without locking, while CPU
/// writes, inbound DMA writes (RECV / RDMA READ), and deregistration require exclusivity.
///
/// Ownership of the underlying [`HostBuffer`] lives inside the [`MemoryRegion`]'s
/// quarantine-aware owner slot, so dropping a `RegisteredBuffer` while DMA is still
/// in flight or if `ibv_dereg_mr` fails can never free live DMA backing memory.
pub struct RegisteredBuffer {
    inner: Option<Arc<RegisteredInner>>,
    address: NonNull<u8>,
    len: usize,
}

// SAFETY: `RegisteredBuffer` synchronizes all host/DMA access via `LeaseState`,
// and `HostBuffer` + `MemoryRegion` are both `Send + Sync`.
unsafe impl Send for RegisteredBuffer {}
// SAFETY: `&RegisteredBuffer` only permits synchronized read/write loans via `LeaseState`.
unsafe impl Sync for RegisteredBuffer {}

/// A token representing an active DMA read or write lease on a [`RegisteredBuffer`].
///
/// Attach this as the token `T` on [`crate::core::Qp`] or [`crate::core::CqGroup`];
/// dropping the returned [`crate::core::Completed`] releases the lease automatically.
pub struct BufferLoan {
    inner: Arc<RegisteredInner>,
    write: bool,
}

impl fmt::Debug for BufferLoan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferLoan")
            .field("write", &self.write)
            .finish()
    }
}

impl Drop for BufferLoan {
    #[inline]
    fn drop(&mut self) {
        if self.write {
            self.inner.lease.release_write();
        } else {
            self.inner.lease.release_read();
        }
    }
}

/// Shared CPU read guard over a range of a [`RegisteredBuffer`].
pub struct ReadGuard<'a> {
    buf: &'a RegisteredBuffer,
    range: Range<usize>,
}

impl Deref for ReadGuard<'_> {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        // SAFETY: `ReadGuard` holds a read lease excluding all CPU and DMA writers.
        let slice = unsafe { std::slice::from_raw_parts(self.buf.address.as_ptr(), self.buf.len) };
        &slice[self.range.clone()]
    }
}

impl Drop for ReadGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if let Some(inner) = &self.buf.inner {
            inner.lease.release_read();
        }
    }
}

/// Exclusive CPU write guard over a range of a [`RegisteredBuffer`].
pub struct WriteGuard<'a> {
    buf: &'a RegisteredBuffer,
    range: Range<usize>,
}

impl Deref for WriteGuard<'_> {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        // SAFETY: `WriteGuard` holds the sole exclusive lease over this buffer.
        let slice = unsafe { std::slice::from_raw_parts(self.buf.address.as_ptr(), self.buf.len) };
        &slice[self.range.clone()]
    }
}

impl DerefMut for WriteGuard<'_> {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: `WriteGuard` holds the sole exclusive lease over this buffer.
        let slice =
            unsafe { std::slice::from_raw_parts_mut(self.buf.address.as_ptr(), self.buf.len) };
        &mut slice[self.range.clone()]
    }
}

impl Drop for WriteGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if let Some(inner) = &self.buf.inner {
            inner.lease.release_write();
        }
    }
}

impl ProtectionDomain {
    /// Register an owned [`HostBuffer`] with `access` flags, returning a [`RegisteredBuffer`].
    pub fn register_buffer(
        &self,
        buffer: HostBuffer,
        access: AccessFlags,
    ) -> Result<RegisteredBuffer> {
        let address = buffer.address;
        let len = buffer.len;
        // SAFETY: `buffer` is transferred into `MemoryRegion`'s owner slot so it stays
        // alive and pinned until `ibv_dereg_mr` succeeds (or forever on `Unquiesced`).
        let mr = unsafe {
            self.register_raw(address.as_ptr().cast(), len, access, Some(Box::new(buffer)))
        }?;
        Ok(RegisteredBuffer {
            inner: Some(Arc::new(RegisteredInner {
                mr,
                lease: LeaseState::new(),
            })),
            address,
            len,
        })
    }
}

impl RegisteredBuffer {
    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn inner(&self) -> Result<&Arc<RegisteredInner>> {
        self.inner.as_ref().ok_or(Error::Closed)
    }

    /// Underlying [`MemoryRegion`] metadata (`lkey`, `rkey`, `iova`, `access`).
    #[inline]
    pub fn mr(&self) -> Result<&MemoryRegion> {
        Ok(&self.inner()?.mr)
    }

    fn check_range(&self, range: &Range<usize>) -> Result<()> {
        if range.start >= range.end || range.end > self.len {
            return Err(Error::Invalid("buffer range"));
        }
        Ok(())
    }

    /// Acquire a shared CPU read guard (non-blocking; fails with [`Error::Busy`] if a writer holds the buffer).
    pub fn read(&self, range: Range<usize>) -> Result<ReadGuard<'_>> {
        self.check_range(&range)?;
        self.inner()?.lease.acquire_read()?;
        Ok(ReadGuard { buf: self, range })
    }

    /// Acquire an exclusive CPU write guard (fails with [`Error::Busy`] if any reader or writer is active).
    pub fn write(&self, range: Range<usize>) -> Result<WriteGuard<'_>> {
        self.check_range(&range)?;
        self.inner()?.lease.acquire_write()?;
        Ok(WriteGuard { buf: self, range })
    }

    /// Acquire a DMA read lease (`SEND` / outbound `RDMA WRITE`) and its [`Sge`].
    #[inline]
    pub fn read_loan(&self, range: Range<usize>) -> Result<(Sge, BufferLoan)> {
        self.check_range(&range)?;
        let inner = self.inner()?;
        let len = u32::try_from(range.end - range.start)
            .map_err(|_| Error::Invalid("SGE length exceeds u32::MAX"))?;
        let sge = inner.mr.sge(range.start, len)?;
        inner.lease.acquire_read()?;
        Ok((
            sge,
            BufferLoan {
                inner: inner.clone(),
                write: false,
            },
        ))
    }

    /// Acquire an exclusive DMA write lease (`RECV` / inbound `RDMA READ`) and its [`Sge`].
    #[inline]
    pub fn write_loan(&self, range: Range<usize>) -> Result<(Sge, BufferLoan)> {
        self.check_range(&range)?;
        let inner = self.inner()?;
        let len = u32::try_from(range.end - range.start)
            .map_err(|_| Error::Invalid("SGE length exceeds u32::MAX"))?;
        let sge = inner.mr.sge(range.start, len)?;
        inner.lease.acquire_write()?;
        Ok((
            sge,
            BufferLoan {
                inner: inner.clone(),
                write: true,
            },
        ))
    }

    /// Build a static remote address descriptor for `[range)` (for 0-RTT slab RDMA).
    #[inline]
    pub fn remote(&self, range: Range<usize>) -> Result<RemoteAddr> {
        self.check_range(&range)?;
        self.inner()?
            .mr
            .remote(range.start, range.end - range.start)
    }

    /// Deregister the memory region and recover the owned [`HostBuffer`].
    ///
    /// Returns [`Error::Busy`] without consuming this buffer if any [`BufferLoan`]
    /// or CPU guard is still live. If the provider fails `ibv_dereg_mr`, the
    /// backing buffer is quarantined together with the MR and [`Error::Unquiesced`]
    /// is returned.
    pub fn deregister(&mut self) -> Result<HostBuffer> {
        let inner_ref = self.inner.as_ref().ok_or(Error::Closed)?;
        if !inner_ref.lease.is_idle() || Arc::strong_count(inner_ref) != 1 {
            return Err(Error::Busy);
        }
        let arc = self.inner.take().ok_or(Error::Closed)?;
        let inner = Arc::try_unwrap(arc).map_err(|arc| {
            self.inner = Some(arc);
            Error::Busy
        })?;
        let owner = inner.mr.deregister_owner()?.ok_or(Error::Closed)?;
        owner
            .downcast::<HostBuffer>()
            .map(|b| *b)
            .map_err(|_| Error::Closed)
    }
}
