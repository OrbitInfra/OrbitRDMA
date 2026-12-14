//! Lock-free atomic protection-domain resource accounting.
//!
//! Replaces the coarse global `Mutex<Ledger>` on the hot path. When a limit is
//! `usize::MAX` (`Limits::unlimited()`), reservation compiles down to a single
//! relaxed atomic add with zero CAS loop.
#![forbid(unsafe_code)]

use crate::Error;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Admission limits for one protection domain, including quarantined resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Combined byte budget for all SQ and RQ payloads retained by the provider.
    pub in_flight_bytes: usize,
    pub queue_pairs: usize,
    pub regions: usize,
    pub registered_bytes: usize,
    pub windows: usize,
    pub key_indices: usize,
    pub range_loans: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            in_flight_bytes: 1 << 30,
            queue_pairs: 128,
            regions: 256,
            registered_bytes: 1 << 30,
            windows: 128,
            key_indices: 1024,
            range_loans: 1024,
        }
    }
}

impl Limits {
    /// Unbounded admission limits for high-throughput transfer engines (e.g. OrbiTE)
    /// that enforce their own slab and lane budgets externally.
    pub const fn unlimited() -> Self {
        Self {
            in_flight_bytes: usize::MAX,
            queue_pairs: usize::MAX,
            regions: usize::MAX,
            registered_bytes: usize::MAX,
            windows: usize::MAX,
            key_indices: 4096,
            range_loans: usize::MAX,
        }
    }
}

/// Snapshot of live and quarantined reservations in a protection domain.
#[derive(Debug, Default, Copy, Clone, PartialEq, Eq)]
pub struct Usage {
    pub send_requests: usize,
    pub receive_requests: usize,
    pub in_flight_bytes: usize,
    pub queue_pairs: usize,
    pub shared_cqs: usize,
    pub shared_rqs: usize,
    pub regions: usize,
    pub registered_bytes: usize,
    pub windows: usize,
    pub key_indices: usize,
    pub range_loans: usize,
}

#[derive(Default)]
struct Counter(AtomicUsize);

impl Counter {
    #[inline]
    fn load(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }

    #[inline]
    fn try_add(&self, delta: usize, limit: usize) -> bool {
        if delta == 0 {
            return true;
        }
        if limit == usize::MAX {
            self.0.fetch_add(delta, Ordering::Relaxed);
            return true;
        }
        let mut cur = self.0.load(Ordering::Relaxed);
        loop {
            if delta > limit.saturating_sub(cur) {
                return false;
            }
            let next = cur + delta;
            match self
                .0
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline]
    fn sub(&self, delta: usize) {
        if delta != 0 {
            self.0.fetch_sub(delta, Ordering::Relaxed);
        }
    }
}

/// Lock-free atomic budget owned by one `ProtectionDomain`.
pub(crate) struct Budget {
    limits: Limits,
    send_requests: Counter,
    receive_requests: Counter,
    in_flight_bytes: Counter,
    queues: Counter,
    queue_pairs: Counter,
    shared_cqs: Counter,
    shared_rqs: Counter,
    regions: Counter,
    registered_bytes: Counter,
    windows: Counter,
    range_loans: Counter,
}

impl Budget {
    pub(crate) fn new(limits: Limits) -> Self {
        Self {
            limits,
            send_requests: Counter::default(),
            receive_requests: Counter::default(),
            in_flight_bytes: Counter::default(),
            queues: Counter::default(),
            queue_pairs: Counter::default(),
            shared_cqs: Counter::default(),
            shared_rqs: Counter::default(),
            regions: Counter::default(),
            registered_bytes: Counter::default(),
            windows: Counter::default(),
            range_loans: Counter::default(),
        }
    }

    #[inline]
    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }

    #[inline]
    pub(crate) fn reserve_payload(&self, bytes: usize, receive: bool) -> Result<(), Error> {
        self.reserve_payload_batch(1, bytes, receive)
    }

    #[inline]
    pub(crate) fn reserve_payload_batch(
        &self,
        count: usize,
        bytes: usize,
        receive: bool,
    ) -> Result<(), Error> {
        if !self
            .in_flight_bytes
            .try_add(bytes, self.limits.in_flight_bytes)
        {
            return Err(Error::Exhausted("in-flight bytes"));
        }
        if receive {
            self.receive_requests.0.fetch_add(count, Ordering::Relaxed);
        } else {
            self.send_requests.0.fetch_add(count, Ordering::Relaxed);
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn release_payload(&self, bytes: usize, receive: bool) {
        self.release_payload_batch(1, bytes, receive);
    }

    #[inline]
    pub(crate) fn release_payload_batch(&self, count: usize, bytes: usize, receive: bool) {
        self.in_flight_bytes.sub(bytes);
        if receive {
            self.receive_requests.sub(count);
        } else {
            self.send_requests.sub(count);
        }
    }

    pub(crate) fn reserve_region(&self, bytes: usize) -> Result<(), Error> {
        if !self.regions.try_add(1, self.limits.regions) {
            return Err(Error::Exhausted("registered regions"));
        }
        if !self
            .registered_bytes
            .try_add(bytes, self.limits.registered_bytes)
        {
            self.regions.sub(1);
            return Err(Error::Exhausted("registered bytes"));
        }
        Ok(())
    }

    pub(crate) fn release_region(&self, bytes: usize) {
        self.registered_bytes.sub(bytes);
        self.regions.sub(1);
    }

    pub(crate) fn reserve_qp(&self) -> Result<(), Error> {
        if !self.queues.try_add(1, self.limits.queue_pairs) {
            return Err(Error::Exhausted("queue pairs"));
        }
        self.queue_pairs.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn release_qp(&self) {
        self.queue_pairs.sub(1);
        self.queues.sub(1);
    }

    pub(crate) fn reserve_shared_cq(&self) -> Result<(), Error> {
        if !self.queues.try_add(1, self.limits.queue_pairs) {
            return Err(Error::Exhausted("shared completion queues"));
        }
        self.shared_cqs.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn release_shared_cq(&self) {
        self.shared_cqs.sub(1);
        self.queues.sub(1);
    }

    pub(crate) fn reserve_shared_rq(&self) -> Result<(), Error> {
        if !self.queues.try_add(1, self.limits.queue_pairs) {
            return Err(Error::Exhausted("shared receive queues"));
        }
        self.shared_rqs.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn release_shared_rq(&self) {
        self.shared_rqs.sub(1);
        self.queues.sub(1);
    }

    pub(crate) fn reserve_window(&self) -> Result<(), Error> {
        if !self.windows.try_add(1, self.limits.windows) {
            return Err(Error::Exhausted("memory windows"));
        }
        Ok(())
    }

    pub(crate) fn release_window(&self) {
        self.windows.sub(1);
    }

    pub(crate) fn snapshot(&self, key_indices: usize) -> Usage {
        Usage {
            send_requests: self.send_requests.load(),
            receive_requests: self.receive_requests.load(),
            in_flight_bytes: self.in_flight_bytes.load(),
            queue_pairs: self.queue_pairs.load(),
            shared_cqs: self.shared_cqs.load(),
            shared_rqs: self.shared_rqs.load(),
            regions: self.regions.load(),
            registered_bytes: self.registered_bytes.load(),
            windows: self.windows.load(),
            key_indices,
            range_loans: self.range_loans.load(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn bounded_and_unlimited_atomic_budgets() {
        let b = Budget::new(Limits {
            in_flight_bytes: 1024,
            regions: 2,
            registered_bytes: 2048,
            ..Limits::default()
        });
        b.reserve_payload(600, false).unwrap();
        assert!(b.reserve_payload(500, true).is_err());
        b.reserve_payload(424, true).unwrap();
        let u = b.snapshot(0);
        assert_eq!(u.send_requests, 1);
        assert_eq!(u.receive_requests, 1);
        assert_eq!(u.in_flight_bytes, 1024);
        b.release_payload(600, false);
        b.release_payload(424, true);
        assert_eq!(b.snapshot(0).in_flight_bytes, 0);

        // Region rollback when byte limit fails.
        b.reserve_region(1500).unwrap();
        assert!(b.reserve_region(1000).is_err());
        assert_eq!(b.snapshot(0).regions, 1);
        assert_eq!(b.snapshot(0).registered_bytes, 1500);
        b.release_region(1500);
        assert_eq!(b.snapshot(0).regions, 0);

        // Concurrent unlimited fast path.
        let unlim = Arc::new(Budget::new(Limits::unlimited()));
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let u = unlim.clone();
                std::thread::spawn(move || {
                    for _ in 0..10_000 {
                        u.reserve_payload(64, false).unwrap();
                        u.release_payload(64, false);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(unlim.snapshot(0).in_flight_bytes, 0);
        assert_eq!(unlim.snapshot(0).send_requests, 0);
    }
}
