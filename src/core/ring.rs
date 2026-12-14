//! Fixed-capacity, zero-allocation O(1) work-request slot ring.
//!
//! Each 64-bit verbs `wr_id` encodes `(tag, generation, slot_index)`:
//! - bits `[0..16)`:  slot index (`0..65534`; `u16::MAX` is the `NONE` sentinel)
//! - bits `[16..48)`: non-zero monotonic per-slot generation (`1..=u32::MAX`)
//! - bits `[48..64)`: queue tag (`0` for standalone QP; direct member index in `CqGroup`)
//!
//! This gives O(1) completion lookup, O(1) shared-CQ dispatch without hashing,
//! zero heap allocations on submit/complete, and zero global atomic contention.
#![forbid(unsafe_code)]

use crate::Error;

/// Sentinel for an empty intrusive freelist or selective-signaling chain link.
pub const NONE: u16 = u16::MAX;

/// Maximum slots supported by a single ring (`u16::MAX` is reserved for [`NONE`]).
pub const MAX_SLOTS: usize = (u16::MAX - 1) as usize;

/// Helper for encoding and decoding 64-bit verbs `wr_id` values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WrId(pub u64);

impl WrId {
    /// Encode `(tag, generation, slot)` into a non-zero 64-bit `wr_id`.
    #[inline]
    pub const fn encode(tag: u16, generation: u32, slot: u16) -> Self {
        debug_assert!(generation != 0);
        debug_assert!(slot != NONE);
        let raw = ((tag as u64) << 48) | ((generation as u64) << 16) | (slot as u64);
        Self(raw)
    }

    /// Extract the 16-bit queue tag (used for O(1) dispatch in `CqGroup`).
    #[inline]
    pub const fn tag(raw: u64) -> u16 {
        (raw >> 48) as u16
    }

    /// Decode `(tag, generation, slot)` from a raw 64-bit `wr_id`.
    #[inline]
    pub const fn decode(raw: u64) -> (u16, u32, u16) {
        let slot = (raw & 0xffff) as u16;
        let generation = ((raw >> 16) & 0xffff_ffff) as u32;
        let tag = (raw >> 48) as u16;
        (tag, generation, slot)
    }
}

/// Operation kind recorded in a slot for CQE validation on completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SlotOp {
    Read = 0,
    Write = 1,
    WriteWithImm = 2,
    Send = 3,
    SendWithImm = 4,
    SendWithInv = 5,
    Receive = 6,
    FetchAdd = 7,
    CompareSwap = 8,
    BindMw = 9,
    LocalInv = 10,
}

impl SlotOp {
    /// Whether an uncertain post or failed completion may have mutated remote state.
    #[inline]
    pub const fn affects_peer(self) -> bool {
        matches!(
            self,
            Self::Write
                | Self::WriteWithImm
                | Self::Send
                | Self::SendWithImm
                | Self::SendWithInv
                | Self::FetchAdd
                | Self::CompareSwap
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum SlotState {
    Free = 0,
    Reserved = 1,
    Posted = 2,
}

struct Slot<T> {
    /// Next free index when `Free`, or previous slot in the ordered signaling group when active.
    link: u16,
    state: SlotState,
    op: SlotOp,
    signaled: bool,
    generation: u32,
    length: u32,
    token: Option<T>,
}

/// Retired slot metadata and caller token returned on completion or drain.
#[derive(Debug, PartialEq, Eq)]
pub struct Retired<T> {
    pub wr_id: u64,
    pub op: SlotOp,
    pub length: u32,
    pub signaled: bool,
    pub token: T,
}

/// Fixed-capacity O(1) slot ring with intrusive freelist and selective-signaling chains.
pub struct SlotRing<T> {
    slots: Box<[Slot<T>]>,
    tag: u16,
    free_head: u16,
    reserved: usize,
    in_flight: usize,
    fenced: bool,
}

impl<T> SlotRing<T> {
    /// Allocate a fixed-capacity slot ring once at queue creation.
    pub fn new(capacity: usize, tag: u16) -> Result<Self, Error> {
        if capacity == 0 || capacity > MAX_SLOTS {
            return Err(Error::Invalid("slot ring capacity"));
        }
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(capacity)
            .map_err(|_| Error::Exhausted("slot ring allocation"))?;
        for i in 0..capacity {
            let next = if i + 1 < capacity {
                (i + 1) as u16
            } else {
                NONE
            };
            slots.push(Slot {
                link: next,
                state: SlotState::Free,
                op: SlotOp::Send,
                signaled: false,
                generation: 0,
                length: 0,
                token: None,
            });
        }
        Ok(Self {
            slots: slots.into_boxed_slice(),
            tag,
            free_head: 0,
            reserved: 0,
            in_flight: 0,
            fenced: false,
        })
    }

    /// Total slot capacity of this ring.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Queue tag encoded into every `wr_id` issued by this ring.
    #[inline]
    pub fn tag(&self) -> u16 {
        self.tag
    }

    /// Number of currently posted (possibly in-flight) slots.
    #[inline]
    pub fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// Number of currently free slots available for admission.
    #[inline]
    pub fn available(&self) -> usize {
        self.slots.len() - self.in_flight - self.reserved
    }

    /// Whether new submissions are fenced due to an error or uncertain post.
    #[inline]
    pub fn is_fenced(&self) -> bool {
        self.fenced
    }

    /// Permanently fence further admission on this ring until drained.
    #[inline]
    pub fn fence(&mut self) {
        self.fenced = true;
    }

    /// Check whether `count` free slots can be admitted right now.
    #[inline]
    pub fn check_capacity(&self, count: usize) -> Result<(), Error> {
        if self.fenced {
            return Err(Error::Closed);
        }
        if count == 0 {
            return Err(Error::Invalid("empty work request batch"));
        }
        if count > self.available() {
            return Err(Error::Exhausted("QP work requests"));
        }
        Ok(())
    }

    /// Reserve one slot in O(1), returning `(slot_index, wr_id)`.
    ///
    /// Pass `group_prev = NONE` for the first WR of a signaling group, or the
    /// previous slot index in the same ordered SEND/WRITE group for selective signaling.
    #[inline]
    pub fn reserve_one(
        &mut self,
        op: SlotOp,
        length: u32,
        signaled: bool,
        group_prev: u16,
        token: T,
    ) -> Result<(u16, u64), (Error, T)> {
        if self.fenced {
            return Err((Error::Closed, token));
        }
        let idx = self.free_head;
        if idx == NONE {
            return Err((Error::Exhausted("QP work requests"), token));
        }
        let slot = &mut self.slots[idx as usize];
        self.free_head = slot.link;
        let generation = slot.generation.wrapping_add(1).max(1);
        slot.generation = generation;
        slot.state = SlotState::Reserved;
        slot.op = op;
        slot.signaled = signaled;
        slot.length = length;
        slot.link = group_prev;
        slot.token = Some(token);
        self.reserved += 1;
        Ok((idx, WrId::encode(self.tag, generation, idx).0))
    }

    /// Commit a single reserved slot after a native post call.
    ///
    /// - `accepted = Some(true)`: mark `Posted` (returns `None`).
    /// - `accepted = Some(false)`: proven unposted; recycle slot and return `Some(token)`.
    /// - `accepted = None`: uncertain post; retain slot as `Posted` and fence ring (returns `None`).
    #[inline]
    pub fn commit_one(&mut self, idx: u16, accepted: Option<bool>) -> Option<T> {
        let slot = &mut self.slots[idx as usize];
        debug_assert_eq!(slot.state, SlotState::Reserved);
        self.reserved -= 1;
        match accepted {
            Some(true) => {
                slot.state = SlotState::Posted;
                self.in_flight += 1;
                None
            }
            Some(false) => {
                let token = slot.token.take();
                slot.state = SlotState::Free;
                slot.link = self.free_head;
                self.free_head = idx;
                token
            }
            None => {
                slot.state = SlotState::Posted;
                self.in_flight += 1;
                self.fenced = true;
                None
            }
        }
    }

    /// Commit a reserved batch after a chained native post.
    ///
    /// - Proven accepted prefix `0..owed` becomes `Posted`.
    /// - Proven unposted suffix `owed..indices.len()` is recycled immediately and its
    ///   tokens are handed to `on_rejected` in submission order.
    /// - An uncertain receipt (`accepted == None`) retains all reserved slots and fences the ring.
    pub fn commit_batch(
        &mut self,
        indices: &[u16],
        accepted: Option<usize>,
        code: i32,
        mut on_rejected: impl FnMut(T),
    ) -> (usize, bool) {
        let n = indices.len();
        let (owed, uncertain) = match accepted {
            Some(k) if k <= n && (code != 0 || k == n) => (k, false),
            _ => (n, true),
        };
        for &idx in &indices[..owed] {
            let slot = &mut self.slots[idx as usize];
            debug_assert_eq!(slot.state, SlotState::Reserved);
            slot.state = SlotState::Posted;
        }
        self.reserved -= n;
        self.in_flight += owed;
        for &idx in &indices[owed..] {
            let slot = &mut self.slots[idx as usize];
            debug_assert_eq!(slot.state, SlotState::Reserved);
            let token = slot.token.take();
            slot.state = SlotState::Free;
            slot.link = self.free_head;
            self.free_head = idx;
            if let Some(t) = token {
                on_rejected(t);
            }
        }
        if code != 0 || uncertain {
            self.fenced = true;
        }
        (owed, uncertain)
    }

    /// Inspect a posted slot by `wr_id` in O(1) without mutating it.
    #[inline]
    pub fn peek(&self, wr_id: u64) -> Result<(SlotOp, u32, bool), Error> {
        let (tag, generation, idx) = WrId::decode(wr_id);
        if tag != self.tag || generation == 0 || (idx as usize) >= self.slots.len() {
            return Err(Error::Invalid("stale or foreign WR completion"));
        }
        let slot = &self.slots[idx as usize];
        if slot.state != SlotState::Posted || slot.generation != generation {
            return Err(Error::Invalid("stale or duplicate WR completion"));
        }
        Ok((slot.op, slot.length, slot.signaled))
    }

    /// Retire a signaled WR and every unsignaled predecessor in its ordered group.
    ///
    /// Retires in reverse chain order (tail first, then predecessors) in O(group_size)
    /// with zero heap allocations.
    #[inline]
    pub fn complete_success(
        &mut self,
        wr_id: u64,
        mut on_done: impl FnMut(Retired<T>),
    ) -> Result<usize, Error> {
        let (tag, generation, idx) = WrId::decode(wr_id);
        if tag != self.tag || generation == 0 || (idx as usize) >= self.slots.len() {
            return Err(Error::Invalid("stale or foreign WR completion"));
        }
        {
            let tail = &self.slots[idx as usize];
            if tail.state != SlotState::Posted || tail.generation != generation {
                return Err(Error::Invalid("stale or duplicate WR completion"));
            }
            if !tail.signaled {
                return Err(Error::Invalid("completion for unsignaled WR"));
            }
        }
        let mut count = 0usize;
        let mut cur = idx;
        while cur != NONE {
            let slot = &mut self.slots[cur as usize];
            if slot.state != SlotState::Posted {
                break;
            }
            let prev = slot.link;
            let op = slot.op;
            let length = slot.length;
            let signaled = slot.signaled;
            let slot_wr_id = WrId::encode(self.tag, slot.generation, cur).0;
            let token = slot
                .token
                .take()
                .ok_or(Error::Invalid("missing slot token"))?;
            slot.state = SlotState::Free;
            slot.link = self.free_head;
            self.free_head = cur;
            self.in_flight -= 1;
            count += 1;
            on_done(Retired {
                wr_id: slot_wr_id,
                op,
                length,
                signaled,
                token,
            });
            cur = prev;
        }
        Ok(count)
    }

    /// Retire only the identified WR on a failed/flushed CQE and fence the ring.
    ///
    /// Unsignaled predecessors in the same group are NOT assumed completed and remain
    /// retained until flushed or drained after QP destruction.
    #[inline]
    pub fn complete_error(&mut self, wr_id: u64) -> Result<Retired<T>, Error> {
        let (tag, generation, idx) = WrId::decode(wr_id);
        if tag != self.tag || generation == 0 || (idx as usize) >= self.slots.len() {
            return Err(Error::Invalid("stale or foreign WR completion"));
        }
        let slot = &mut self.slots[idx as usize];
        if slot.state != SlotState::Posted || slot.generation != generation {
            return Err(Error::Invalid("stale or duplicate WR completion"));
        }
        self.fenced = true;
        let op = slot.op;
        let length = slot.length;
        let signaled = slot.signaled;
        let token = slot
            .token
            .take()
            .ok_or(Error::Invalid("missing slot token"))?;
        slot.state = SlotState::Free;
        slot.link = self.free_head;
        self.free_head = idx;
        self.in_flight -= 1;
        Ok(Retired {
            wr_id,
            op,
            length,
            signaled,
            token,
        })
    }

    /// Fence and drain all remaining active slots after proven QP destruction.
    pub fn drain(&mut self, mut on_drained: impl FnMut(Retired<T>)) -> usize {
        self.fenced = true;
        let mut count = 0usize;
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            if slot.state != SlotState::Free {
                let was_posted = slot.state == SlotState::Posted;
                let op = slot.op;
                let length = slot.length;
                let signaled = slot.signaled;
                let wr_id = WrId::encode(self.tag, slot.generation, idx as u16).0;
                let token = slot.token.take();
                slot.state = SlotState::Free;
                slot.link = self.free_head;
                self.free_head = idx as u16;
                if was_posted {
                    self.in_flight -= 1;
                } else {
                    self.reserved -= 1;
                }
                if let Some(token) = token {
                    count += 1;
                    on_drained(Retired {
                        wr_id,
                        op,
                        length,
                        signaled,
                        token,
                    });
                }
            }
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wr_id_roundtrip_and_never_zero() {
        let id = WrId::encode(7, 1, 0);
        assert_ne!(id.0, 0);
        assert_eq!(WrId::tag(id.0), 7);
        assert_eq!(WrId::decode(id.0), (7, 1, 0));

        let max = WrId::encode(u16::MAX, u32::MAX, MAX_SLOTS as u16 - 1);
        assert_eq!(
            WrId::decode(max.0),
            (u16::MAX, u32::MAX, MAX_SLOTS as u16 - 1)
        );
    }

    #[test]
    fn single_reserve_commit_complete_and_stale_rejection() {
        let mut ring = SlotRing::new(4, 3).unwrap();
        assert_eq!(ring.available(), 4);

        let (idx, wr_id) = ring
            .reserve_one(SlotOp::Send, 64, true, NONE, 100u32)
            .unwrap();
        assert_eq!(ring.available(), 3);
        assert!(ring.commit_one(idx, Some(true)).is_none());
        assert_eq!(ring.in_flight(), 1);

        let mut retired = Vec::new();
        let n = ring.complete_success(wr_id, |r| retired.push(r)).unwrap();
        assert_eq!(n, 1);
        assert_eq!(retired[0].token, 100);
        assert_eq!(ring.in_flight(), 0);
        assert_eq!(ring.available(), 4);

        // Duplicate CQE must be rejected.
        assert!(ring.complete_success(wr_id, |_| {}).is_err());

        // Reusing the same slot must bump generation and still reject the old wr_id.
        let (idx2, wr_id2) = ring
            .reserve_one(SlotOp::Send, 64, true, NONE, 200u32)
            .unwrap();
        assert_eq!(idx2, idx);
        assert_ne!(wr_id2, wr_id);
        ring.commit_one(idx2, Some(true));
        assert!(ring.complete_success(wr_id, |_| {}).is_err());
        assert_eq!(ring.complete_success(wr_id2, |_| {}).unwrap(), 1);
    }

    #[test]
    fn selective_signaling_group_retires_together_but_error_isolates_tail() {
        let mut ring = SlotRing::new(8, 0).unwrap();
        let (s0, id0) = ring
            .reserve_one(SlotOp::Write, 4096, false, NONE, 1)
            .unwrap();
        let (s1, id1) = ring.reserve_one(SlotOp::Write, 4096, false, s0, 2).unwrap();
        let (s2, id2) = ring.reserve_one(SlotOp::Write, 4096, true, s1, 3).unwrap();
        let indices = [s0, s1, s2];
        let (owed, uncertain) =
            ring.commit_batch(&indices, Some(3), 0, |_| panic!("none rejected"));
        assert_eq!((owed, uncertain), (3, false));

        // Unsignaled WR cannot complete with success.
        assert!(ring.complete_success(id0, |_| {}).is_err());
        assert!(ring.complete_success(id1, |_| {}).is_err());

        // Signaled tail retires all 3 WRs in O(group_size).
        let mut tokens = Vec::new();
        assert_eq!(
            ring.complete_success(id2, |r| tokens.push(r.token))
                .unwrap(),
            3
        );
        assert_eq!(tokens, vec![3, 2, 1]);
        assert_eq!(ring.in_flight(), 0);

        // Now test error CQE on a signaled tail: predecessors stay retained until drain!
        let (a0, _) = ring
            .reserve_one(SlotOp::Write, 64, false, NONE, 10)
            .unwrap();
        let (a1, tail_id) = ring.reserve_one(SlotOp::Write, 64, true, a0, 11).unwrap();
        ring.commit_batch(&[a0, a1], Some(2), 0, |_| {});
        let err_r = ring.complete_error(tail_id).unwrap();
        assert_eq!(err_r.token, 11);
        assert!(ring.is_fenced());
        assert_eq!(ring.in_flight(), 1);

        let mut drained = Vec::new();
        assert_eq!(ring.drain(|r| drained.push(r.token)), 1);
        assert_eq!(drained, vec![10]);
        assert_eq!(ring.in_flight(), 0);
    }

    #[test]
    fn partial_and_uncertain_batch_commits_preserve_exact_ownership() {
        let mut ring = SlotRing::new(4, 1).unwrap();
        let (s0, id0) = ring
            .reserve_one(SlotOp::Write, 16, true, NONE, "a")
            .unwrap();
        let (s1, _) = ring
            .reserve_one(SlotOp::Write, 16, true, NONE, "b")
            .unwrap();
        let (s2, _) = ring
            .reserve_one(SlotOp::Write, 16, true, NONE, "c")
            .unwrap();

        // Known partial post: 1 accepted, 2 rejected immediately.
        let mut rejected = Vec::new();
        let (owed, uncertain) = ring.commit_batch(&[s0, s1, s2], Some(1), 12, |t| rejected.push(t));
        assert_eq!((owed, uncertain), (1, false));
        assert_eq!(rejected, vec!["b", "c"]);
        assert!(ring.is_fenced());
        assert_eq!(ring.in_flight(), 1);
        assert_eq!(ring.complete_success(id0, |_| {}).unwrap(), 1);

        // Uncertain post retains all slots until drain.
        let mut ring2 = SlotRing::new(4, 2).unwrap();
        let (u0, _) = ring2.reserve_one(SlotOp::Write, 16, true, NONE, 1).unwrap();
        let (u1, _) = ring2.reserve_one(SlotOp::Write, 16, true, NONE, 2).unwrap();
        let mut rej2 = Vec::new();
        let (owed2, unc2) = ring2.commit_batch(&[u0, u1], None, 5, |t| rej2.push(t));
        assert_eq!((owed2, unc2), (2, true));
        assert!(rej2.is_empty());
        assert!(ring2.is_fenced());
        assert_eq!(ring2.in_flight(), 2);
        let mut drained = Vec::new();
        assert_eq!(ring2.drain(|r| drained.push(r.token)), 2);
        drained.sort();
        assert_eq!(drained, vec![1, 2]);
    }
}
