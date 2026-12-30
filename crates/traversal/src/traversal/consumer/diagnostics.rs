//! Pending cancellation copies in observation order. The common FIFO path needs no index.
//! Concurrent histories can publish a whole child at a time in a different order.
use std::collections::{HashMap, VecDeque};
use std::hash::BuildHasher;

use super::TraversalItem;

#[derive(Default)]
pub(super) struct Diagnostics {
    slots: VecDeque<Option<TraversalItem>>,
    // Hashes avoid copying paths and version IDs. Always compare the actual
    // item in the bucket, consuming equal registrations in FIFO order.
    positions: HashMap<u64, VecDeque<usize>>,
    holes: usize,
    #[cfg(test)]
    pub(super) visits: usize,
}

impl Diagnostics {
    fn key(&self, item: &TraversalItem) -> u64 {
        let state = self.positions.hasher();
        match item {
            TraversalItem::ObservationFailure(f) => state.hash_one((
                &f.path,
                &f.version,
                f.family,
                f.class as u8,
                f.transience as u8,
            )),
            TraversalItem::Failure(f) => {
                state.hash_one((&f.path, f.delivered, f.failure.diagnostic()))
            }
            _ => unreachable!("only diagnostics enter the ledger"),
        }
    }

    pub(super) fn push_back(&mut self, item: TraversalItem) {
        if !self.positions.is_empty() {
            let key = self.key(&item);
            self.positions
                .entry(key)
                .or_default()
                .push_back(self.slots.len());
        }
        self.slots.push_back(Some(item));
    }

    pub(super) fn contains(&self, item: &TraversalItem) -> bool {
        if self.positions.is_empty() {
            return self.slots.iter().flatten().any(|pending| pending == item);
        }
        self.positions
            .get(&self.key(item))
            .is_some_and(|bucket| bucket.iter().any(|&i| self.slots[i].as_ref() == Some(item)))
    }

    fn index(&mut self) {
        for (i, slot) in self.slots.iter().enumerate() {
            if let Some(item) = slot {
                let key = self.key(item);
                self.positions.entry(key).or_default().push_back(i);
            }
        }
        #[cfg(test)]
        {
            self.visits += self.slots.len();
        }
    }

    pub(super) fn delivered(&mut self, item: &TraversalItem) {
        if self.positions.is_empty() {
            #[cfg(test)]
            {
                self.visits += 1;
            }
            if self.slots.front().and_then(Option::as_ref) == Some(item) {
                self.slots.pop_front();
                return;
            }
            self.index();
        }
        let key = self.key(item);
        let Some(bucket) = self.positions.get_mut(&key) else {
            return;
        };
        let Some(at) = bucket
            .iter()
            .position(|&i| self.slots[i].as_ref() == Some(item))
        else {
            return;
        };
        #[cfg(test)]
        {
            self.visits += at + 1;
        }
        let i = bucket[at];
        bucket.remove(at);
        if bucket.is_empty() {
            self.positions.remove(&key);
        }
        self.slots[i] = None;
        self.holes += 1;
        // At least half the slots have been retired since the last rebuild.
        // Compact once and return to the FIFO fast path until the next mismatch.
        if self.holes >= self.slots.len() - self.holes {
            #[cfg(test)]
            {
                self.visits += self.slots.len();
            }
            self.slots.retain(Option::is_some);
            self.holes = 0;
            self.positions = HashMap::new();
        }
    }

    /// Only called after sealing the ledger. No further normal delivery is possible.
    pub(super) fn pop_front(&mut self) -> Option<TraversalItem> {
        if !self.positions.is_empty() {
            self.positions = HashMap::new();
        }
        while let Some(slot) = self.slots.pop_front() {
            if slot.is_some() {
                return slot;
            }
        }
        None
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.slots.is_empty() && self.positions.is_empty()
    }
}
