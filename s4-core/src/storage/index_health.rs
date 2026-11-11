// Copyright 2026 S4Core Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Whether the metadata index still takes writes: one latch per opened index.
//!
//! fjall marks its database poisoned once a write of its journal failed, and
//! refuses every later write until the database is opened again. The latch
//! records that fact for everyone who shares the index — the engine, the
//! compactor, the HTTP and RPC layers, the monitor — so that each refuses new
//! mutations at once instead of discovering the failure request by request.
//!
//! The latch only ever moves from writable to poisoned. Free space, a
//! successful capacity sample or a disabled reserve do not clear it; only a
//! new latch, created when the index is opened again after a restart, is
//! writable.

use crate::StorageError;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::sync::watch;

/// The write state of one opened metadata index.
pub struct IndexWriteState {
    poisoned: AtomicBool,
    mutations: AtomicU64,
    changes: watch::Sender<bool>,
}

impl IndexWriteState {
    /// A writable index.
    pub fn new() -> Self {
        Self {
            poisoned: AtomicBool::new(false),
            mutations: AtomicU64::new(0),
            changes: watch::channel(false).0,
        }
    }

    /// Whether the index refuses writes until the process restarts.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    /// Refuse a new mutation of a poisoned index before it touches the disk.
    pub fn check(&self) -> Result<(), StorageError> {
        if self.is_poisoned() {
            Err(StorageError::IndexPoisoned)
        } else {
            Ok(())
        }
    }

    /// Mutation generation. Read under the relocation barrier to validate a
    /// liveness scan without holding that barrier during volume I/O.
    pub fn mutation_generation(&self) -> u64 {
        self.mutations.load(Ordering::Acquire)
    }

    pub(crate) fn begin_mutation(&self) -> Result<(), StorageError> {
        self.check()?;
        self.mutations
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| StorageError::InvalidData("index mutation generation exhausted".into()))?;
        Ok(())
    }

    /// Latch the index as poisoned; `true` only for the call that did it.
    pub fn mark_poisoned(&self) -> bool {
        let first = !self.poisoned.swap(true, Ordering::AcqRel);
        if first {
            self.changes.send_replace(true);
        }
        first
    }

    /// Latch on a failure that says the index is poisoned; other failures —
    /// a full disk, a locked database, a decoding error — leave it writable.
    pub fn observe(&self, error: &StorageError) -> bool {
        if error.is_index_poisoned() {
            self.mark_poisoned();
            true
        } else {
            false
        }
    }

    /// Notified once, when the index becomes poisoned.
    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.changes.subscribe()
    }
}

impl Default for IndexWriteState {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for IndexWriteState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexWriteState")
            .field("poisoned", &self.is_poisoned())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_latch_moves_once_and_never_back() {
        let state = IndexWriteState::new();
        let mut changes = state.subscribe();
        assert!(state.check().is_ok());
        assert!(!state.observe(&StorageError::InsufficientSpace {
            requested: 1,
            available: 0,
            reserve: 0,
        }));
        assert!(!state.is_poisoned());
        assert!(state.observe(&StorageError::IndexPoisoned));
        assert!(changes.has_changed().unwrap());
        assert!(*changes.borrow_and_update());
        assert!(
            !state.mark_poisoned(),
            "only the first latch reports a transition"
        );
        assert!(!changes.has_changed().unwrap());
        assert!(matches!(state.check(), Err(StorageError::IndexPoisoned)));
    }
}
