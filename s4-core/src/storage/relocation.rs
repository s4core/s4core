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

//! Where compaction moved the blobs of the volumes it retired.
//!
//! A mutation reads a location — a dedup hit, the source of a copy — before it
//! commits a record naming it, and a read opens the volume after it read the
//! record. Compaction publishes new locations under the index's relocation
//! barrier and then removes the source volume. A reference read before the
//! publication is stale afterwards: a commit translates it to the blob's new
//! place, a read opens the new place directly. A stale location whose blob was
//! not moved (it was dead when the volume was analysed), or whose translation
//! expired, is refused: an error the caller retries, never a record that names
//! a deleted file.
//!
//! The table lives as long as the process: after a restart no request holds a
//! location read before it.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

/// How long the translation of a retired volume is kept. A request reads a
/// location and commits or opens it within its lifetime. Multipart streams
/// retain their required chains through a read lease, even beyond this grace.
/// After expiry an unleased stale reference is refused instead of published.
pub const RELOCATION_GRACE: Duration = Duration::from_secs(600);

/// What became of a location.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Relocated {
    /// The volume is in use: the location is current.
    Current,
    /// Compaction moved the blob here.
    Moved {
        /// Volume holding the copy.
        volume_id: u32,
        /// Offset of the copy.
        offset: u64,
    },
    /// The volume was retired and the blob's new place is not known: the
    /// reference is stale and must not be published or read.
    Gone,
}

struct Retired {
    moved: Option<Arc<HashMap<u64, (u32, u64)>>>,
    retired_at: Instant,
}

/// The volumes compaction retired in this process, and where their blobs went.
#[derive(Default)]
pub struct RelocationTable {
    retired: RwLock<HashMap<u32, Retired>>,
    readers: Mutex<ReaderPins>,
}

#[derive(Default)]
struct ReaderPins {
    resolving: usize,
    volumes: HashMap<u32, usize>,
}

/// Keeps the translations needed by a lazy multipart reader until it closes.
/// Acquired before resolving metadata, then narrowed to its source volumes;
/// it retains neither index handles nor one descriptor per multipart segment.
pub struct RelocationReadLease {
    table: Arc<RelocationTable>,
    volumes: Option<HashSet<u32>>,
}

impl RelocationReadLease {
    /// Retain only these source volumes after resolving the segment locations.
    pub fn limit_to(&mut self, volumes: impl IntoIterator<Item = u32>) {
        if self.volumes.is_some() {
            return;
        }
        let volumes: HashSet<_> = volumes.into_iter().collect();
        let mut pins = self.table.readers.lock().unwrap_or_else(|e| e.into_inner());
        for &volume in &volumes {
            *pins.volumes.entry(volume).or_default() += 1;
        }
        pins.resolving -= 1;
        self.volumes = Some(volumes);
    }
}

impl Drop for RelocationReadLease {
    fn drop(&mut self) {
        let mut pins = self.table.readers.lock().unwrap_or_else(|e| e.into_inner());
        match &self.volumes {
            None => pins.resolving -= 1,
            Some(volumes) => {
                for volume in volumes {
                    if let Some(count) = pins.volumes.get_mut(volume) {
                        *count -= 1;
                        if *count == 0 {
                            pins.volumes.remove(volume);
                        }
                    }
                }
            }
        }
    }
}

impl RelocationTable {
    /// An empty table.
    pub fn new() -> Self {
        Self::default()
    }

    /// Protect a reader before it resolves locations. Narrow the returned
    /// lease once those locations are known and keep it with the stream.
    pub fn read_lease(self: &Arc<Self>) -> RelocationReadLease {
        self.readers.lock().unwrap_or_else(|e| e.into_inner()).resolving += 1;
        RelocationReadLease {
            table: self.clone(),
            volumes: None,
        }
    }

    /// A lazy reader may still need bytes from this immutable source. Defer
    /// unlink until it closes, including while locations are being resolved.
    pub fn has_readers_for(&self, volume_id: u32) -> bool {
        let pins = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        pins.resolving > 0 || pins.volumes.contains_key(&volume_id)
    }

    /// Whether no volume was retired: commits and reads need no translation.
    pub fn is_empty(&self) -> bool {
        self.retired.read().unwrap_or_else(|e| e.into_inner()).is_empty()
    }

    /// Whether `volume_id` was retired in this process.
    pub fn is_retired(&self, volume_id: u32) -> bool {
        self.retired.read().unwrap_or_else(|e| e.into_inner()).contains_key(&volume_id)
    }

    /// The current place of the blob a reference names.
    pub fn lookup(&self, volume_id: u32, offset: u64) -> Relocated {
        let retired = self.retired.read().unwrap_or_else(|e| e.into_inner());
        if retired.is_empty() {
            return Relocated::Current;
        }
        let (mut volume, mut at) = (volume_id, offset);
        let mut moved = false;
        // At most one hop per retired volume; a cycle is refused. There is
        // no arbitrary hop limit that makes a live blob disappear during
        // repeated compaction while a reader still holds an old location.
        for _ in 0..=retired.len() {
            let Some(entry) = retired.get(&volume) else {
                return if moved {
                    Relocated::Moved {
                        volume_id: volume,
                        offset: at,
                    }
                } else {
                    Relocated::Current
                };
            };
            match entry.moved.as_ref().and_then(|map| map.get(&at)) {
                Some(&(next_volume, next_offset)) => {
                    (volume, at) = (next_volume, next_offset);
                    moved = true;
                }
                None => return Relocated::Gone,
            }
        }
        Relocated::Gone
    }

    /// Record that `volume_id` is retired and where each of its live blobs
    /// went, keyed by old offset. Call under the index's relocation barrier,
    /// together with the commit that published the new locations.
    pub(crate) fn retire(&self, volume_id: u32, moved: HashMap<u64, (u32, u64)>, now: Instant) {
        let mut retired = self.retired.write().unwrap_or_else(|e| e.into_inner());
        let pins = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        let mut protected: HashSet<u32> = pins.volumes.keys().copied().collect();
        let mut pending: Vec<_> = protected.iter().copied().collect();
        while let Some(volume) = pending.pop() {
            if let Some(map) = retired.get(&volume).and_then(|entry| entry.moved.as_ref()) {
                for &(next, _) in map.values() {
                    if protected.insert(next) {
                        pending.push(next);
                    }
                }
            }
        }
        for (id, entry) in retired.iter_mut() {
            if pins.resolving == 0
                && !protected.contains(id)
                && now.saturating_duration_since(entry.retired_at) > RELOCATION_GRACE
            {
                entry.moved = None;
            }
        }
        retired.insert(
            volume_id,
            Retired {
                moved: Some(Arc::new(moved)),
                retired_at: now,
            },
        );
    }
}

impl RelocationTable {
    /// Forget that `volume_id` was retired; under the relocation barrier.
    pub(crate) fn restore(&self, volume_id: u32) {
        self.retired.write().unwrap_or_else(|e| e.into_inner()).remove(&volume_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_moved_blob_is_followed_and_an_unmoved_one_is_refused() {
        let table = RelocationTable::new();
        assert_eq!(table.lookup(3, 10), Relocated::Current);
        let now = Instant::now();
        table.retire(3, HashMap::from([(10, (7, 0))]), now);
        assert_eq!(
            table.lookup(3, 10),
            Relocated::Moved {
                volume_id: 7,
                offset: 0
            }
        );
        assert_eq!(table.lookup(3, 11), Relocated::Gone, "dead when analysed");
        assert_eq!(table.lookup(4, 10), Relocated::Current);
        // The copy is compacted again: the chain is followed to its end.
        table.retire(7, HashMap::from([(0, (9, 5))]), now);
        assert_eq!(
            table.lookup(3, 10),
            Relocated::Moved {
                volume_id: 9,
                offset: 5
            }
        );
    }

    #[test]
    fn repeated_compaction_preserves_a_live_chain_for_an_old_reader() {
        let table = RelocationTable::new();
        let now = Instant::now();
        for volume in 1..100 {
            table.retire(volume, HashMap::from([(0, (volume + 1, 0))]), now);
        }
        assert_eq!(
            table.lookup(1, 0),
            Relocated::Moved {
                volume_id: 100,
                offset: 0
            }
        );
    }

    #[test]
    fn a_lazy_reader_keeps_its_translation_chain_beyond_the_cleanup_grace() {
        let table = Arc::new(RelocationTable::new());
        let mut lease = table.read_lease();
        lease.limit_to([1]);
        let now = Instant::now();
        table.retire(1, HashMap::from([(0, (2, 0))]), now);
        table.retire(2, HashMap::from([(0, (3, 0))]), now);
        let later = now + RELOCATION_GRACE + Duration::from_secs(1);
        table.retire(5, HashMap::new(), later);
        assert_eq!(
            table.lookup(1, 0),
            Relocated::Moved {
                volume_id: 3,
                offset: 0
            }
        );
        assert!(table.has_readers_for(1));
        drop(lease);
        assert!(!table.has_readers_for(1));
        table.retire(6, HashMap::new(), later);
        assert_eq!(table.lookup(1, 0), Relocated::Gone);
    }

    #[test]
    fn an_expired_translation_refuses_rather_than_names_a_deleted_file() {
        let table = RelocationTable::new();
        let then = Instant::now();
        table.retire(1, HashMap::from([(0, (2, 0))]), then);
        table.retire(
            5,
            HashMap::new(),
            then + RELOCATION_GRACE + Duration::from_secs(1),
        );
        assert_eq!(table.lookup(1, 0), Relocated::Gone);
        assert!(table.is_retired(1));
    }
}
