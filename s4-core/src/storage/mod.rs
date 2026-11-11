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

//! Storage engine implementation.

pub mod bitcask;
pub mod capacity;
pub mod dedup;
pub mod disk_guard;
pub mod engine;
pub mod index;
pub mod index_health;
pub mod journal;
pub mod migration;
pub mod placement;
pub mod recovery;
pub mod relocation;
pub mod version_digest;
pub mod version_index;
pub mod versioning;
pub mod volume;
pub mod write_admission;

pub use bitcask::BitcaskStorageEngine;
pub use dedup::{DedupEntry, Deduplicator};
pub use engine::{
    is_force_physical_write, DeleteMarkerEntry, DeleteResult, KeyVersion, KeyspaceSnapshot,
    ListVersionsResult, ObjectStream, ObjectVersion, PutOutcome, ReadOptions, Snapshot,
    StateMachine, StorageEngine, StreamingPutResult, TombstoneRef, VolumeFileInfo,
    FORCE_PHYSICAL_WRITE_METADATA_KEY, REPAIRED_ETAG_METADATA_KEY,
};
pub use index::RelocationBarrier;
pub use index::{
    BatchAction, BatchOp, IndexDb, IndexOptions, KeyspaceId, LiveDataRefs, VersionDigestCheck,
    VersionDigestsOpening,
};
pub use index_health::IndexWriteState;
pub use journal::{JournalEntry, JournalEventType, MetadataJournal};
pub use placement::{ring_position, ring_position_of, PlacementGroupId};
pub use recovery::{recover_index, recover_index_from_volumes};
pub use relocation::{Relocated, RelocationTable};
pub use version_digest::{
    EtagRank, TombstoneHorizon, VersionDigest, VersionDigestEntry, VersionKind, VersionRank,
    VERSION_DIGESTS_FORMAT,
};
pub use version_index::VersionList;
pub use versioning::{generate_version_id, is_null_version, NULL_VERSION_ID};
pub use volume::{sync_directory, VolumeReader, VolumeWriter};
pub use write_admission::CompactionBudget;

#[cfg(test)]
mod crash_tests;
