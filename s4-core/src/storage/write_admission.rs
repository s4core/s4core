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

//! Mutation admission and ownership of physical allocations across asynchronous I/O.

use super::disk_guard::{AdmissionError, DiskGuard, WriteKind, WritePermit};
use super::index_health::IndexWriteState;
use super::{BatchAction, BatchOp};
use crate::{types::BlobHeader, StorageError};
use std::sync::Arc;

impl From<AdmissionError> for StorageError {
    fn from(error: AdmissionError) -> Self {
        match error {
            AdmissionError::InsufficientSpace {
                requested,
                available,
                reserve,
                ..
            } => Self::InsufficientSpace {
                requested,
                available,
                reserve,
            },
            other => Self::InvalidOperation {
                operation: "disk admission".into(),
                reason: other.to_string(),
            },
        }
    }
}

/// Trusted classification of physical payloads. Edition-specific namespaces
/// implement this port; request metadata never chooses an admission class.
pub trait DataWriteClassifier: Send + Sync {
    /// Class of the bytes stored at this physical namespace key.
    fn classify(&self, bucket: &str, key: &str) -> WriteKind;
}

/// Default namespace policy for engines without edition-specific data keys.
#[derive(Default)]
pub struct NamespaceWriteClassifier;
impl DataWriteClassifier for NamespaceWriteClassifier {
    fn classify(&self, bucket: &str, _key: &str) -> WriteKind {
        if bucket == crate::types::SYSTEM_BUCKET {
            WriteKind::Internal
        } else {
            WriteKind::ClientData
        }
    }
}

/// Checked addition for physical growth. Overflow is an invalid request, never NoRoom.
pub(crate) fn add_bytes(a: u64, b: u64) -> Result<u64, StorageError> {
    a.checked_add(b)
        .ok_or_else(|| StorageError::InvalidData("physical allocation overflows u64".into()))
}

/// Header, physical key and payload (not logical object size).
pub(crate) fn blob_bytes(key: &str, payload: u64) -> Result<u64, StorageError> {
    let key_len = u32::try_from(key.len())
        .map_err(|_| StorageError::InvalidData("blob key too long".into()))?;
    let header = BlobHeader::new(key_len, payload, 0);
    let size = bincode::serialized_size(&header)
        .map_err(|e| StorageError::Serialization(e.to_string()))?;
    add_bytes(add_bytes(size, key.len() as u64)?, payload)
}

/// Upper bound of the immediate WAL append, pinned to fjall 3.1.0:
/// Start = tag + u32 count + u64 seqno; End = tag + u64 checksum + FJL3.
/// Each item = tag + type + compression + u64 keyspace + u16 key length
/// followed by two u32 value lengths, key and value. The LZ4 bound is lz4_flex's
/// 20 + floor(110 * length / 100), also safe when compression is disabled.
/// RMW actions use serialized fixed-size DedupEntry/BlobRefEntry values;
/// counting each action independently conservatively covers coalesced RMWs.
/// This does not budget future LSM compaction: the disk reserve remains necessary.
pub fn batch_wal_upper_bound(operations: &[BatchOp]) -> Result<u64, StorageError> {
    if operations.is_empty() {
        return Ok(0);
    }
    let mut total = 26u64;
    for op in operations {
        let (key, value_len) = match &op.action {
            BatchAction::Put(key, value) => (key.as_slice(), value.len() as u64),
            BatchAction::Delete(key) => (key.as_slice(), 0),
            BatchAction::IncrementDedupRef { key, .. }
            | BatchAction::DecrementDedupRef { key }
            | BatchAction::UpdateDedupLocation { key, .. } => (key.as_slice(), 16),
            BatchAction::AdjustBlobRef { blob_id, .. }
            | BatchAction::RelocateBlobRef { blob_id, .. } => (blob_id.as_slice(), 20),
        };
        let compressed = u64::try_from(u128::from(value_len) * 110 / 100 + 20)
            .map_err(|_| StorageError::InvalidData("WAL value size overflows u64".into()))?;
        total = add_bytes(
            total,
            add_bytes(21, add_bytes(key.len() as u64, compressed)?)?,
        )?;
    }
    Ok(total)
}

/// Application-selected physical policy, shared by single and cluster engines.
#[derive(Clone, Default)]
pub(crate) struct WriteAdmission {
    guard: Option<Arc<DiskGuard>>,
    index: Option<Arc<IndexWriteState>>,
}
impl WriteAdmission {
    pub(crate) fn enabled(guard: Arc<DiskGuard>) -> Self {
        Self {
            guard: Some(guard),
            index: None,
        }
    }
    /// Refuse every new mutation — of any kind — once the index is poisoned.
    pub(crate) fn with_index_state(mut self, index: Arc<IndexWriteState>) -> Self {
        self.index = Some(index);
        self
    }
    pub(crate) fn is_enabled(&self) -> bool {
        self.guard.is_some()
    }
    pub(crate) fn begin(
        &self,
        kind: WriteKind,
        volume: u64,
        metadata: u64,
    ) -> Result<MutationPermit, StorageError> {
        if let Some(index) = &self.index {
            index.check()?;
        }
        let Some(guard) = &self.guard else {
            return Ok(MutationPermit::default());
        };
        let mut permit = guard.admit(kind, add_bytes(volume, metadata)?)?;
        let volume = if volume > 0 {
            Some(IoPermit::new(permit.split(volume)?).watching(self.index.clone()))
        } else {
            None
        };
        Ok(MutationPermit {
            volume,
            metadata: Some(IoPermit::new(permit).watching(self.index.clone())),
        })
    }
}

/// Compaction's admitted growth for one volume: its copies (volume part) and
/// its relocation batch (metadata part), admitted together before the first
/// copy ([`DiskGuard::admit_compaction`]). The allocation stays inside the
/// storage crate: the compactor hands this budget to the writer and to the
/// relocation commit, which take what they write from it.
pub struct CompactionBudget {
    volume: Option<IoPermit>,
    metadata: Option<IoPermit>,
    index: Arc<IndexWriteState>,
}

impl CompactionBudget {
    /// Conservative allocation for a volume file's directory and block overhead.
    pub const FILE_CREATION_BYTES: u64 = 64 * 1024;
    /// Admit `volume` bytes of copies and `metadata` bytes of journal growth
    /// as one allocation that leaves half the reserve free. Without a guard
    /// (an engine without admission) nothing is charged; a poisoned index is
    /// refused either way.
    pub fn admit(
        guard: Option<&Arc<DiskGuard>>,
        index: Arc<IndexWriteState>,
        volume: u64,
        metadata: u64,
    ) -> Result<Self, StorageError> {
        index.check()?;
        let Some(guard) = guard else {
            return Ok(Self {
                volume: None,
                metadata: None,
                index,
            });
        };
        let mut permit = guard.admit_compaction(add_bytes(volume, metadata)?)?;
        let volume_part = IoPermit::new(permit.split(volume)?).watching(Some(index.clone()));
        Ok(Self {
            volume: Some(volume_part),
            metadata: Some(IoPermit::new(permit).watching(Some(index.clone()))),
            index,
        })
    }

    /// Bytes left for copies.
    pub fn volume_bytes(&self) -> u64 {
        self.volume.as_ref().map_or(0, IoPermit::bytes)
    }

    /// Bytes left for the relocation batch.
    pub fn metadata_bytes(&self) -> u64 {
        self.metadata.as_ref().map_or(0, IoPermit::bytes)
    }

    /// The share of one blob append. An append the budget does not cover is
    /// refused before it is written: the estimate was wrong, never the disk.
    pub(crate) fn take_volume(&mut self, bytes: u64) -> Result<Option<IoPermit>, StorageError> {
        self.index.check()?;
        match &mut self.volume {
            None => Ok(None),
            Some(volume) if bytes > volume.bytes() => Err(StorageError::InsufficientSpace {
                requested: bytes,
                available: volume.bytes(),
                reserve: 0,
            }),
            Some(volume) => {
                // The remaining margin also pays for file creation/rotation.
                // After the first append it is only reconciled by a fresh
                // measurement, never returned merely because copying failed.
                volume.start();
                volume.split(bytes).map(Some)
            }
        }
    }

    /// The whole metadata part, for the relocation commit.
    pub(crate) fn take_metadata(&mut self) -> Option<IoPermit> {
        self.metadata.take()
    }
}

/// Ownership split before the first physical write. An allocation which has not
/// started is known to be unused and can be returned even if its future is cancelled.
#[derive(Default)]
pub(crate) struct MutationPermit {
    pub(crate) volume: Option<IoPermit>,
    pub(crate) metadata: Option<IoPermit>,
}

/// A permit follows the owner of the I/O, including an already running blocking
/// commit or a volume tail whose HTTP future disappeared. Never infer rollback
/// from cancellation or from deletion of logical references.
pub(crate) struct IoPermit {
    permit: Option<WritePermit>,
    started: bool,
    index: Option<Arc<IndexWriteState>>,
}
impl IoPermit {
    fn new(permit: WritePermit) -> Self {
        Self {
            permit: Some(permit),
            started: false,
            index: None,
        }
    }
    fn watching(mut self, index: Option<Arc<IndexWriteState>>) -> Self {
        self.index = index;
        self
    }
    /// Refuse the next portion of a write once the index is poisoned: what it
    /// appends could never be published.
    pub(crate) fn ensure_writable(&self) -> Result<(), StorageError> {
        match &self.index {
            Some(index) => index.check(),
            None => Ok(()),
        }
    }
    pub(crate) fn start(&mut self) {
        self.started = true;
    }
    pub(crate) fn grow(&mut self, bytes: u64) -> Result<(), StorageError> {
        if let Some(permit) = &mut self.permit {
            permit.grow(bytes)?;
        }
        Ok(())
    }
    pub(crate) fn bytes(&self) -> u64 {
        self.permit.as_ref().map_or(0, WritePermit::bytes)
    }
    pub(crate) fn split(&mut self, bytes: u64) -> Result<Self, StorageError> {
        let permit = self
            .permit
            .as_mut()
            .ok_or_else(|| StorageError::InvalidData("missing allocation".into()))?;
        Ok(Self::new(permit.split(bytes)?).watching(self.index.clone()))
    }
    pub(crate) fn record_written(&self, bytes: u64) {
        if let Some(permit) = &self.permit {
            permit.record_written(bytes);
        }
    }
    pub(crate) fn complete(mut self) {
        if let Some(permit) = self.permit.take() {
            permit.complete();
        }
    }
    pub(crate) fn rolled_back(mut self) {
        if let Some(permit) = self.permit.take() {
            permit.rolled_back();
        }
    }
}
impl Drop for IoPermit {
    fn drop(&mut self) {
        if !self.started {
            if let Some(permit) = self.permit.take() {
                permit.rolled_back();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{DedupEntry, KeyspaceId};
    use crate::types::composite::{BlobLocation, BlobRefEntry};
    #[test]
    fn wal_bound_tracks_real_keys_values_rmw_and_compression_expansion() {
        assert_eq!(batch_wal_upper_bound(&[]).unwrap(), 0);
        let op = |key, action| BatchOp {
            keyspace: key,
            action,
        };
        let short = vec![op(KeyspaceId::Objects, BatchAction::Delete(vec![1; 3]))];
        let long = vec![op(
            KeyspaceId::Objects,
            BatchAction::Put(vec![1; 100], vec![2; 10000]),
        )];
        assert_eq!(batch_wal_upper_bound(&short).unwrap(), 26 + 21 + 3 + 20);
        assert!(batch_wal_upper_bound(&long).unwrap() > 10100);
        assert_eq!(
            bincode::serialized_size(&DedupEntry {
                volume_id: 0,
                offset: 0,
                ref_count: 0
            })
            .unwrap(),
            16
        );
        assert_eq!(
            bincode::serialized_size(&BlobRefEntry {
                location: BlobLocation {
                    volume_id: 0,
                    offset: 0
                },
                ref_count_committed: 0,
                ref_count_staged: 0
            })
            .unwrap(),
            20
        );
        let refs: Vec<_> = (0..1000)
            .map(|_| {
                op(
                    KeyspaceId::BlobRefs,
                    BatchAction::AdjustBlobRef {
                        blob_id: vec![0; 32],
                        committed: -1,
                        staged: 0,
                        location: None,
                    },
                )
            })
            .collect();
        assert!(batch_wal_upper_bound(&refs).unwrap() > 1000 * 64);
    }
}
