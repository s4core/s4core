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

//! Error types for the storage engine.

use thiserror::Error;

/// Errors that can occur in the storage engine.
#[derive(Error, Debug)]
pub enum StorageError {
    /// Volume file not found.
    #[error("Volume not found: {volume_id}")]
    VolumeNotFound {
        /// Volume ID that was not found.
        volume_id: u32,
    },

    /// Object not found in storage.
    #[error("Object not found: {key}")]
    ObjectNotFound {
        /// Object key that was not found.
        key: String,
    },

    /// IO error occurred.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// Database operation error.
    #[error("Database error: {0}")]
    Database(String),

    /// A physical-byte allocation was refused before writing, preserving the reserve.
    #[error("insufficient storage: requested {requested} bytes, available {available}, reserve {reserve}")]
    InsufficientSpace {
        /// Additional physical growth requested.
        requested: u64,
        /// Available after outstanding allocations.
        available: u64,
        /// Reserve this allocation must preserve.
        reserve: u64,
    },

    /// The metadata index refuses every write until the process restarts.
    ///
    /// fjall marks its database poisoned once a write of its journal to disk
    /// failed — the disk ran out of space or failed — since what it holds in
    /// memory may then be ahead of what is on disk. Reads still work. Only a
    /// restart, which recovers the journal from disk, clears it; freeing space
    /// alone does not.
    #[error(
        "metadata index refuses writes after a failed journal write (disk full or I/O failure); \
         free space and restart the node"
    )]
    IndexPoisoned,

    /// A location whose volume compaction removed and whose new place is no
    /// longer known. A stale reference is refused rather than published: the
    /// caller reads the current location again and retries.
    #[error("volume {volume_id} was compacted away; location {offset} is stale, retry")]
    VolumeRetired {
        /// Volume that compaction removed.
        volume_id: u32,
        /// Offset the stale reference named.
        offset: u64,
    },

    /// A failed write whose physical tail or multipart state could not be rolled back.
    #[error("write failed: {cause}; rollback failed: {rollback}")]
    WriteRollbackFailed {
        /// Original typed error; it must not be lost to formatting.
        #[source]
        cause: Box<StorageError>,
        /// Cleanup error; the allocation remains charged until cleanup succeeds.
        rollback: Box<StorageError>,
    },

    /// The upload session is absent; other index failures are not NoSuchUpload.
    #[error("multipart upload session not found: {upload_id}")]
    MultipartUploadNotFound {
        /// Upload whose durable session is absent.
        upload_id: String,
    },

    /// Serialization/deserialization error.
    #[error("Serialization error: {0}")]
    Serialization(String),

    /// Invalid data format or content.
    #[error("Invalid data: {0}")]
    InvalidData(String),

    /// Volume file is full and cannot accept more data.
    #[error("Volume is full: {volume_id}")]
    VolumeFull {
        /// Volume ID that is full.
        volume_id: u32,
    },

    /// Checksum verification failed.
    #[error("Checksum mismatch for object: {key}")]
    ChecksumMismatch {
        /// Object key with checksum mismatch.
        key: String,
    },

    /// Blob reference not found in BlobRefs keyspace.
    #[error("Blob ref not found: {blob_id}")]
    BlobRefNotFound {
        /// The blob ID that was not found.
        blob_id: String,
    },

    /// Specific object version not found.
    #[error("Version not found: {key} (version: {version_id})")]
    VersionNotFound {
        /// Object key.
        key: String,
        /// Version ID that was not found.
        version_id: String,
    },

    /// Object is a delete marker (for versioned GET operations).
    #[error("Object is a delete marker: {key}")]
    DeleteMarker {
        /// Object key.
        key: String,
        /// Version ID of the delete marker.
        version_id: String,
    },

    /// Invalid operation attempted.
    #[error("Invalid operation '{operation}': {reason}")]
    InvalidOperation {
        /// Operation that was attempted.
        operation: String,
        /// Reason why the operation is invalid.
        reason: String,
    },
}

impl StorageError {
    /// Whether the metadata index refuses writes, directly or behind a failed
    /// rollback. Such a failure outranks a lack of room: freeing space does not
    /// clear it, only a restart does.
    pub fn is_index_poisoned(&self) -> bool {
        match self {
            Self::IndexPoisoned => true,
            Self::WriteRollbackFailed { cause, rollback } => {
                cause.is_index_poisoned() || rollback.is_index_poisoned()
            }
            _ => false,
        }
    }
}

/// The one place an error of the metadata index becomes a storage error, so
/// that a poisoned index is told apart wherever it surfaces.
impl From<fjall::Error> for StorageError {
    fn from(error: fjall::Error) -> Self {
        match error {
            fjall::Error::Poisoned => StorageError::IndexPoisoned,
            other => StorageError::Database(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_poisoned_index_is_told_apart() {
        let error = StorageError::from(fjall::Error::Poisoned);
        assert!(matches!(error, StorageError::IndexPoisoned));
        assert_eq!(
            error.to_string(),
            "metadata index refuses writes after a failed journal write (disk full or I/O \
             failure); free space and restart the node"
        );
    }

    #[test]
    fn other_index_errors_stay_database_errors() {
        let error = StorageError::from(fjall::Error::Locked);
        assert!(
            matches!(&error, StorageError::Database(message) if message == "FjallError: Locked")
        );
        let error = StorageError::from(fjall::Error::Io(std::io::Error::from(
            std::io::ErrorKind::StorageFull,
        )));
        assert!(matches!(error, StorageError::Database(_)));
    }

    #[test]
    fn a_poisoned_index_behind_a_failed_rollback_is_still_recognised() {
        let space = || StorageError::InsufficientSpace {
            requested: 1,
            available: 0,
            reserve: 0,
        };
        let behind = StorageError::WriteRollbackFailed {
            cause: Box::new(space()),
            rollback: Box::new(StorageError::IndexPoisoned),
        };
        assert!(behind.is_index_poisoned());
        let first = StorageError::WriteRollbackFailed {
            cause: Box::new(StorageError::IndexPoisoned),
            rollback: Box::new(space()),
        };
        assert!(first.is_index_poisoned());
        assert!(!space().is_index_poisoned());
        assert!(!StorageError::Database("FjallError: Locked".into()).is_index_poisoned());
    }

    /// A storage error whose text names an integrity failure is answered by a
    /// replica as data loss (`is_storage_integrity_error` in `s4-cluster`):
    /// a poisoned index is not one.
    #[test]
    fn a_poisoned_index_does_not_read_as_lost_data() {
        let message = StorageError::IndexPoisoned.to_string().to_ascii_lowercase();
        for marker in ["checksum", "crc", "corrupt", "integrity"] {
            assert!(!message.contains(marker), "{marker} in {message}");
        }
    }
}
