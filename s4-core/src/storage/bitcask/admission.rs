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

//! Physical admission and prepared mutations for single-node and replica writes.

use super::*;
use crate::storage::disk_guard::{DiskGuard, WriteKind};
use crate::storage::write_admission::{blob_bytes, WriteAdmission};
use crate::types::{DefaultRetention, RetentionMode};
use std::sync::{Mutex, Weak};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

/// Object Lock fields are published in the same batch as the object; a later
/// failed metadata update must never silently omit retention or legal hold.
#[derive(Clone, Default)]
pub struct ObjectLockOptions {
    /// Bucket's default retention, when enabled.
    pub default_retention: Option<DefaultRetention>,
    /// Explicit legal hold, if present in the authorized request.
    pub legal_hold: Option<bool>,
    /// Explicit retention mode, if present.
    pub retention_mode: Option<RetentionMode>,
    /// Explicit retention deadline, in nanoseconds since the epoch.
    pub retain_until_timestamp: Option<u64>,
}

#[derive(Default)]
pub(super) struct MutationLocks(Mutex<HashMap<String, Weak<AsyncMutex<()>>>>);
impl MutationLocks {
    async fn lock(&self, key: String) -> OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.0.lock().unwrap_or_else(|e| e.into_inner());
            if locks.len() > 1024 {
                locks.retain(|_, lock| lock.strong_count() > 0);
            }
            match locks.get(&key).and_then(Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(AsyncMutex::new(()));
                    locks.insert(key, Arc::downgrade(&lock));
                    lock
                }
            }
        };
        lock.lock_owned().await
    }
}

impl BitcaskStorageEngine {
    /// Enable physical admission independently of single/replica operation semantics.
    pub fn with_write_admission(mut self, guard: Arc<DiskGuard>) -> Self {
        self.disk_guard = Some(guard.clone());
        self.write_admission =
            WriteAdmission::enabled(guard).with_index_state(self.index_db.write_state().clone());
        self
    }

    /// Whether this engine actually applies physical admission, separately
    /// from the operation's single/replica transaction semantics.
    pub fn data_admission_enabled(&self) -> bool {
        self.write_admission.is_enabled()
    }

    pub(super) async fn object_mutation_lock(
        &self,
        bucket: &str,
        key: &str,
    ) -> OwnedMutexGuard<()> {
        self.mutation_locks.lock(format!("object:{bucket}/{key}")).await
    }
    pub(super) async fn upload_mutation_lock(&self, upload_id: &str) -> OwnedMutexGuard<()> {
        self.mutation_locks.lock(format!("upload:{upload_id}")).await
    }
    /// Set the trusted physical namespace classifier before sharing the engine.
    pub fn with_data_write_classifier(
        mut self,
        classifier: Arc<dyn crate::storage::write_admission::DataWriteClassifier>,
    ) -> Self {
        self.data_write_classifier = classifier;
        self
    }
    pub(super) fn data_kind(&self, bucket: &str, key: &str) -> WriteKind {
        self.data_write_classifier.classify(bucket, key)
    }
    pub(super) fn mutation_wal_bytes(&self, ops: &[BatchOp]) -> Result<u64, StorageError> {
        if self.write_admission.is_enabled() {
            self.index_db.wal_upper_bound(ops)
        } else {
            Ok(0)
        }
    }
    pub(super) async fn commit_mutation(
        &self,
        operations: Vec<BatchOp>,
        kind: WriteKind,
    ) -> Result<(), StorageError> {
        let mut permit =
            self.write_admission.begin(kind, 0, self.mutation_wal_bytes(&operations)?)?;
        self.index_db.batch_write_admitted(operations, permit.metadata.take()).await
    }

    // Placeholder locations have the same encoded length as final locations.
    // Reuse the allocated journal entry, including its sequence and timestamp.
    pub(super) fn patch_record_batch(
        operations: &mut [BatchOp],
        record: &IndexRecord,
    ) -> Result<(), StorageError> {
        let bytes =
            bincode::serialize(record).map_err(|e| StorageError::Serialization(e.to_string()))?;
        for operation in operations {
            match (&operation.keyspace, &mut operation.action) {
                (
                    KeyspaceId::Objects | KeyspaceId::Buckets | KeyspaceId::Iam,
                    BatchAction::Put(_, value),
                ) => *value = bytes.clone(),
                (KeyspaceId::Journal, BatchAction::Put(_, value)) => {
                    let mut entry: crate::storage::JournalEntry = bincode::deserialize(value)
                        .map_err(|e| StorageError::Serialization(e.to_string()))?;
                    match &mut entry.event {
                        JournalEventType::ObjectPut { record: saved, .. }
                        | JournalEventType::DeleteMarkerCreated { record: saved, .. } => {
                            *saved = record.clone()
                        }
                        _ => {}
                    }
                    *value = bincode::serialize(&entry)
                        .map_err(|e| StorageError::Serialization(e.to_string()))?;
                }
                (
                    _,
                    BatchAction::IncrementDedupRef {
                        volume_id, offset, ..
                    }
                    | BatchAction::UpdateDedupLocation {
                        new_volume_id: volume_id,
                        new_offset: offset,
                        ..
                    },
                ) => {
                    *volume_id = record.file_id;
                    *offset = record.offset;
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn new_data_record(
        &self,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
    ) -> (IndexRecord, String) {
        let hash = Deduplicator::compute_hash(data);
        let mut etag = Self::compute_etag(data);
        let mut record = IndexRecord::new(
            0,
            0,
            data.len() as u64,
            hash,
            etag.clone(),
            content_type.into(),
        );
        for (key, value) in metadata {
            match key.as_str() {
                "_s4_hlc_wall" => record.hlc_timestamp = value.parse().unwrap_or(0),
                "_s4_hlc_logical" => record.hlc_logical = value.parse().unwrap_or(0),
                "_s4_hlc_node_id" => record.origin_node_id = value.parse().unwrap_or(0),
                "_s4_operation_id" => record.operation_id = value.parse().unwrap_or(0),
                FORCE_PHYSICAL_WRITE_METADATA_KEY | REPAIRED_ETAG_METADATA_KEY => {}
                _ => {
                    record.metadata.insert(key.clone(), value.clone());
                }
            }
        }
        if record.hlc_timestamp > 0 {
            if let Some(repaired) =
                metadata.get(REPAIRED_ETAG_METADATA_KEY).filter(|value| !value.is_empty())
            {
                etag = repaired.clone();
                record.etag = etag.clone();
            }
        }
        (record, etag)
    }

    /// Publish payload and all Object Lock fields atomically. The existing
    /// versioned/retention methods delegate here when admission is enabled.
    #[allow(clippy::too_many_arguments)]
    pub async fn put_object_with_lock_options(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
        versioning: VersioningStatus,
        lock: ObjectLockOptions,
    ) -> Result<(String, Option<String>), StorageError> {
        let (outcome, version) = self
            .put_admitted(bucket, key, data, content_type, metadata, versioning, lock)
            .await?;
        Ok((
            match outcome {
                PutOutcome::Stored { etag } => etag,
                PutOutcome::Superseded { by } => by.etag,
            },
            version,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn put_admitted(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
        versioning: VersioningStatus,
        lock: ObjectLockOptions,
    ) -> Result<(PutOutcome, Option<String>), StorageError> {
        let _object = self.object_mutation_lock(bucket, key).await;
        let full_key = self.make_key(bucket, key);
        let version = match versioning {
            VersioningStatus::Enabled => Some(generate_version_id()),
            VersioningStatus::Suspended => Some(NULL_VERSION_ID.into()),
            VersioningStatus::Unversioned => None,
        };
        let blob_key = version.as_deref().map_or_else(
            || full_key.clone(),
            |version| self.make_version_key(bucket, key, version),
        );
        let (mut record, etag) = self.new_data_record(data, content_type, metadata);
        record.version_id = version.clone();
        if let Some(retention) = lock.default_retention {
            record.retention_mode = Some(retention.mode);
            record.retain_until_timestamp =
                Some(retention.calculate_retain_until(record.created_at));
        }
        if let Some(value) = lock.legal_hold {
            record.legal_hold = value;
        }
        if let Some(value) = lock.retention_mode {
            record.retention_mode = Some(value);
        }
        if let Some(value) = lock.retain_until_timestamp {
            record.retain_until_timestamp = Some(value);
        }
        let existing = self.index_db.get(&full_key).await?;
        if let Some(by) = existing.as_ref().filter(|old| old.keeps_over(&record)) {
            return Ok((
                PutOutcome::Superseded {
                    by: Box::new(by.clone()),
                },
                version,
            ));
        }
        let record_bytes =
            bincode::serialize(&record).map_err(|e| StorageError::Serialization(e.to_string()))?;
        let (keyspace, stripped) = self.index_db.route_key_id(&full_key);
        let mut ops = vec![BatchOp {
            keyspace,
            action: BatchAction::Put(stripped.as_bytes().to_vec(), record_bytes.clone()),
        }];
        if let Some(version) = &version {
            let mut versions = self.get_version_list(bucket, key).await?;
            if versioning == VersioningStatus::Suspended {
                versions.remove_version(version);
                if let Some(old) = self.index_db.get(&blob_key).await? {
                    ops.extend(self.data_release_ops(&old).await?);
                }
            }
            versions.add_version(version.clone(), false);
            ops.push(BatchOp {
                keyspace: KeyspaceId::Objects,
                action: BatchAction::Put(blob_key.as_bytes().to_vec(), record_bytes),
            });
            ops.push(BatchOp {
                keyspace: KeyspaceId::Versions,
                action: BatchAction::Put(
                    full_key.as_bytes().to_vec(),
                    serde_json::to_vec(&versions)
                        .map_err(|e| StorageError::Serialization(e.to_string()))?,
                ),
            });
        } else if let Some(old) = &existing {
            ops.extend(self.data_release_ops(old).await?);
        }
        ops.push(self.deduplicator.make_register_op(record.content_hash, 0, 0));
        let force = is_force_physical_write(metadata);
        if force {
            // Preserve repair's contract even when other keys share this hash:
            // refcounts stay balanced, and future reuse selects the new copy.
            ops.push(self.deduplicator.make_update_location_op(&record.content_hash, 0, 0));
        }
        ops.push(
            self.journal.make_journal_entry_op(JournalEventType::ObjectPut {
                bucket: bucket.into(),
                key: key.into(),
                version_id: version.clone(),
                record: record.clone(),
            })?,
        );
        let mut writer = self.volume_writer.write().await;
        writer.prepare_write().await?;
        let mut permit = self.write_admission.begin(
            self.data_kind(bucket, key),
            blob_bytes(&blob_key, data.len() as u64)?,
            self.mutation_wal_bytes(&ops)?,
        )?;
        let reuse = if force {
            None
        } else {
            Self::try_reuse_existing(
                &self.deduplicator,
                record.content_hash,
                record.size,
                &etag,
                content_type,
            )?
        };
        if let Some((reused, _)) = reuse {
            record.file_id = reused.file_id;
            record.offset = reused.offset;
        } else {
            let (volume, offset) = writer
                .write_blob_admitted(
                    &BlobHeader::new(
                        blob_key.len() as u32,
                        data.len() as u64,
                        crc32fast::hash(data),
                    ),
                    &blob_key,
                    data,
                    permit.volume.take(),
                )
                .await?;
            record.file_id = volume;
            record.offset = offset;
            if self.strict_sync {
                writer.sync().await?;
            }
        }
        drop(writer);
        Self::patch_record_batch(&mut ops, &record)?;
        self.index_db.batch_write_admitted(ops, permit.metadata.take()).await?;
        Ok((PutOutcome::Stored { etag }, version))
    }
}

impl BitcaskStorageEngine {
    pub(super) async fn delete_admitted(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
        versioning: VersioningStatus,
    ) -> Result<DeleteResult, StorageError> {
        let _object = self.object_mutation_lock(bucket, key).await;
        let full_key = self.make_key(bucket, key);
        if versioning == VersioningStatus::Unversioned {
            let (ks, stripped) = self.index_db.route_key_id(&full_key);
            let mut ops = vec![BatchOp {
                keyspace: ks,
                action: BatchAction::Delete(stripped.as_bytes().to_vec()),
            }];
            if let Some(old) = self.index_db.get(&full_key).await? {
                ops.extend(self.data_release_ops(&old).await?);
            }
            ops.push(
                self.journal.make_journal_entry_op(JournalEventType::ObjectDelete {
                    bucket: bucket.into(),
                    key: key.into(),
                    version_id: None,
                })?,
            );
            self.commit_mutation(ops, WriteKind::Reclaim).await?;
            return Ok(DeleteResult {
                delete_marker: false,
                version_id: None,
            });
        }
        if let Some(version) = version_id {
            let version_key = self.make_version_key(bucket, key, version);
            let record = self.index_db.get(&version_key).await?.ok_or_else(|| {
                StorageError::VersionNotFound {
                    key: key.into(),
                    version_id: version.into(),
                }
            })?;
            let mut versions = self.get_version_list(bucket, key).await?;
            versions.remove_version(version);
            let mut ops = vec![BatchOp {
                keyspace: KeyspaceId::Objects,
                action: BatchAction::Delete(version_key.into_bytes()),
            }];
            ops.extend(self.data_release_ops(&record).await?);
            ops.extend(self.recalculate_current_version_ops(bucket, key, &mut versions).await?);
            let action = if versions.is_empty() {
                BatchAction::Delete(full_key.as_bytes().to_vec())
            } else {
                BatchAction::Put(
                    full_key.as_bytes().to_vec(),
                    serde_json::to_vec(&versions)
                        .map_err(|e| StorageError::Serialization(e.to_string()))?,
                )
            };
            ops.push(BatchOp {
                keyspace: KeyspaceId::Versions,
                action,
            });
            ops.push(
                self.journal.make_journal_entry_op(JournalEventType::ObjectDelete {
                    bucket: bucket.into(),
                    key: key.into(),
                    version_id: Some(version.into()),
                })?,
            );
            self.commit_mutation(ops, WriteKind::Reclaim).await?;
            return Ok(DeleteResult {
                delete_marker: record.is_delete_marker,
                version_id: Some(version.into()),
            });
        }
        let version = if versioning == VersioningStatus::Enabled {
            generate_version_id()
        } else {
            NULL_VERSION_ID.into()
        };
        let version_key = self.make_version_key(bucket, key, &version);
        let mut versions = self.get_version_list(bucket, key).await?;
        let mut ops = Vec::new();
        if versioning == VersioningStatus::Suspended {
            if let Some(old) = self.index_db.get(&version_key).await? {
                ops.extend(self.data_release_ops(&old).await?);
            }
            versions.remove_version(&version);
        }
        versions.add_version(version.clone(), true);
        let mut record = IndexRecord::new(0, 0, 0, [0; 32], String::new(), String::new());
        record.version_id = Some(version.clone());
        record.is_delete_marker = true;
        let bytes =
            bincode::serialize(&record).map_err(|e| StorageError::Serialization(e.to_string()))?;
        ops.push(BatchOp {
            keyspace: KeyspaceId::Objects,
            action: BatchAction::Put(version_key.as_bytes().to_vec(), bytes),
        });
        ops.push(BatchOp {
            keyspace: KeyspaceId::Objects,
            action: BatchAction::Delete(full_key.as_bytes().to_vec()),
        });
        ops.push(BatchOp {
            keyspace: KeyspaceId::Versions,
            action: BatchAction::Put(
                full_key.as_bytes().to_vec(),
                serde_json::to_vec(&versions)
                    .map_err(|e| StorageError::Serialization(e.to_string()))?,
            ),
        });
        ops.push(
            self.journal.make_journal_entry_op(JournalEventType::DeleteMarkerCreated {
                bucket: bucket.into(),
                key: key.into(),
                marker_version_id: version.clone(),
                record: record.clone(),
            })?,
        );
        let mut writer = self.volume_writer.write().await;
        writer.prepare_write().await?;
        let mut permit = self.write_admission.begin(
            WriteKind::Reclaim,
            blob_bytes(&version_key, 0)?,
            self.mutation_wal_bytes(&ops)?,
        )?;
        let mut header = BlobHeader::new(version_key.len() as u32, 0, 0);
        header.flags.is_delete_marker = true;
        let (volume, offset) = writer
            .write_blob_admitted(&header, &version_key, &[], permit.volume.take())
            .await?;
        record.file_id = volume;
        record.offset = offset;
        if self.strict_sync {
            writer.sync().await?;
        }
        drop(writer);
        Self::patch_record_batch(&mut ops, &record)?;
        self.index_db.batch_write_admitted(ops, permit.metadata.take()).await?;
        Ok(DeleteResult {
            delete_marker: true,
            version_id: Some(version),
        })
    }

    pub(super) fn abort_operations(&self, upload_id: &str) -> Result<Vec<BatchOp>, StorageError> {
        let parts = self.list_multipart_parts(upload_id)?;
        let mut ops = vec![BatchOp {
            keyspace: KeyspaceId::MultipartSessions,
            action: BatchAction::Delete(upload_id.as_bytes().to_vec()),
        }];
        for part in parts {
            ops.push(BatchOp {
                keyspace: KeyspaceId::MultipartParts,
                action: BatchAction::Delete(
                    format!("{upload_id}_{:05}", part.part_number).into_bytes(),
                ),
            });
            ops.push(blob_ref_op(&part.blob_id, 0, -1, None));
            ops.push(self.deduplicator.make_unregister_op(&part.physical_hash));
        }
        Ok(ops)
    }
    pub(super) async fn abort_admitted(&self, upload_id: &str) -> Result<(), StorageError> {
        let _upload = self.upload_mutation_lock(upload_id).await;
        self.commit_mutation(self.abort_operations(upload_id)?, WriteKind::Reclaim)
            .await
    }
}

impl BitcaskStorageEngine {
    fn part_operations(
        &self,
        record: &MultipartPartRecord,
        volume: u32,
        offset: u64,
        old: Option<&MultipartPartRecord>,
    ) -> Result<Vec<BatchOp>, StorageError> {
        let mut ops = vec![
            BatchOp {
                keyspace: KeyspaceId::MultipartParts,
                action: BatchAction::Put(
                    format!("{}_{:05}", record.upload_id, record.part_number).into_bytes(),
                    bincode::serialize(record)
                        .map_err(|e| StorageError::Serialization(e.to_string()))?,
                ),
            },
            blob_ref_op(&record.blob_id, 0, 1, Some((volume, offset))),
            self.deduplicator.make_register_op(record.physical_hash, volume, offset),
        ];
        if let Some(old) = old {
            ops.push(blob_ref_op(&old.blob_id, 0, -1, None));
            ops.push(self.deduplicator.make_unregister_op(&old.physical_hash));
        }
        Ok(ops)
    }

    /// Single-node streaming part upload. None means unknown length, distinct
    /// from an empty body. The caller's limit is enforced before each write.
    pub async fn upload_part_streaming_optional(
        &self,
        upload_id: &str,
        part_number: u32,
        reader: Box<dyn tokio::io::AsyncRead + Unpin + Send>,
        content_length: Option<u64>,
        max_length: u64,
    ) -> Result<NativePartResult, StorageError> {
        use sha2::Digest;
        let _upload = self.upload_mutation_lock(upload_id).await;
        let session = self.get_multipart_session(upload_id).await?;
        if session.state != MultipartUploadState::Open {
            return Err(StorageError::InvalidOperation {
                operation: "UploadPart".into(),
                reason: "upload is being completed".into(),
            });
        }
        if content_length.is_some_and(|length| length > max_length) {
            return Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::FileTooLarge,
                "maximum upload size exceeded",
            )));
        }
        let blob_key = Self::make_segment_blob_key(upload_id, part_number);
        let old = self.get_multipart_part(upload_id, part_number)?;
        let mut record = MultipartPartRecord {
            upload_id: upload_id.into(),
            part_number,
            size: content_length.unwrap_or(0),
            etag_md5_hex: "0".repeat(32),
            etag_md5_bytes: [0; 16],
            physical_hash: [0; 32],
            blob_id: BlobId::from_content_hash([0; 32]),
            crc32: 0,
            created_at: chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0) as u64,
        };
        let prepared = self.part_operations(&record, 0, 0, old.as_ref())?;
        let mut writer = self.volume_writer.write().await;
        writer.prepare_write().await?;
        let mut permit = self.write_admission.begin(
            self.data_kind(&session.bucket, &session.key),
            blob_bytes(&blob_key, content_length.unwrap_or(0))?,
            self.mutation_wal_bytes(&prepared)?,
        )?;
        let mut sha = sha2::Sha256::new();
        let mut md5 = md5::Md5::new();
        let tee = Sha256Md5TeeReader {
            inner: reader,
            sha256: &mut sha,
            md5: &mut md5,
        };
        let (volume, offset, crc, size) = writer
            .write_blob_streaming_admitted(
                &blob_key,
                content_length,
                tee,
                1024 * 1024,
                max_length,
                permit.volume.take(),
            )
            .await?;
        if self.strict_sync {
            writer.sync().await?;
        }
        drop(writer);
        record.size = size;
        record.crc32 = crc;
        record.physical_hash = sha.finalize().into();
        record.blob_id = BlobId::from_content_hash(record.physical_hash);
        record.etag_md5_bytes = md5.finalize().into();
        record.etag_md5_hex = hex::encode(record.etag_md5_bytes);
        let (volume, offset) = self
            .deduplicator
            .check_existing(&record.physical_hash)?
            .unwrap_or((volume, offset));
        let ops = self.part_operations(&record, volume, offset, old.as_ref())?;
        self.index_db.batch_write_admitted(ops, permit.metadata.take()).await?;
        Ok(NativePartResult {
            etag: record.etag_md5_hex.clone(),
            record,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn put_streaming_admitted(
        &self,
        bucket: &str,
        key: &str,
        reader: Box<dyn tokio::io::AsyncRead + Unpin + Send>,
        length: u64,
        content_type: &str,
        metadata: &HashMap<String, String>,
        etag: &str,
    ) -> Result<crate::storage::engine::StreamingPutResult, StorageError> {
        use sha2::Digest;
        let _object = self.object_mutation_lock(bucket, key).await;
        let full_key = self.make_key(bucket, key);
        let mut record = IndexRecord::new(0, 0, length, [0; 32], etag.into(), content_type.into());
        record.metadata.extend(metadata.clone());
        let existing = self.index_db.get(&full_key).await?;
        let (ks, stripped) = self.index_db.route_key_id(&full_key);
        let mut ops = vec![BatchOp {
            keyspace: ks,
            action: BatchAction::Put(
                stripped.as_bytes().to_vec(),
                bincode::serialize(&record)
                    .map_err(|e| StorageError::Serialization(e.to_string()))?,
            ),
        }];
        if let Some(old) = &existing {
            ops.extend(self.data_release_ops(old).await?);
        }
        ops.push(self.deduplicator.make_register_op([0; 32], 0, 0));
        ops.push(
            self.journal.make_journal_entry_op(JournalEventType::ObjectPut {
                bucket: bucket.into(),
                key: key.into(),
                version_id: None,
                record: record.clone(),
            })?,
        );
        let mut writer = self.volume_writer.write().await;
        writer.prepare_write().await?;
        let mut permit = self.write_admission.begin(
            self.data_kind(bucket, key),
            blob_bytes(&full_key, length)?,
            self.mutation_wal_bytes(&ops)?,
        )?;
        let mut sha = sha2::Sha256::new();
        let tee = Sha256TeeReader {
            inner: reader,
            hasher: &mut sha,
        };
        let (volume, offset, crc, size) = writer
            .write_blob_streaming_admitted(
                &full_key,
                Some(length),
                tee,
                1024 * 1024,
                u64::MAX,
                permit.volume.take(),
            )
            .await?;
        if self.strict_sync {
            writer.sync().await?;
        }
        drop(writer);
        record.content_hash = sha.finalize().into();
        let (volume, offset) = self
            .deduplicator
            .check_existing(&record.content_hash)?
            .unwrap_or((volume, offset));
        record.file_id = volume;
        record.offset = offset;
        for op in &mut ops {
            if let BatchAction::IncrementDedupRef { .. } = &op.action {
                *op = self.deduplicator.make_register_op(record.content_hash, volume, offset);
            }
        }
        Self::patch_record_batch(&mut ops, &record)?;
        self.index_db.batch_write_admitted(ops, permit.metadata.take()).await?;
        Ok(crate::storage::engine::StreamingPutResult {
            content_hash: record.content_hash,
            crc32: crc,
            bytes_written: size,
            etag: etag.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::capacity::{CapacityError, CapacitySource, DiskCapacity};
    use crate::storage::disk_guard::DiskGuardConfig;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;
    struct Source(AtomicU64);
    impl CapacitySource for Source {
        fn measure(&self) -> Result<DiskCapacity, CapacityError> {
            Ok(DiskCapacity {
                total_bytes: 4 * 1024 * 1024,
                available_bytes: self.0.load(Ordering::SeqCst),
            })
        }
    }
    async fn engine() -> (
        BitcaskStorageEngine,
        Arc<DiskGuard>,
        Arc<Source>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(Source(AtomicU64::new(3 * 1024 * 1024)));
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.6, 0.0, 1024 * 1024, Duration::from_secs(1)).unwrap(),
                source.clone(),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        let engine = BitcaskStorageEngine::open(
            dir.path().join("volumes"),
            dir.path().join("metadata"),
            1024 * 1024,
            4096,
            true,
            IndexOptions {
                version_digests: true,
            },
        )
        .await
        .unwrap()
        .with_write_admission(guard.clone());
        (engine, guard, source, dir)
    }
    #[tokio::test]
    async fn cluster_reclaim_and_namespace_restore_use_reserve_but_attach_requires_client_budget() {
        let (engine, guard, source, _dir) = engine().await;
        let metadata = HashMap::from([
            ("_s4_hlc_wall".into(), "10".into()),
            ("_s4_hlc_origin".into(), "1".into()),
        ]);
        engine
            .put_object("bucket", "ec", b"payload", "text/plain", &metadata)
            .await
            .unwrap();
        let before = engine.head_object("bucket", "ec").await.unwrap();
        source.0.store(512 * 1024, Ordering::SeqCst);
        guard.refresh().await.unwrap();
        assert!(engine
            .detach_object_data_if_hlc(
                "bucket",
                "ec",
                before.hlc_timestamp,
                before.hlc_logical,
                before.origin_node_id,
                crate::types::ObjectLayout::ErasureCoded {
                    erasure_set_id: 3,
                    topology_epoch: 1
                },
            )
            .await
            .unwrap());
        let detached = engine.head_object("bucket", "ec").await.unwrap();
        assert!(detached.is_erasure_coded());
        assert!(matches!(
            engine
                .attach_object_data_if_hlc(
                    "bucket",
                    "ec",
                    before.hlc_timestamp,
                    before.hlc_logical,
                    before.origin_node_id,
                    b"payload"
                )
                .await,
            Err(StorageError::InsufficientSpace { .. })
        ));
        assert!(engine.head_object("bucket", "ec").await.unwrap().is_erasure_coded());
        assert!(engine
            .restore_erasure_coded_entry("bucket", "restored", detached)
            .await
            .unwrap());
        assert!(engine.tombstone_object("bucket", "restored", 20, 0, 1).await.unwrap());
        assert_eq!(
            engine
                .gc_tombstones(&[crate::storage::TombstoneRef {
                    full_key: "bucket/restored".into(),
                    hlc: (20, 0, 1),
                }])
                .await
                .unwrap(),
            1
        );
        assert!(matches!(
            engine.key_version("bucket", "restored").await.unwrap(),
            KeyVersion::Absent
        ));
        assert_eq!(
            guard.snapshot().state,
            crate::storage::disk_guard::DiskSpaceState::Full
        );
        source.0.store(3 * 1024 * 1024, Ordering::SeqCst);
        guard.refresh().await.unwrap();
        assert!(engine
            .attach_object_data_if_hlc(
                "bucket",
                "ec",
                before.hlc_timestamp,
                before.hlc_logical,
                before.origin_node_id,
                b"payload"
            )
            .await
            .unwrap());
        assert_eq!(
            engine.get_object("bucket", "ec").await.unwrap().0,
            b"payload"
        );
    }

    #[tokio::test]
    async fn cluster_reclaim_refusal_preserves_tombstone_and_purge_horizon() {
        let (engine, guard, source, _dir) = engine().await;
        engine.tombstone_object("bucket", "gc", 20, 0, 1).await.unwrap();
        let horizon = engine.index_db.tombstone_purge_horizon().await.unwrap();
        source.0.store(0, Ordering::SeqCst);
        guard.refresh().await.unwrap();
        assert!(matches!(
            engine
                .gc_tombstones(&[crate::storage::TombstoneRef {
                    full_key: "bucket/gc".into(),
                    hlc: (20, 0, 1),
                }])
                .await,
            Err(StorageError::InsufficientSpace { .. })
        ));
        assert!(matches!(
            engine.key_version("bucket", "gc").await.unwrap(),
            KeyVersion::Tombstone(_)
        ));
        assert_eq!(
            engine.index_db.tombstone_purge_horizon().await.unwrap(),
            horizon
        );
        assert!(matches!(
            engine.tombstone_object("bucket", "new", 30, 0, 1).await,
            Err(StorageError::InsufficientSpace { .. })
        ));
        assert!(matches!(
            engine.key_version("bucket", "new").await.unwrap(),
            KeyVersion::Absent
        ));
    }

    #[tokio::test]
    async fn stale_replay_does_not_need_new_disk_allocation_or_overwrite_a_newer_record() {
        let (engine, guard, source, _dir) = engine().await;
        let mut metadata = HashMap::from([("_s4_hlc_wall".into(), "20".into())]);
        engine
            .put_object("bucket", "newer", b"confirmed", "text/plain", &metadata)
            .await
            .unwrap();
        source.0.store(0, Ordering::SeqCst);
        guard.refresh().await.unwrap();
        metadata.insert("_s4_hlc_wall".into(), "10".into());
        engine
            .put_object("bucket", "newer", b"stale", "text/plain", &metadata)
            .await
            .unwrap();
        assert_eq!(
            engine.get_object("bucket", "newer").await.unwrap().0,
            b"confirmed"
        );
    }
    #[tokio::test]
    async fn admission_refuses_overwrite_and_dedup_without_changing_the_old_object() {
        let (engine, guard, source, _dir) = engine().await;
        engine
            .put_object("bucket", "old", b"confirmed", "text/plain", &HashMap::new())
            .await
            .unwrap();
        source.0.store(512 * 1024, Ordering::SeqCst);
        guard.refresh().await.unwrap();
        for (key, data) in [
            ("old", b"changed".as_slice()),
            ("dedup", b"confirmed".as_slice()),
        ] {
            assert!(matches!(
                engine.put_object("bucket", key, data, "text/plain", &HashMap::new()).await,
                Err(StorageError::InsufficientSpace { .. })
            ));
        }
        assert_eq!(
            engine.get_object("bucket", "old").await.unwrap().0,
            b"confirmed"
        );
        assert!(engine.head_object("bucket", "dedup").await.is_err());
        assert_eq!(guard.snapshot().reserved_bytes, 0);
    }
    #[tokio::test]
    async fn admission_forced_repair_updates_shared_dedup_location_without_changing_refcounts() {
        let (engine, _, _, _dir) = engine().await;
        for key in ["one", "two"] {
            engine
                .put_object("bucket", key, b"shared", "text/plain", &HashMap::new())
                .await
                .unwrap();
        }
        let before = engine.head_object("bucket", "one").await.unwrap();
        let metadata = HashMap::from([(
            FORCE_PHYSICAL_WRITE_METADATA_KEY.to_string(),
            "true".to_string(),
        )]);
        engine
            .put_object("bucket", "one", b"shared", "text/plain", &metadata)
            .await
            .unwrap();
        let repaired = engine.head_object("bucket", "one").await.unwrap();
        assert_ne!(
            (before.file_id, before.offset),
            (repaired.file_id, repaired.offset)
        );
        let entry = engine.deduplicator.get_entry(&repaired.content_hash).unwrap().unwrap();
        assert_eq!(entry.ref_count, 2);
        assert_eq!(
            (entry.volume_id, entry.offset),
            (repaired.file_id, repaired.offset)
        );
        engine
            .put_object("bucket", "three", b"shared", "text/plain", &HashMap::new())
            .await
            .unwrap();
        let reused = engine.head_object("bucket", "three").await.unwrap();
        assert_eq!(
            (reused.file_id, reused.offset),
            (repaired.file_id, repaired.offset)
        );
    }

    #[tokio::test]
    async fn admission_publishes_versioning_and_object_lock_in_one_record() {
        let (engine, guard, source, _dir) = engine().await;
        let (_, version) = engine
            .put_object_with_lock_options(
                "bucket",
                "key",
                b"confirmed",
                "text/plain",
                &HashMap::new(),
                VersioningStatus::Enabled,
                ObjectLockOptions {
                    legal_hold: Some(true),
                    retention_mode: Some(RetentionMode::COMPLIANCE),
                    retain_until_timestamp: Some(123456789),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let record = engine
            .head_object_version("bucket", "key", version.as_deref().unwrap())
            .await
            .unwrap();
        assert!(record.legal_hold);
        assert_eq!(record.retention_mode, Some(RetentionMode::COMPLIANCE));
        assert_eq!(record.retain_until_timestamp, Some(123456789));
        source.0.store(512 * 1024, Ordering::SeqCst);
        guard.refresh().await.unwrap();
        assert!(matches!(
            engine
                .put_object_versioned(
                    "bucket",
                    "key",
                    b"refused",
                    "text/plain",
                    &HashMap::new(),
                    VersioningStatus::Enabled
                )
                .await,
            Err(StorageError::InsufficientSpace { .. })
        ));
        assert_eq!(
            engine.get_version_list("bucket", "key").await.unwrap().versions.len(),
            1
        );
        assert_eq!(
            engine.get_object("bucket", "key").await.unwrap().0,
            b"confirmed"
        );
    }
}

#[cfg(test)]
mod concurrent_admission_tests {
    use super::*;
    use crate::storage::{
        capacity::{CapacityError, CapacitySource, DiskCapacity},
        disk_guard::{DiskGuardConfig, DiskSpaceState},
    };
    use std::time::Duration;
    struct Source {
        free: u64,
    }
    impl CapacitySource for Source {
        fn measure(&self) -> Result<DiskCapacity, CapacityError> {
            Ok(DiskCapacity {
                total_bytes: 4 * 1024 * 1024,
                available_bytes: self.free,
            })
        }
    }
    #[tokio::test]
    async fn admission_sixteen_real_engine_writes_do_not_spend_the_same_snapshot_sixteen_times() {
        let dir = tempfile::tempdir().unwrap();
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.6, 0.0, 1024 * 1024, Duration::from_secs(1)).unwrap(),
                Arc::new(Source {
                    free: 3 * 1024 * 1024,
                }),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        let engine = Arc::new(
            BitcaskStorageEngine::new(
                dir.path().join("volumes"),
                dir.path().join("metadata"),
                16 * 1024 * 1024,
                4096,
                true,
            )
            .await
            .unwrap()
            .with_write_admission(guard.clone()),
        );
        let mut tasks = Vec::new();
        for n in 0..16u8 {
            let engine = engine.clone();
            tasks.push(tokio::spawn(async move {
                engine
                    .put_object(
                        "bucket",
                        &format!("key-{n}"),
                        &vec![n; 512 * 1024],
                        "text/plain",
                        &HashMap::new(),
                    )
                    .await
            }));
        }
        let mut success = 0;
        let mut refused = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(_) => success += 1,
                Err(StorageError::InsufficientSpace { .. }) => refused += 1,
                other => panic!("unexpected result {other:?}"),
            }
        }
        assert_eq!(success, 3);
        assert_eq!(refused, 13);
        assert!(guard.snapshot().reserved_bytes <= 2 * 1024 * 1024);
        assert_eq!(guard.snapshot().state, DiskSpaceState::Ok);
    }
    #[tokio::test]
    async fn admission_activation_is_explicit_and_internal_records_can_use_the_reserve() {
        let dir = tempfile::tempdir().unwrap();
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.6, 0.0, 1024 * 1024, Duration::from_secs(1)).unwrap(),
                Arc::new(Source { free: 512 * 1024 }),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        let engine = BitcaskStorageEngine::new(
            dir.path().join("volumes"),
            dir.path().join("metadata"),
            16 * 1024 * 1024,
            4096,
            true,
        )
        .await
        .unwrap()
        .with_disk_guard(guard.clone());
        engine
            .put_object(
                "bucket",
                "monitor-only",
                b"allowed until cluster NoRoom is connected",
                "text/plain",
                &HashMap::new(),
            )
            .await
            .unwrap();
        let engine = engine.with_write_admission(guard);
        engine
            .put_object(
                "__system__",
                "control",
                b"internal",
                "text/plain",
                &HashMap::new(),
            )
            .await
            .unwrap();
        assert!(matches!(
            engine
                .put_object(
                    "bucket",
                    "client",
                    b"refused",
                    "text/plain",
                    &HashMap::new()
                )
                .await,
            Err(StorageError::InsufficientSpace { .. })
        ));
    }
}
