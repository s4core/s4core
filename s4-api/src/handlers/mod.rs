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

//! HTTP request handlers for S3-compatible  API.
//!
//! This module provides handlers for:
//! - Bucket operations (create, delete, list, head)
//! - Bucket configuration (CORS, versioning, lifecycle, Object Lock)
//! - Object operations (put, get, delete, head)
//! - Object Lock operations (retention, legal hold)
//! - Multipart upload operations (create, upload part, complete, abort)
//! - Admin API operations (user management, IAM)

pub mod admin;
pub mod admin_cluster;
pub mod admin_ec;
pub mod bucket;
pub mod bucket_config;
pub mod cluster_unsupported;
pub mod multipart;
pub mod object;
pub mod object_lock;
pub mod readiness;
pub mod select;
pub mod stats;
pub mod usage;

pub use bucket::{
    create_bucket, delete_bucket, delete_objects, head_bucket, list_buckets, list_object_versions,
    list_objects, DeleteError, DeleteObjectsResult, DeletedObject, ListObjectVersionsQuery,
    ListObjectsQuery,
};
pub use bucket_config::{
    delete_bucket_cors, delete_bucket_encryption, delete_bucket_lifecycle, delete_bucket_policy,
    get_bucket_cors, get_bucket_encryption, get_bucket_lifecycle, get_bucket_location,
    get_bucket_policy, get_bucket_policy_status, get_bucket_versioning,
    get_bucket_versioning_status, is_versioning_enabled, put_bucket_cors, put_bucket_encryption,
    put_bucket_lifecycle, put_bucket_policy, put_bucket_versioning,
};
pub use cluster_unsupported::{
    unenforced_bucket_configs, UnenforcedBucketConfig, UnenforcedConfigKind, UnenforcedConfigs,
};
pub use multipart::{
    abort_multipart_upload, complete_multipart_upload, create_multipart_upload, list_parts,
    upload_part,
};
pub use object::{
    copy_object, delete_object, delete_object_tagging, get_object, get_object_tagging, head_object,
    post_object, put_object, put_object_tagging, ObjectVersionQuery,
};
pub use object_lock::{
    get_bucket_object_lock_configuration, get_object_legal_hold, get_object_retention,
    put_bucket_object_lock_configuration, put_object_legal_hold, put_object_retention,
};
pub use select::{bucket_sql_query, select_object_content};

/// Classify typed storage failures without treating configuration, poisoned
/// indexes, decoding, checksum or ordinary I/O errors as a full disk.
pub(crate) fn storage_error_to_s3(error: &s4_core::StorageError) -> crate::s3::errors::S3Error {
    use crate::s3::errors::S3Error;
    use s4_core::StorageError;
    // A poisoned index outranks a lack of room, also behind a failed rollback:
    // the client retries elsewhere or later, freeing space alone will not do.
    if error.is_index_poisoned() {
        return S3Error::ServiceUnavailable(StorageError::IndexPoisoned.to_string());
    }
    match error {
        StorageError::InsufficientSpace { .. } => S3Error::InsufficientStorage,
        StorageError::WriteRollbackFailed { cause, .. }
            if matches!(**cause, StorageError::InsufficientSpace { .. }) =>
        {
            S3Error::InsufficientStorage
        }
        // A location compaction moved meanwhile: the retry reads the new one.
        StorageError::VolumeRetired { .. } => S3Error::ServiceUnavailable(error.to_string()),
        StorageError::MultipartUploadNotFound { .. } => S3Error::NoSuchUpload,
        StorageError::ObjectNotFound { .. } => S3Error::NoSuchKey,
        StorageError::VersionNotFound { .. } => S3Error::NoSuchVersion,
        StorageError::InvalidData(message) => S3Error::InvalidRequest(message.clone()),
        StorageError::Io(error) if error.kind() == std::io::ErrorKind::InvalidData => {
            S3Error::InvalidRequest(error.to_string())
        }
        StorageError::Io(error) if error.kind() == std::io::ErrorKind::FileTooLarge => {
            S3Error::EntityTooLarge
        }
        StorageError::InvalidOperation { operation, reason } if operation == "UploadPart" => {
            S3Error::InvalidRequest(reason.clone())
        }
        _ => S3Error::InternalError("Storage operation failed".into()),
    }
}

/// Count a final failed client mutation exactly once (per key for DeleteObjects).
/// Background lifecycle does not pass through this HTTP boundary.
pub(crate) fn record_storage_refusal(error: &s4_core::StorageError) {
    if matches!(error, s4_core::StorageError::InsufficientSpace { .. }) {
        metrics::counter!("s4_disk_write_refused_total","path"=>"client").increment(1);
    }
}

pub(crate) fn storage_error_to_response(error: &s4_core::StorageError) -> axum::response::Response {
    use axum::response::IntoResponse;
    record_storage_refusal(error);
    storage_error_to_s3(error).into_response()
}

/// The user metadata a request carries: its `x-amz-meta-*` headers, keyed
/// without the prefix and in lower case.
///
/// A key starting with `_s4_` is left out. The storage reads such keys as
/// S4's own instructions — the HLC of a replicated write, the ETag a repaired
/// copy keeps — and a client must not be able to give them.
pub(crate) fn user_metadata(
    headers: &axum::http::HeaderMap,
) -> std::collections::HashMap<String, String> {
    headers
        .iter()
        .filter_map(|(name, value)| {
            let key = name.as_str().to_lowercase().strip_prefix("x-amz-meta-")?.to_string();
            if key.starts_with("_s4_") {
                return None;
            }
            Some((key, value.to_str().ok()?.to_string()))
        })
        .collect()
}

/// The stored metadata of a copy's source as the copy takes it: without the
/// keys reserved for S4 (`_s4_*`), which a record written before client
/// headers were filtered may hold and which the write of the copy would read
/// as instructions. The physical storage class is the object's own and stays.
pub(crate) fn copied_metadata(
    stored: &std::collections::HashMap<String, String>,
) -> std::collections::HashMap<String, String> {
    stored
        .iter()
        .filter(|(key, _)| {
            !key.starts_with("_s4_")
                || key.as_str() == s4_core::types::S4_STORAGE_CLASS_METADATA_KEY
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// The key of a bucket's marker in `__system__`: the bucket exists while it
/// does.
pub(crate) fn bucket_marker_key(bucket: &str) -> String {
    format!("{}{}", s4_core::types::BUCKET_MARKER_KEY_PREFIX, bucket)
}

/// The `__system__` keys a bucket's configuration lives under. Deleting the
/// bucket deletes them all, so a bucket created again under the same name
/// starts without the old one's settings.
pub(crate) fn bucket_config_keys(bucket: &str) -> [String; 6] {
    s4_core::types::BUCKET_CONFIG_KEY_PREFIXES.map(|prefix| format!("{prefix}{bucket}"))
}

/// Check that a bucket exists in standalone mode, under the storage lock the
/// handler holds. Does nothing in cluster mode, where
/// [`check_bucket_cluster`] runs before the lock is taken.
///
/// Returns `Some(NoSuchBucket response)` if the bucket does not exist, or
/// `None` if it does (or cluster mode is active).
pub(crate) async fn check_bucket_standalone(
    state: &crate::server::AppState,
    storage: &dyn s4_core::StorageEngine,
    bucket: &str,
) -> Option<axum::response::Response> {
    use axum::response::IntoResponse;
    if state.write_coordinator.is_some() {
        return None;
    }
    if storage.head_object("__system__", &bucket_marker_key(bucket)).await.is_err() {
        return Some(crate::s3::errors::S3Error::NoSuchBucket.into_response());
    }
    None
}

/// Whether a bucket exists in cluster mode, asked of a read quorum of the
/// replicas of its marker: `Ok(true)` or `Ok(false)`, or the error when too
/// few of them answered.
///
/// CreateBucket and DeleteBucket write the marker through a write quorum, and
/// R + W > N, so a bucket created or deleted through any node is seen so
/// through every other node at once, as S3, MinIO and Ceph RGW answer. `None`
/// outside cluster mode.
pub(crate) async fn bucket_in_cluster(
    state: &crate::server::AppState,
    bucket: &str,
) -> Option<Result<bool, s4_cluster::ClusterError>> {
    let read_coord = state.read_coordinator.as_ref()?;
    Some(
        match read_coord.head("__system__", &bucket_marker_key(bucket)).await {
            Ok(_) => Ok(true),
            Err(s4_cluster::ClusterError::ObjectNotFound { .. }) => Ok(false),
            Err(e) => Err(e),
        },
    )
}

/// Check that a bucket exists in cluster mode, before an operation that
/// changes or enumerates it. Does nothing in standalone mode, where
/// [`check_bucket_standalone`] runs under the storage lock.
///
/// Returns `Some(NoSuchBucket)` when the bucket does not exist, and the
/// cluster error (`503` when too few replicas answered) when the quorum cannot
/// tell: nothing is written to a bucket no quorum vouched for.
///
/// Must be called without the storage lock held: the quorum read takes this
/// node's own storage lock, and a writer queued behind a read lock held here
/// would hold it up until the read timed out.
pub(crate) async fn check_bucket_cluster(
    state: &crate::server::AppState,
    bucket: &str,
) -> Option<axum::response::Response> {
    use axum::response::IntoResponse;
    match bucket_in_cluster(state, bucket).await? {
        Ok(true) => None,
        Ok(false) => Some(crate::s3::errors::S3Error::NoSuchBucket.into_response()),
        Err(e) => {
            tracing::warn!(bucket, error = %e, "bucket existence could not be confirmed");
            Some(cluster_error_to_response(&e))
        }
    }
}

/// The answer to a cluster read of one object that found nothing:
/// `NoSuchBucket` when the bucket is gone, `NoSuchKey` otherwise. The bucket
/// is asked only on the miss, so a read that finds its object costs no second
/// quorum read. When the quorum cannot tell whether the bucket exists, the
/// answer is `NoSuchKey`: the object is absent either way.
pub(crate) async fn object_not_found(
    state: &crate::server::AppState,
    bucket: &str,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match bucket_in_cluster(state, bucket).await {
        Some(Ok(false)) => crate::s3::errors::S3Error::NoSuchBucket.into_response(),
        _ => crate::s3::errors::S3Error::NoSuchKey.into_response(),
    }
}

/// Return true when the current request is served by an EC cluster pool.
pub(crate) fn is_ec_cluster_pool(state: &crate::server::AppState) -> bool {
    state.is_cluster_mode() && state.default_bucket_storage_class.is_erasure_coded()
}

/// Compute a SHA-256 digest as a fixed-size array.
pub(crate) fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().into()
}

/// EC metadata recorded after a normal hot RF object write has succeeded.
pub(crate) struct EcPutCommitInput {
    /// Bucket name.
    pub bucket: String,
    /// Object key.
    pub key: String,
    /// Optional version ID.
    pub version_id: Option<String>,
    /// S3 ETag returned by the hot write path.
    pub etag: String,
    /// Object size in bytes.
    pub size: u64,
    /// Object content type.
    pub content_type: String,
    /// Object metadata.
    pub metadata: std::collections::HashMap<String, String>,
    /// Hot RF replica nodes assigned by placement.
    pub hot_replica_nodes: Vec<s4_cluster::NodeId>,
    /// SHA-256 of the complete object bytes.
    pub content_hash_sha256: [u8; 32],
    /// HLC assigned by the hot write path.
    pub source_hlc: s4_cluster::HlcTimestamp,
}

/// Record EC metadata for a committed S3 object write when the pool is EC.
#[allow(clippy::result_large_err)]
pub(crate) async fn record_ec_put_commit(
    state: &crate::server::AppState,
    input: EcPutCommitInput,
) -> Result<Option<s4_cluster::EcObjectPutDisposition>, axum::response::Response> {
    if !is_ec_cluster_pool(state) {
        return Ok(None);
    }

    let commit = s4_cluster::EcObjectPutCommit {
        bucket: input.bucket,
        key: input.key,
        version_id: input.version_id,
        etag: input.etag,
        size: input.size,
        content_type: input.content_type,
        metadata: input.metadata,
        hot_replica_nodes: input.hot_replica_nodes,
        content_hash_sha256: input.content_hash_sha256,
        source_hlc: input.source_hlc,
    };

    state
        .ec_object_runtime
        .record_put_commit(commit)
        .await
        .map(Some)
        .map_err(|error| {
            tracing::error!(error = %error, "failed to record EC object put commit");
            cluster_error_to_response(&error)
        })
}

/// Record EC metadata cleanup for a committed S3 object delete when the pool is EC.
#[allow(clippy::result_large_err)]
pub(crate) async fn record_ec_delete_commit(
    state: &crate::server::AppState,
    bucket: String,
    key: String,
    version_id: Option<String>,
    delete_hlc: s4_cluster::HlcTimestamp,
    operation_id: uuid::Uuid,
) -> Result<(), axum::response::Response> {
    if !is_ec_cluster_pool(state) {
        return Ok(());
    }

    let commit = s4_cluster::EcObjectDeleteCommit {
        bucket,
        key,
        version_id,
        delete_hlc,
        operation_id,
    };

    state.ec_object_runtime.record_delete_commit(commit).await.map_err(|error| {
        tracing::error!(error = %error, "failed to record EC object delete commit");
        cluster_error_to_response(&error)
    })
}

/// Convert a cluster error into an HTTP response.
///
/// Shared by all handlers that interact with cluster coordinators.
pub(crate) fn cluster_error_to_response(
    err: &s4_cluster::ClusterError,
) -> axum::response::Response {
    use crate::s3::errors::S3Error;
    use axum::body::Body;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    match err {
        s4_cluster::ClusterError::ObjectNotFound { .. } => S3Error::NoSuchKey.into_response(),
        s4_cluster::ClusterError::MultipartUploadNotFound { .. } => {
            S3Error::NoSuchUpload.into_response()
        }
        s4_cluster::ClusterError::InvalidMultipartPart { message, .. } => {
            S3Error::InvalidRequest(message.clone()).into_response()
        }
        s4_cluster::ClusterError::MultipartPartTooSmall { .. } => {
            S3Error::EntityTooSmall.into_response()
        }
        s4_cluster::ClusterError::EnterpriseRequired(message)
        | s4_cluster::ClusterError::LicenseLimit(message) => {
            (StatusCode::FORBIDDEN, message.clone()).into_response()
        }
        s4_cluster::ClusterError::QuorumNotMet { .. }
        | s4_cluster::ClusterError::PlacementGenerationFenced { .. }
        | s4_cluster::ClusterError::ReplicaFenced(_)
        | s4_cluster::ClusterError::Unavailable(_)
        | s4_cluster::ClusterError::WriteTimeout(_)
        | s4_cluster::ClusterError::ReadTimeout(_) => axum::response::Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header(axum::http::header::RETRY_AFTER, "1")
            .body(Body::from(format!("{}", err)))
            .unwrap(),
        s4_cluster::ClusterError::EpochMismatch { .. } => axum::response::Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header(axum::http::header::RETRY_AFTER, "1")
            .body(Body::from("Cluster topology is changing, retry"))
            .unwrap(),
        s4_cluster::ClusterError::IndexPoisoned(message) => {
            S3Error::ServiceUnavailable(message.clone()).into_response()
        }
        s4_cluster::ClusterError::InsufficientCapacity(_) => {
            metrics::counter!("s4_disk_write_refused_total", "path" => "client").increment(1);
            S3Error::InsufficientStorage.into_response()
        }
        s4_cluster::ClusterError::Placement(msg) if msg.contains("no pool") => {
            S3Error::NoSuchBucket.into_response()
        }
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Cluster error: {}", err),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A copy takes its source's stored metadata without the keys reserved
    /// for S4, which a record from before client headers were filtered may
    /// hold; the physical storage class stays.
    /// A pool that cannot answer now is a retry for the client, not a
    /// failure of the server: 503 like a quorum not met.
    #[test]
    fn an_unavailable_pool_answers_service_unavailable() {
        for error in [
            s4_cluster::ClusterError::Unavailable("manifest quorum not reached".into()),
            s4_cluster::ClusterError::QuorumNotMet {
                needed: 4,
                achieved: 3,
            },
        ] {
            assert_eq!(
                cluster_error_to_response(&error).status(),
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "{error}"
            );
        }
        assert_eq!(
            cluster_error_to_response(&s4_cluster::ClusterError::Storage("disk".into())).status(),
            axum::http::StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    /// A poisoned index is a retry, never a full disk or a server fault, also
    /// behind a failed rollback whose cause was a lack of room.
    #[test]
    fn a_poisoned_index_answers_503_with_retry_after_before_any_lack_of_room() {
        use s4_core::StorageError;
        let space = || StorageError::InsufficientSpace {
            requested: 1,
            available: 0,
            reserve: 0,
        };
        for error in [
            StorageError::IndexPoisoned,
            StorageError::WriteRollbackFailed {
                cause: Box::new(space()),
                rollback: Box::new(StorageError::IndexPoisoned),
            },
        ] {
            let response = storage_error_to_response(&error);
            assert_eq!(
                response.status(),
                axum::http::StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(response.headers()["retry-after"], "1");
        }
        let rollback = StorageError::WriteRollbackFailed {
            cause: Box::new(space()),
            rollback: Box::new(StorageError::Database("io".into())),
        };
        assert_eq!(
            storage_error_to_response(&rollback).status(),
            axum::http::StatusCode::INSUFFICIENT_STORAGE
        );
        let moved = StorageError::VolumeRetired {
            volume_id: 3,
            offset: 7,
        };
        assert_eq!(
            storage_error_to_response(&moved).status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        let cluster = s4_cluster::ClusterError::from_storage(StorageError::IndexPoisoned);
        assert!(cluster.is_index_poisoned());
        let response = cluster_error_to_response(&cluster);
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(response.headers()["retry-after"], "1");
    }

    #[test]
    fn replica_admission_refusals_answer_service_unavailable() {
        for error in [
            s4_cluster::ClusterError::ReplicaFenced("replica refused admission".into()),
            s4_cluster::ClusterError::PlacementGenerationFenced {
                coordinator: 0,
                minimum: 2,
            },
        ] {
            assert_eq!(
                cluster_error_to_response(&error).status(),
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "{error}"
            );
        }
    }

    #[test]
    fn a_copy_takes_no_reserved_key_from_its_source() {
        let stored = std::collections::HashMap::from([
            ("owner".to_string(), "alice".to_string()),
            (
                s4_core::REPAIRED_ETAG_METADATA_KEY.to_string(),
                "forged".to_string(),
            ),
            ("_s4_hlc_wall".to_string(), "99".to_string()),
            (
                s4_core::types::S4_STORAGE_CLASS_METADATA_KEY.to_string(),
                "standard".to_string(),
            ),
        ]);
        let copied = copied_metadata(&stored);
        let mut keys: Vec<&str> = copied.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["_s4_storage_class", "owner"]);
    }
}

#[cfg(test)]
mod storage_error_tests {
    use super::storage_error_to_s3;
    use axum::http::StatusCode;
    use s4_core::StorageError;

    #[test]
    fn only_typed_admission_refusals_are_insufficient_storage() {
        let refusal = StorageError::InsufficientSpace {
            requested: 100,
            available: 50,
            reserve: 20,
        };
        assert_eq!(
            storage_error_to_s3(&refusal).status_code(),
            StatusCode::INSUFFICIENT_STORAGE
        );
        assert_eq!(
            storage_error_to_s3(&StorageError::IndexPoisoned).status_code(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        for error in [
            StorageError::ChecksumMismatch { key: "key".into() },
            StorageError::Io(std::io::ErrorKind::StorageFull.into()),
            StorageError::Database("ENOSPC".into()),
            StorageError::InvalidOperation {
                operation: "disk admission".into(),
                reason: "accounting overflow".into(),
            },
        ] {
            assert_eq!(
                storage_error_to_s3(&error).status_code(),
                StatusCode::INTERNAL_SERVER_ERROR
            );
        }
    }
}
