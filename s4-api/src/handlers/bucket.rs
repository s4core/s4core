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

//! Bucket operation handlers.
//!
//! Implements S3-compatible bucket operations:
//! - CreateBucket (PUT /{bucket})
//! - DeleteBucket (DELETE /{bucket})
//! - ListBuckets (GET /)
//! - HeadBucket (HEAD /{bucket})
//! - ListObjects (GET /{bucket})
//! - ListObjectVersions (GET /{bucket}?versions)
//! - DeleteObjects (POST /{bucket}?delete)

use axum::{
    body::{Body, Bytes},
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use base64::Engine;
use s4_cluster::ClusterError;
use s4_core::StorageEngine;
use serde::Deserialize;
use tracing::{debug, error, info, warn};

use crate::handlers::get_bucket_versioning_status;
use crate::handlers::object_lock::is_bypass_governance;
use crate::s3::{errors::S3Error, xml};
use crate::server::AppState;
use s4_features::object_lock::{object_lock_to_xml, ObjectLockConfiguration, RetentionMode};

/// Query parameters for ListObjects (v1).
#[derive(Debug, Deserialize, Default)]
pub struct ListObjectsQuery {
    /// Limits the response to keys that begin with the specified prefix.
    pub prefix: Option<String>,
    /// A delimiter is a character you use to group keys.
    pub delimiter: Option<String>,
    /// Sets the maximum number of keys returned in the response.
    #[serde(rename = "max-keys")]
    pub max_keys: Option<String>,
    /// Marker is where you want S3 to start listing from.
    pub marker: Option<String>,
    /// List type: "2" for ListObjectsV2, otherwise ListObjects v1.
    #[serde(rename = "list-type")]
    pub list_type: Option<String>,
    /// Continuation token for ListObjectsV2.
    #[serde(rename = "continuation-token")]
    pub continuation_token: Option<String>,
    /// StartAfter for ListObjectsV2 — returns keys after this value.
    #[serde(rename = "start-after")]
    pub start_after: Option<String>,
}

/// Query parameters for ListObjectVersions.
#[derive(Debug, Deserialize, Default)]
pub struct ListObjectVersionsQuery {
    /// Limits the response to keys that begin with the specified prefix.
    pub prefix: Option<String>,
    /// A delimiter is a character you use to group keys.
    pub delimiter: Option<String>,
    /// Sets the maximum number of keys returned in the response.
    #[serde(rename = "max-keys")]
    pub max_keys: Option<String>,
    /// Specifies the key to start with when listing objects in a bucket.
    #[serde(rename = "key-marker")]
    pub key_marker: Option<String>,
    /// Specifies the object version to start with.
    #[serde(rename = "version-id-marker")]
    pub version_id_marker: Option<String>,
    /// Encoding type for keys in the response.
    #[serde(rename = "encoding-type")]
    pub encoding_type: Option<String>,
}

/// Request body for DeleteObjects API.
#[derive(Debug, Clone)]
pub struct DeleteObjectsRequest {
    /// List of objects to delete (up to 1000).
    pub objects: Vec<ObjectIdentifier>,
    /// If true, only errors are returned in response (omit successful deletions).
    pub quiet: bool,
}

/// Identifies an object to delete in a DeleteObjects request.
#[derive(Debug, Clone)]
pub struct ObjectIdentifier {
    /// Object key to delete.
    pub key: String,
    /// Optional version ID for version-specific deletion.
    pub version_id: Option<String>,
}

/// Represents a successfully deleted object.
#[derive(Debug)]
pub struct DeletedObject {
    /// Object key that was deleted.
    pub key: String,
    /// Version ID of deleted object (if versioning enabled).
    pub version_id: Option<String>,
    /// True if a delete marker was created.
    pub delete_marker: bool,
    /// Version ID of created delete marker.
    pub delete_marker_version_id: Option<String>,
}

/// Represents an error when deleting an object.
#[derive(Debug)]
pub struct DeleteError {
    /// Object key that failed to delete.
    pub key: String,
    /// Version ID that failed to delete (if specified).
    pub version_id: Option<String>,
    /// S3 error code (e.g., "NoSuchVersion", "AccessDenied").
    pub code: String,
    /// Human-readable error message.
    pub message: String,
}

/// Result of a DeleteObjects operation.
#[derive(Debug)]
pub struct DeleteObjectsResult {
    /// Successfully deleted objects.
    pub deleted: Vec<DeletedObject>,
    /// Errors encountered during deletion.
    pub errors: Vec<DeleteError>,
}

/// Creates a new bucket.
///
/// S3 API: PUT /{bucket}
///
/// # Returns
///
/// - 200 OK if bucket created successfully
/// - 409 Conflict if bucket already exists
/// - 501 Not Implemented for Object Lock in cluster mode, with no bucket created
pub async fn create_bucket(
    State(state): State<AppState>,
    Path(bucket): Path<String>,
    headers: HeaderMap,
) -> impl IntoResponse {
    info!("CreateBucket: {}", bucket);

    // Validate bucket name
    if let Err(e) = validate_bucket_name(&bucket) {
        return e.into_response();
    }

    // Check if Object Lock is requested via header
    let object_lock_enabled = headers
        .get("x-amz-bucket-object-lock-enabled")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    // Refused before the marker is written: a client asking for Object Lock
    // gets no bucket that would not keep it.
    if object_lock_enabled {
        if let Some(resp) = super::cluster_unsupported::refuse_in_cluster(
            &state,
            super::cluster_unsupported::OBJECT_LOCK_UNSUPPORTED,
        ) {
            return resp;
        }
    }

    if let Err(e) = create_bucket_marker(&state, &bucket).await {
        return bucket_change_error_response(e);
    }

    // If Object Lock was requested, versioning and the lock configuration
    // follow the marker. These writes are not atomic with it: if one fails,
    // the bucket exists without them, the client gets the error and can retry
    // the configuration, as S3's eventual consistency for bucket configuration
    // allows.
    if object_lock_enabled {
        info!(
            "Enabling Object Lock (with versioning) on bucket: {}",
            bucket
        );
        let lock_xml = object_lock_to_xml(&ObjectLockConfiguration {
            object_lock_enabled: true,
            default_retention: None,
        });
        let configs = [
            (
                format!("__s4_bucket_versioning_{}", bucket),
                b"Enabled".to_vec(),
                "text/plain",
            ),
            (
                format!("__s4_bucket_object_lock_{}", bucket),
                lock_xml.into_bytes(),
                "application/xml",
            ),
        ];
        let empty_meta = std::collections::HashMap::new();
        for (key, value, content_type) in &configs {
            if let Some(ref write_coord) = state.write_coordinator {
                if let Err(e) =
                    write_coord.write("__system__", key, value, content_type, &empty_meta).await
                {
                    error!("Failed to replicate {}: {:?}", key, e);
                    return super::cluster_error_to_response(&e);
                }
            } else {
                let storage = state.storage.read().await;
                if let Err(e) =
                    storage.put_object("__system__", key, value, content_type, &empty_meta).await
                {
                    error!("Failed to write {}: {:?}", key, e);
                    return S3Error::InternalError("Failed to enable Object Lock".to_string())
                        .into_response();
                }
            }
        }
        info!("Object Lock enabled on bucket: {}", bucket);
    }

    info!("Bucket created: {}", bucket);

    // S3 CreateBucket returns empty body with Location header
    Response::builder()
        .status(StatusCode::OK)
        .header(header::LOCATION, format!("/{}", bucket))
        .body(Body::empty())
        .unwrap()
}

/// Why a bucket was not created or deleted. The S3 and admin routes share
/// [`create_bucket_marker`] and [`delete_bucket_and_contents`], so either
/// route creates and deletes a bucket the same way, in either mode.
#[derive(Debug)]
pub(crate) enum BucketChangeError {
    /// The bucket already exists.
    AlreadyExists,
    /// There is no such bucket.
    NotFound,
    /// The bucket holds objects, and they were not to be deleted.
    NotEmpty,
    /// A quorum operation failed.
    Cluster(ClusterError),
    /// Too few replicas answered to delete one of the bucket's objects.
    Unavailable(String),
    /// Local storage, or an object delete, failed.
    Storage(String),
    /// Typed local failure retained until the final S3/admin response.
    Local(s4_core::StorageError),
}

/// The S3 response for a bucket that was not created or deleted.
fn bucket_change_error_response(error: BucketChangeError) -> Response {
    match error {
        BucketChangeError::AlreadyExists => S3Error::BucketAlreadyExists.into_response(),
        BucketChangeError::NotFound => S3Error::NoSuchBucket.into_response(),
        BucketChangeError::NotEmpty => S3Error::BucketNotEmpty.into_response(),
        BucketChangeError::Cluster(e) => super::cluster_error_to_response(&e),
        BucketChangeError::Unavailable(message) => {
            (StatusCode::SERVICE_UNAVAILABLE, message).into_response()
        }
        BucketChangeError::Storage(message) => S3Error::InternalError(message).into_response(),
        BucketChangeError::Local(error) => super::storage_error_to_response(&error),
    }
}

/// Creates a bucket by writing its marker: in cluster mode through the write
/// quorum, after a read quorum found none, so that every node sees the bucket
/// at once; in local storage otherwise.
pub(crate) async fn create_bucket_marker(
    state: &AppState,
    bucket: &str,
) -> Result<(), BucketChangeError> {
    let marker_key = super::bucket_marker_key(bucket);
    let mut bucket_meta = std::collections::HashMap::new();
    bucket_meta.insert(
        s4_core::types::S4_STORAGE_CLASS_METADATA_KEY.to_string(),
        state.default_bucket_storage_class.as_metadata_value().to_string(),
    );

    if let Some(ref write_coord) = state.write_coordinator {
        if let Some(ref read_coord) = state.read_coordinator {
            // One round: the marker and the configurations are read side by side.
            let (marker, configurations) = tokio::join!(
                read_coord.head("__system__", &marker_key),
                pass_configurations_of_earlier_buckets(read_coord, bucket)
            );
            match marker {
                Ok(_) => return Err(BucketChangeError::AlreadyExists),
                Err(ClusterError::ObjectNotFound { .. }) => {}
                Err(e) => {
                    error!("Cluster head check for bucket marker failed: {:?}", e);
                    return Err(BucketChangeError::Cluster(e));
                }
            }
            configurations?;
        }
        let written = write_coord
            .write(
                "__system__",
                &marker_key,
                b"1",
                "application/octet-stream",
                &bucket_meta,
            )
            .await
            .map(|_| ())
            .map_err(|e| {
                error!("Failed to replicate bucket marker: {:?}", e);
                BucketChangeError::Cluster(e)
            });
        // The kept usage of the pool no longer lists every bucket.
        state.usage_cache.invalidate().await;
        return written;
    }

    let storage = state.storage.read().await;
    if storage.head_object("__system__", &marker_key).await.is_ok() {
        return Err(BucketChangeError::AlreadyExists);
    }
    storage
        .put_object(
            "__system__",
            &marker_key,
            b"1",
            "application/octet-stream",
            &bucket_meta,
        )
        .await
        .map(|_| ())
        .map_err(|e| {
            error!("Failed to create bucket marker: {:?}", e);
            BucketChangeError::Local(e)
        })
}

/// Reads the bucket's configuration keys through read quorums before its
/// marker is written, so that this node's clock passes every version of them
/// and the marker comes out newer than any configuration an earlier bucket of
/// the same name left behind: a configuration written after that bucket's
/// DeleteBucket, by a request that checked the bucket before it, possibly
/// through a node whose clock runs ahead of this one. Such a configuration
/// then reads as not set (`read_bucket_config`), and the new bucket starts
/// without it. Read side by side with the marker: the clock moves past
/// whatever the reads return before the marker is written. A configuration
/// an earlier release stored without an HLC is ordered by its wall clock
/// alone, with a tolerance ([`s4_cluster::config_of_generation`]).
async fn pass_configurations_of_earlier_buckets(
    read_coord: &s4_cluster::QuorumReadCoordinator,
    bucket: &str,
) -> Result<(), BucketChangeError> {
    let [cors, versioning, lifecycle, policy, object_lock, encryption] =
        super::bucket_config_keys(bucket);
    let (cors, versioning, lifecycle, policy, object_lock, encryption) = tokio::join!(
        read_coord.head("__system__", &cors),
        read_coord.head("__system__", &versioning),
        read_coord.head("__system__", &lifecycle),
        read_coord.head("__system__", &policy),
        read_coord.head("__system__", &object_lock),
        read_coord.head("__system__", &encryption)
    );
    for result in [cors, versioning, lifecycle, policy, object_lock, encryption] {
        match result {
            Ok(_) | Err(ClusterError::ObjectNotFound { .. }) => {}
            Err(e) => {
                error!("Cluster read of a configuration of bucket {bucket} failed: {e:?}");
                return Err(BucketChangeError::Cluster(e));
            }
        }
    }
    Ok(())
}

/// Deletes a bucket: with `force` its objects first, otherwise only while it
/// holds none; then its marker and its configuration. In cluster mode every
/// step goes through the quorums, objects as DeleteObject deletes them, so
/// that no node keeps what the others deleted; in local storage otherwise.
///
/// The marker goes before the configuration: a bucket whose configuration
/// could not all be deleted is gone anyway, whereas the other order could
/// leave a bucket that lost its policy and lifecycle.
pub(crate) async fn delete_bucket_and_contents(
    state: &AppState,
    bucket: &str,
    force: bool,
) -> Result<(), BucketChangeError> {
    let marker_key = super::bucket_marker_key(bucket);

    if let Some(write_coord) = state.write_coordinator.clone() {
        if let Some(ref read_coord) = state.read_coordinator {
            match read_coord.head("__system__", &marker_key).await {
                Ok(_) => {}
                Err(ClusterError::ObjectNotFound { .. }) => {
                    return Err(BucketChangeError::NotFound)
                }
                Err(e) => return Err(BucketChangeError::Cluster(e)),
            }
        }
        if let Some(ref list_coord) = state.list_coordinator {
            if force {
                delete_all_objects_in_cluster(state, &write_coord, list_coord, bucket).await?;
            } else {
                match list_coord.list_up_to(bucket, "", 1).await {
                    Ok(entries) if !entries.is_empty() => return Err(BucketChangeError::NotEmpty),
                    Ok(_) => {}
                    Err(e) => {
                        error!("Failed to check bucket emptiness: {:?}", e);
                        return Err(BucketChangeError::Cluster(e));
                    }
                }
            }
        }
        if let Err(e) = write_coord.delete("__system__", &marker_key).await {
            error!("Failed to replicate bucket marker deletion: {:?}", e);
            return Err(BucketChangeError::Cluster(e));
        }
        for key in &super::bucket_config_keys(bucket) {
            if let Err(e) = write_coord.delete("__system__", key).await {
                warn!(
                    "Bucket {} deleted, its configuration {} not: {:?}",
                    bucket, key, e
                );
            }
        }
        // The kept usage of the pool still lists the bucket.
        state.usage_cache.invalidate().await;
        return Ok(());
    }

    let storage = state.storage.read().await;
    if storage.head_object("__system__", &marker_key).await.is_err() {
        return Err(BucketChangeError::NotFound);
    }
    // A failed listing must not be read as "nothing left": that would drop
    // the bucket marker while its objects are still stored.
    let listing_failed = |e: s4_core::StorageError| BucketChangeError::Local(e);
    if force {
        loop {
            let objects = storage.list_objects(bucket, "", 1000).await.map_err(listing_failed)?;
            if objects.is_empty() {
                break;
            }
            for (key, _) in &objects {
                storage.delete_object(bucket, key).await.map_err(|e| {
                    error!(
                        "Failed to delete object {} during force delete: {:?}",
                        key, e
                    );
                    BucketChangeError::Local(e)
                })?;
            }
        }
    } else if !storage.list_objects(bucket, "", 1).await.map_err(listing_failed)?.is_empty() {
        return Err(BucketChangeError::NotEmpty);
    }
    storage.delete_object("__system__", &marker_key).await.map_err(|e| {
        error!("Failed to delete bucket marker: {:?}", e);
        BucketChangeError::Local(e)
    })?;
    for key in &super::bucket_config_keys(bucket) {
        let _ = storage.delete_object("__system__", key).await;
    }
    Ok(())
}

/// Deletes every object of a bucket through the write quorum, page by page.
///
/// A pass follows the listing's continuation tokens to the end of the bucket:
/// the tombstones the deletes leave are skipped by the listing, and starting
/// each page from the first key would scan them again every time. Passes
/// repeat until one finds nothing, which catches an object written behind a
/// pass. A key listed again after it was deleted is not deleted twice; a pass
/// made only of such keys stops the deletion rather than loop.
async fn delete_all_objects_in_cluster(
    state: &AppState,
    write_coord: &s4_cluster::QuorumWriteCoordinator,
    list_coord: &s4_cluster::DistributedListCoordinator,
    bucket: &str,
) -> Result<(), BucketChangeError> {
    let mut deleted = std::collections::HashSet::new();
    loop {
        let mut listed_any = false;
        let mut progressed = false;
        let mut after: Option<String> = None;
        loop {
            let page = list_coord.list(bucket, "", 1000, after.as_deref()).await.map_err(|e| {
                error!(
                    "Failed to list objects of {} to delete them: {:?}",
                    bucket, e
                );
                BucketChangeError::Cluster(e)
            })?;
            for entry in &page.entries {
                listed_any = true;
                if !deleted.insert(entry.key.clone()) {
                    continue;
                }
                progressed = true;
                if let Err(response) =
                    super::object::delete_object_in_cluster(state, write_coord, bucket, &entry.key)
                        .await
                {
                    let message = format!(
                        "Failed to delete object {} of {}: {}",
                        entry.key,
                        bucket,
                        response.status()
                    );
                    error!("{}", message);
                    return Err(if response.status() == StatusCode::SERVICE_UNAVAILABLE {
                        BucketChangeError::Unavailable(message)
                    } else {
                        BucketChangeError::Storage(message)
                    });
                }
            }
            match page.next_continuation_token {
                Some(token) if page.is_truncated => after = Some(token),
                _ => break,
            }
        }
        if !listed_any {
            return Ok(());
        }
        if !progressed {
            return Err(BucketChangeError::Storage(format!(
                "Objects of {bucket} are still listed after they were deleted; retry once the \
                 replicas agree"
            )));
        }
    }
}

/// Deletes a bucket.
///
/// S3 API: DELETE /{bucket}
///
/// # Returns
///
/// - 204 No Content if bucket deleted successfully
/// - 404 Not Found if bucket doesn't exist
/// - 409 Conflict if bucket is not empty
pub async fn delete_bucket(
    State(state): State<AppState>,
    Path(bucket): Path<String>,
) -> impl IntoResponse {
    info!("DeleteBucket: {}", bucket);

    if let Err(e) = delete_bucket_and_contents(&state, &bucket, false).await {
        return bucket_change_error_response(e);
    }
    info!("Bucket deleted: {}", bucket);

    StatusCode::NO_CONTENT.into_response()
}

/// Lists all buckets.
///
/// S3 API: GET /
///
/// # Returns
///
/// XML response with list of buckets.
pub async fn list_buckets(State(state): State<AppState>) -> impl IntoResponse {
    debug!("ListBuckets");

    let buckets: Vec<String> = if let Some(ref list_coord) = state.list_coordinator {
        // Cluster mode: distributed list of bucket markers across all nodes
        match list_coord
            .list_up_to("__system__", s4_core::types::BUCKET_MARKER_KEY_PREFIX, 1000)
            .await
        {
            Ok(entries) => {
                let mut names: Vec<String> = entries
                    .iter()
                    .filter_map(|e| {
                        e.key
                            .strip_prefix(s4_core::types::BUCKET_MARKER_KEY_PREFIX)
                            .map(String::from)
                    })
                    .collect();
                // Deduplicate — scatter-gather may return the same marker from multiple nodes
                names.sort();
                names.dedup();
                names
            }
            Err(e) => {
                error!("Failed to list buckets (cluster): {:?}", e);
                return super::cluster_error_to_response(&e);
            }
        }
    } else {
        // Standalone mode: local storage
        let storage = state.storage.read().await;
        let markers = storage
            .list_objects("__system__", s4_core::types::BUCKET_MARKER_KEY_PREFIX, 1000)
            .await;
        match markers {
            Ok(list) => list
                .into_iter()
                .filter_map(|(key, _)| {
                    key.strip_prefix(s4_core::types::BUCKET_MARKER_KEY_PREFIX)
                        .map(|s| s.to_string())
                })
                .collect(),
            Err(e) => {
                error!("Failed to list buckets: {:?}", e);
                Vec::new()
            }
        }
    };

    let xml_response = xml::list_buckets_response(&buckets);

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(xml_response))
        .unwrap()
}

/// Checks if a bucket exists.
///
/// S3 API: HEAD /{bucket}
///
/// # Returns
///
/// - 200 OK if bucket exists
/// - 404 Not Found if bucket doesn't exist
pub async fn head_bucket(
    State(state): State<AppState>,
    Path(bucket): Path<String>,
) -> impl IntoResponse {
    debug!("HeadBucket: {}", bucket);

    let bucket_marker_key = format!("__s4_bucket_marker_{}", bucket);

    // Cluster mode: quorum-consistent existence check
    if let Some(ref read_coord) = state.read_coordinator {
        return match read_coord.head("__system__", &bucket_marker_key).await {
            Ok(_) => StatusCode::OK.into_response(),
            Err(ClusterError::ObjectNotFound { .. }) => S3Error::NoSuchBucket.into_response(),
            Err(e) => super::cluster_error_to_response(&e),
        };
    }

    // Standalone mode: local check
    let storage = state.storage.read().await;
    if storage.head_object("__system__", &bucket_marker_key).await.is_ok() {
        StatusCode::OK.into_response()
    } else {
        S3Error::NoSuchBucket.into_response()
    }
}

/// Lists objects in a bucket.
///
/// S3 API: GET /{bucket}
///
/// # Returns
///
/// XML response with list of objects.
pub async fn list_objects(
    State(state): State<AppState>,
    Path(bucket): Path<String>,
    Query(params): Query<ListObjectsQuery>,
) -> impl IntoResponse {
    debug!("ListObjects: bucket={}, params={:?}", bucket, params);

    let prefix = params.prefix.clone().unwrap_or_default();
    let max_keys = match &params.max_keys {
        Some(s) => match s.parse::<isize>() {
            Ok(n) if n >= 0 => (n as usize).min(1000),
            _ => {
                return S3Error::InvalidArgument(
                    "Argument max-keys must be an integer between 0 and 2147483647".to_string(),
                )
                .into_response()
            }
        },
        None => 1000,
    };

    let is_v2 = params.list_type.as_deref() == Some("2");
    let start_after = if is_v2 {
        params.continuation_token.as_deref().or(params.start_after.as_deref())
    } else {
        params.marker.as_deref()
    };

    // Cluster mode: use distributed list coordinator
    if let Some(ref list_coord) = state.list_coordinator {
        if let Some(resp) = super::check_bucket_cluster(&state, &bucket).await {
            return resp;
        }
        match list_coord.list(&bucket, &prefix, max_keys, start_after).await {
            Ok(result) => {
                // Convert DistributedListResult entries to (key, IndexRecord) for XML rendering
                let objects: Vec<(String, s4_core::types::metadata::IndexRecord)> = result
                    .entries
                    .iter()
                    .map(|entry| {
                        let record = s4_core::types::metadata::IndexRecord {
                            file_id: 0,
                            offset: 0,
                            size: entry.size,
                            etag: entry.etag.clone(),
                            content_type: entry.content_type.clone(),
                            metadata: std::collections::HashMap::new(),
                            content_hash: [0u8; 32],
                            created_at: entry.hlc.wall_time * 1_000_000, // millis → nanos
                            modified_at: entry.hlc.wall_time * 1_000_000, // millis → nanos
                            version_id: entry.version_id.clone(),
                            is_delete_marker: false,
                            retention_mode: None,
                            retain_until_timestamp: None,
                            legal_hold: false,
                            layout: None,
                            pool_id: 0,
                            hlc_timestamp: entry.hlc.wall_time,
                            hlc_logical: entry.hlc.logical,
                            origin_node_id: entry.hlc.node_id,
                            operation_id: 0,
                        };
                        (entry.key.clone(), record)
                    })
                    .collect();

                // TODO: cluster mode does not yet support delimiter/CommonPrefixes
                let empty_prefixes: Vec<String> = Vec::new();
                let xml_response = if is_v2 {
                    xml::list_objects_v2_response(
                        &bucket,
                        &prefix,
                        params.delimiter.as_deref(),
                        max_keys,
                        result.is_truncated,
                        &objects,
                        params.continuation_token.as_deref(),
                        result.next_continuation_token.as_deref(),
                        &empty_prefixes,
                    )
                } else {
                    xml::list_objects_response(
                        &bucket,
                        &prefix,
                        params.delimiter.as_deref(),
                        params.marker.as_deref(),
                        result.next_continuation_token.as_deref(),
                        max_keys,
                        result.is_truncated,
                        &objects,
                        &empty_prefixes,
                    )
                };

                if result.nodes_responded < result.nodes_queried {
                    warn!(
                        "ListObjects: {}/{} nodes responded for bucket={}",
                        result.nodes_responded, result.nodes_queried, bucket
                    );
                }

                return Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/xml")
                    .body(Body::from(xml_response))
                    .unwrap();
            }
            Err(s4_cluster::ClusterError::Placement(msg)) if msg.contains("no pool") => {
                return S3Error::NoSuchBucket.into_response();
            }
            Err(e) => {
                error!("Distributed list failed: {:?}", e);
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("Cluster error: {}", e),
                )
                    .into_response();
            }
        }
    }

    // Standalone mode: local storage
    let storage = state.storage.read().await;

    // Check if bucket exists (standalone path — cluster mode returned above)
    if let Some(resp) = super::check_bucket_standalone(&state, &*storage, &bucket).await {
        return resp;
    }

    // Filter out empty delimiter — empty string matches at every position via str::find("")
    let delimiter = params.delimiter.as_deref().filter(|d| !d.is_empty());

    let objects: Vec<(String, s4_core::IndexRecord)>;
    let mut common_prefixes: Vec<String> = Vec::new();
    let is_truncated: bool;
    let next_marker: Option<String>;

    if let Some(delim) = delimiter {
        // When delimiter is present, we must scan enough objects to collect max_keys
        // unique entries (CommonPrefixes + Contents). Many objects may collapse into
        // a single CommonPrefix, so we fetch in batches.
        let mut cp_set = std::collections::BTreeSet::new();
        let mut contents: Vec<(String, s4_core::IndexRecord)> = Vec::new();
        // Track seen content keys to avoid duplicates across batches
        // (version-stripped keys from different batches can produce the same clean key)
        let mut seen_content_keys = std::collections::HashSet::<String>::new();
        // Use raw storage key as cursor to avoid infinite loop:
        // stripped keys (without version IDs) sort before their raw counterparts,
        // so list_objects_after with a stripped key would re-fetch the same objects.
        let mut cursor: Option<String> = start_after.map(|s| s.to_string());
        let batch_size = 1000usize;
        let max_scan = 100_000usize; // DoS protection: cap total objects scanned
        let mut total_scanned = 0usize;
        let mut found_truncated = false;

        loop {
            let batch = if let Some(ref after_key) = cursor {
                match storage.list_objects_after(&bucket, &prefix, after_key, batch_size).await {
                    Ok(list) => list,
                    Err(e) => {
                        error!("Failed to list objects: {:?}", e);
                        return S3Error::InternalError("Failed to list objects".to_string())
                            .into_response();
                    }
                }
            } else {
                match storage.list_objects(&bucket, &prefix, batch_size).await {
                    Ok(list) => list,
                    Err(e) => {
                        error!("Failed to list objects: {:?}", e);
                        return S3Error::InternalError("Failed to list objects".to_string())
                            .into_response();
                    }
                }
            };

            let batch_len = batch.len();

            // Update cursor with last raw key (before version stripping) for correct pagination
            if let Some((raw_key, _)) = batch.last() {
                cursor = Some(raw_key.clone());
            }

            let batch = strip_version_ids_from_keys(batch);
            total_scanned += batch_len;

            for (key, record) in batch {
                // Safe prefix check: skip keys that don't start with prefix
                // (avoids panic from direct slice indexing)
                if !key.starts_with(&prefix) {
                    continue;
                }
                let after_prefix = &key[prefix.len()..];
                if let Some(pos) = after_prefix.find(delim) {
                    let cp = format!("{}{}", prefix, &after_prefix[..pos + delim.len()]);
                    cp_set.insert(cp);
                } else if seen_content_keys.insert(key.clone()) {
                    contents.push((key, record));
                }

                let total = cp_set.len() + contents.len();
                if total > max_keys {
                    found_truncated = true;
                    // Trim contents if we overshot (CommonPrefixes can't be trimmed)
                    while cp_set.len() + contents.len() > max_keys {
                        if contents.pop().is_none() {
                            break; // cp_set alone exceeds max_keys; S3 allows this
                        }
                    }
                    break;
                }
            }

            if found_truncated {
                break;
            }

            // No more objects in storage
            if batch_len < batch_size {
                break;
            }

            // DoS protection: stop scanning after max_scan objects
            if total_scanned >= max_scan {
                found_truncated = true;
                break;
            }
        }

        is_truncated = found_truncated;
        objects = contents;
        common_prefixes = cp_set.into_iter().collect();
        // When truncated, if the cursor falls within a common prefix range,
        // advance it past all keys in that range. Otherwise, the next page
        // would re-discover keys in the same prefix and emit duplicate prefixes.
        // We append U+10FFFF (max Unicode codepoint) to the common prefix,
        // which in UTF-8 byte ordering sorts after all practical keys within
        // that prefix range, while still sorting before keys outside the range
        // (e.g., "openclawbot-2/\u{10FFFF}" < "openclawbot-20").
        next_marker = if is_truncated {
            if let Some(ref cursor_val) = cursor {
                let mut advanced = false;
                for cp in &common_prefixes {
                    if cursor_val.starts_with(cp.as_str()) {
                        cursor = Some(format!("{}\u{10FFFF}", cp));
                        advanced = true;
                        break;
                    }
                }
                if !advanced {
                    // Cursor is not within a common prefix range; use as-is
                }
            }
            cursor
        } else {
            None
        };
    } else {
        // No delimiter — simple flat listing
        let fetch_limit = max_keys + 1;
        let raw = if let Some(start_after_key) = start_after {
            match storage.list_objects_after(&bucket, &prefix, start_after_key, fetch_limit).await {
                Ok(list) => list,
                Err(e) => {
                    error!("Failed to list objects: {:?}", e);
                    return S3Error::InternalError("Failed to list objects".to_string())
                        .into_response();
                }
            }
        } else {
            match storage.list_objects(&bucket, &prefix, fetch_limit).await {
                Ok(list) => list,
                Err(e) => {
                    error!("Failed to list objects: {:?}", e);
                    return S3Error::InternalError("Failed to list objects".to_string())
                        .into_response();
                }
            }
        };

        is_truncated = raw.len() > max_keys;
        let mut raw = raw;
        if raw.len() > max_keys {
            raw.truncate(max_keys);
        }
        objects = strip_version_ids_from_keys(raw);
        next_marker = if is_truncated {
            objects.last().map(|(k, _)| k.clone())
        } else {
            None
        };
    }

    let xml_response = if is_v2 {
        xml::list_objects_v2_response(
            &bucket,
            &prefix,
            delimiter,
            max_keys,
            is_truncated,
            &objects,
            params.continuation_token.as_deref(),
            next_marker.as_deref(),
            &common_prefixes,
        )
    } else {
        xml::list_objects_response(
            &bucket,
            &prefix,
            delimiter,
            params.marker.as_deref(),
            next_marker.as_deref(),
            max_keys,
            is_truncated,
            &objects,
            &common_prefixes,
        )
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(xml_response))
        .unwrap()
}

/// Lists all versions of objects in a bucket.
///
/// S3 API: GET /{bucket}?versions
///
/// # Query Parameters
///
/// - `prefix`: Limits the response to keys that begin with the specified prefix
/// - `delimiter`: A character you use to group keys
/// - `max-keys`: Sets the maximum number of keys returned (default: 1000)
/// - `key-marker`: Specifies the key to start with when listing
/// - `version-id-marker`: Specifies the object version to start with (requires key-marker)
///
/// # Returns
///
/// XML response with list of object versions and delete markers.
pub async fn list_object_versions(
    State(state): State<AppState>,
    Path(bucket): Path<String>,
    Query(params): Query<ListObjectVersionsQuery>,
) -> impl IntoResponse {
    debug!("ListObjectVersions: bucket={}, params={:?}", bucket, params);

    // Validate: version-id-marker requires key-marker
    if params.version_id_marker.is_some() && params.key_marker.is_none() {
        return S3Error::InvalidArgument(
            "A version-id marker cannot be specified without a key marker.".to_string(),
        )
        .into_response();
    }

    // Validate encoding-type
    if let Some(ref encoding_type) = params.encoding_type {
        if !encoding_type.is_empty() && encoding_type != "url" {
            return S3Error::InvalidArgument(format!(
                "Invalid Encoding Method specified in Request: {}",
                encoding_type
            ))
            .into_response();
        }
    }

    if let Some(resp) = super::check_bucket_cluster(&state, &bucket).await {
        return resp;
    }
    let storage = state.storage.read().await;

    // Check if bucket exists (standalone; cluster mode checked above)
    if let Some(resp) = super::check_bucket_standalone(&state, &*storage, &bucket).await {
        return resp;
    }

    let prefix = params.prefix.unwrap_or_default();
    let max_keys = match &params.max_keys {
        Some(s) => match s.parse::<isize>() {
            Ok(n) if n >= 0 => (n as usize).min(1000),
            _ => {
                return S3Error::InvalidArgument(
                    "Argument max-keys must be an integer between 0 and 2147483647".to_string(),
                )
                .into_response()
            }
        },
        None => 1000,
    };

    // List object versions
    let mut result = match storage
        .list_object_versions(
            &bucket,
            &prefix,
            params.key_marker.as_deref(),
            params.version_id_marker.as_deref(),
            max_keys,
        )
        .await
    {
        Ok(r) => r,
        Err(e) => {
            error!("Failed to list object versions: {:?}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to list object versions",
            )
                .into_response();
        }
    };

    // Apply delimiter filtering: group keys into common prefixes
    let delimiter = params.delimiter.as_deref();
    if let Some(delim) = delimiter {
        let mut common_prefixes = std::collections::BTreeSet::new();

        result.versions.retain(|v| {
            let after_prefix = &v.key[prefix.len()..];
            if let Some(pos) = after_prefix.find(delim) {
                let cp = format!("{}{}", prefix, &after_prefix[..pos + delim.len()]);
                common_prefixes.insert(cp);
                false
            } else {
                true
            }
        });

        result.delete_markers.retain(|dm| {
            let after_prefix = &dm.key[prefix.len()..];
            if let Some(pos) = after_prefix.find(delim) {
                let cp = format!("{}{}", prefix, &after_prefix[..pos + delim.len()]);
                common_prefixes.insert(cp);
                false
            } else {
                true
            }
        });

        result.common_prefixes = common_prefixes.into_iter().collect();
    }

    let xml_response =
        xml::list_object_versions_response(&bucket, &prefix, delimiter, max_keys, &result);

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(xml_response))
        .unwrap()
}

/// Deletes multiple objects from a bucket (batch delete).
///
/// S3 API: POST /{bucket}?delete
///
/// # Request Format
///
/// XML body with up to 1000 objects to delete:
/// ```xml
/// <Delete>
///   <Object>
///     <Key>file.txt</Key>
///     <VersionId>optional-version-id</VersionId>
///   </Object>
///   <Quiet>true|false</Quiet>
/// </Delete>
/// ```
///
/// # Returns
///
/// Always returns 200 OK with XML response containing deleted objects and errors.
pub async fn delete_objects(
    State(state): State<AppState>,
    Path(bucket): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    info!("DeleteObjects: bucket={}, body_len={}", bucket, body.len());

    // Validate Content-MD5 if provided
    if let Err(response) = validate_content_md5(&headers, &body) {
        return response;
    }

    // Parse XML
    let xml = String::from_utf8_lossy(&body);
    let request = match parse_delete_objects_xml(&xml) {
        Ok(req) => req,
        Err(e) => return e.into_response(),
    };

    let versioning_status = get_bucket_versioning_status(&state, &bucket).await;
    if let Some(resp) = super::check_bucket_cluster(&state, &bucket).await {
        return resp;
    }

    // Cluster mode: every key through the write quorum, exactly as
    // DeleteObject deletes one. A local delete alone would leave the other
    // replicas holding the object, and a quorum read would bring it back.
    if let Some(write_coord) = state.write_coordinator.clone() {
        let mut result = DeleteObjectsResult {
            deleted: Vec::new(),
            errors: Vec::new(),
        };
        for obj in request.objects {
            if obj.version_id.is_some() {
                result.errors.push(DeleteError {
                    key: obj.key,
                    version_id: obj.version_id,
                    code: "NotImplemented".to_string(),
                    message: "Cluster mode keeps no object versions".to_string(),
                });
                continue;
            }
            match super::object::delete_object_in_cluster(&state, &write_coord, &bucket, &obj.key)
                .await
            {
                Ok(()) => result.deleted.push(DeletedObject {
                    key: obj.key,
                    version_id: None,
                    delete_marker: false,
                    delete_marker_version_id: None,
                }),
                Err(response) => {
                    let (code, message) = if response.status() == StatusCode::SERVICE_UNAVAILABLE {
                        (
                            "ServiceUnavailable",
                            "The delete did not reach a write quorum",
                        )
                    } else if response.status() == StatusCode::INSUFFICIENT_STORAGE {
                        (
                            "InsufficientStorage",
                            "The delete was refused for insufficient disk space",
                        )
                    } else {
                        ("InternalError", "The delete failed")
                    };
                    result.errors.push(DeleteError {
                        key: obj.key,
                        version_id: None,
                        code: code.to_string(),
                        message: message.to_string(),
                    });
                }
            }
        }
        return delete_objects_answer(&result, request.quiet);
    }

    let storage = state.storage.read().await;

    // Check bucket exists (standalone; cluster mode checked above)
    if let Some(resp) = super::check_bucket_standalone(&state, &*storage, &bucket).await {
        return resp;
    }

    let bypass_governance = is_bypass_governance(&headers);

    let mut result = DeleteObjectsResult {
        deleted: Vec::new(),
        errors: Vec::new(),
    };

    // Delete objects sequentially
    for obj in request.objects {
        match delete_single_object(
            &*storage,
            &bucket,
            &obj.key,
            obj.version_id.as_deref(),
            versioning_status,
            bypass_governance,
        )
        .await
        {
            Ok(deleted) => result.deleted.push(deleted),
            Err(error) => result.errors.push(error),
        }
    }

    delete_objects_answer(&result, request.quiet)
}

/// The `200` answer of DeleteObjects. Keys already deleted stay reported as
/// deleted; when some key was refused for a retry (`ServiceUnavailable`: no
/// quorum, or a node whose index is poisoned) the answer says when to retry.
fn delete_objects_answer(result: &DeleteObjectsResult, quiet: bool) -> Response {
    let mut answer = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml");
    if result.errors.iter().any(|error| error.code == "ServiceUnavailable") {
        answer = answer.header(header::RETRY_AFTER, "1");
    }
    answer.body(Body::from(xml::delete_objects_response(result, quiet))).unwrap()
}

/// Deletes a single object within batch delete operation.
async fn delete_single_object(
    storage: &impl StorageEngine,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    versioning_status: s4_core::VersioningStatus,
    bypass_governance: bool,
) -> Result<DeletedObject, DeleteError> {
    // Check Object Lock
    if let Err(lock_error) =
        check_object_locks(storage, bucket, key, version_id, bypass_governance).await
    {
        return Err(DeleteError {
            key: key.to_string(),
            version_id: version_id.map(|s| s.to_string()),
            code: "AccessDenied".to_string(),
            message: lock_error,
        });
    }

    // Delete object
    match storage
        .delete_object_versioned(bucket, key, version_id, versioning_status)
        .await
    {
        Ok(delete_result) => Ok(DeletedObject {
            key: key.to_string(),
            version_id: delete_result.version_id.clone(),
            delete_marker: delete_result.delete_marker,
            delete_marker_version_id: if delete_result.delete_marker {
                delete_result.version_id
            } else {
                None
            },
        }),
        Err(s4_core::StorageError::ObjectNotFound { .. }) => {
            // S3 behavior: Deleting non-existent object is success
            Ok(DeletedObject {
                key: key.to_string(),
                version_id: None,
                delete_marker: false,
                delete_marker_version_id: None,
            })
        }
        Err(s4_core::StorageError::VersionNotFound { .. }) => Err(DeleteError {
            key: key.to_string(),
            version_id: version_id.map(|s| s.to_string()),
            code: "NoSuchVersion".to_string(),
            message: "Version not found".to_string(),
        }),
        Err(e) => {
            super::record_storage_refusal(&e);
            let error = super::storage_error_to_s3(&e);
            Err(DeleteError {
                key: key.to_string(),
                version_id: version_id.map(|s| s.to_string()),
                code: error.code().into(),
                message: error.to_string(),
            })
        }
    }
}

/// Checks Object Lock constraints before deletion.
async fn check_object_locks(
    storage: &impl StorageEngine,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    bypass_governance: bool,
) -> Result<(), String> {
    // Normalize "null" version ID to None (unversioned objects use "null" in ListObjectVersions)
    let version_id = version_id.filter(|v| *v != "null");

    let record = if let Some(vid) = version_id {
        storage.head_object_version(bucket, key, vid).await
    } else {
        storage.head_object(bucket, key).await
    };

    let record = match record {
        Ok(r) => r,
        Err(s4_core::StorageError::ObjectNotFound { .. })
        | Err(s4_core::StorageError::DeleteMarker { .. })
        | Err(s4_core::StorageError::VersionNotFound { .. }) => return Ok(()),
        Err(e) => return Err(format!("Failed to check locks: {}", e)),
    };

    if record.legal_hold {
        return Err("Object has legal hold enabled".to_string());
    }

    if let (Some(mode), Some(retain_until)) = (record.retention_mode, record.retain_until_timestamp)
    {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;

        if now < retain_until {
            // GOVERNANCE mode can be bypassed with the header
            let blocked = match mode {
                RetentionMode::GOVERNANCE => !bypass_governance,
                RetentionMode::COMPLIANCE => true,
            };
            if blocked {
                return Err(format!(
                    "Object retention period active until {}",
                    retain_until
                ));
            }
        }
    }

    Ok(())
}

/// Validates Content-MD5 header against request body.
#[allow(clippy::result_large_err)]
pub fn validate_content_md5(headers: &HeaderMap, body: &[u8]) -> Result<(), Response> {
    if let Some(content_md5) = headers.get("content-md5") {
        let provided = content_md5.to_str().unwrap_or("");
        let digest = md5::compute(body);
        let computed = base64::engine::general_purpose::STANDARD.encode(digest.as_ref());

        if provided != computed {
            return Err(S3Error::BadDigest.into_response());
        }
    }
    Ok(())
}

/// Strips version IDs from object keys and returns only unique keys (latest version).
///
/// S4 stores versioned objects with keys like "key#version_id". For ListObjects,
/// we need to return clean keys without version suffixes and only include each
/// unique key once (representing the latest version).
fn strip_version_ids_from_keys(
    objects: Vec<(String, s4_core::types::IndexRecord)>,
) -> Vec<(String, s4_core::types::IndexRecord)> {
    use std::collections::HashMap;

    // Group all versions by clean key
    let mut grouped: HashMap<String, Vec<(String, s4_core::types::IndexRecord)>> = HashMap::new();

    for (key, record) in objects {
        // Split key at '#' to separate object key from version ID
        let clean_key = if let Some(pos) = key.find('#') {
            key[..pos].to_string()
        } else {
            key.clone()
        };

        grouped.entry(clean_key).or_default().push((key, record));
    }

    // For each group, find the latest version (max modified_at timestamp)
    let mut result = Vec::new();

    for (clean_key, mut versions) in grouped {
        // Sort by modified_at descending (newest first)
        versions.sort_by_key(|(_, record)| std::cmp::Reverse(record.modified_at));

        // Get the latest version (first after sorting)
        if let Some((_, latest_record)) = versions.first() {
            // Skip if latest version is a delete marker
            // (objects with delete markers as latest version are considered "deleted")
            if !latest_record.is_delete_marker {
                result.push((clean_key.clone(), latest_record.clone()));
            }
        }
    }

    // Re-sort by key to restore lexicographic order (HashMap iteration is unordered)
    result.sort_by(|a, b| a.0.cmp(&b.0));

    result
}

/// Validates bucket name according to S3 rules .
///
/// Shared with the admin API so both entry points accept exactly the same names.
pub(crate) fn validate_bucket_name(name: &str) -> Result<(), S3Error> {
    if name.len() < 3 || name.len() > 63 {
        return Err(S3Error::InvalidRequest(
            "Bucket name must be between 3 and 63 characters".to_string(),
        ));
    }

    // Must start with lowercase letter or number
    if !name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
    {
        return Err(S3Error::InvalidRequest(
            "Bucket name must start with a lowercase letter or number".to_string(),
        ));
    }

    // Only lowercase letters, numbers, hyphens, and dots
    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '.')
    {
        return Err(S3Error::InvalidRequest(
            "Bucket name can only contain lowercase letters, numbers, hyphens, and dots"
                .to_string(),
        ));
    }

    // Cannot end with hyphen
    if name.ends_with('-') {
        return Err(S3Error::InvalidRequest(
            "Bucket name cannot end with a hyphen".to_string(),
        ));
    }

    Ok(())
}

/// Parses DeleteObjects request XML.
///
/// Expected format:
/// ```xml
/// <Delete>
///   <Object>
///     <Key>file.txt</Key>
///     <VersionId>optional-version-id</VersionId>
///   </Object>
///   <Quiet>true|false</Quiet>
/// </Delete>
/// ```
fn parse_delete_objects_xml(xml: &str) -> Result<DeleteObjectsRequest, S3Error> {
    use quick_xml::events::Event;
    use quick_xml::Reader;

    let mut reader = Reader::from_str(xml);
    reader.trim_text(true);

    let mut objects = Vec::new();
    let mut quiet = false;
    let mut current_element = String::new();
    let mut current_key: Option<String> = None;
    let mut current_version_id: Option<String> = None;
    let mut in_object = false;
    let mut buf = Vec::new();

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                current_element = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if current_element == "Object" {
                    in_object = true;
                    current_key = None;
                    current_version_id = None;
                }
            }
            Ok(Event::Text(e)) => {
                let text = e.unescape().map_err(|_| S3Error::MalformedXML)?.to_string();

                if in_object {
                    match current_element.as_str() {
                        "Key" => current_key = Some(text),
                        "VersionId" => current_version_id = Some(text),
                        _ => {}
                    }
                } else if current_element == "Quiet" {
                    quiet = text.to_lowercase() == "true";
                }
            }
            Ok(Event::End(e)) => {
                let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if name == "Object" {
                    if let Some(key) = current_key.take() {
                        objects.push(ObjectIdentifier {
                            key,
                            version_id: current_version_id.take(),
                        });
                    }
                    in_object = false;
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(S3Error::MalformedXML),
            _ => {}
        }
        buf.clear();
    }

    if objects.len() > 1000 {
        return Err(S3Error::InvalidRequest(
            "Cannot delete more than 1000 objects".to_string(),
        ));
    }

    if objects.is_empty() {
        return Err(S3Error::MalformedXML);
    }

    Ok(DeleteObjectsRequest { objects, quiet })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_bucket_name() {
        // Valid names
        assert!(validate_bucket_name("my-bucket").is_ok());
        assert!(validate_bucket_name("bucket123").is_ok());
        assert!(validate_bucket_name("123bucket").is_ok());

        // Invalid names
        assert!(validate_bucket_name("ab").is_err()); // Too short
        assert!(validate_bucket_name("My-Bucket").is_err()); // Uppercase
        assert!(validate_bucket_name("bucket_name").is_err()); // Underscore
        assert!(validate_bucket_name("bucket-").is_err()); // Ends with hyphen
    }

    #[test]
    fn test_parse_delete_objects_basic() {
        let xml = r#"<Delete>
  <Object><Key>file1.txt</Key></Object>
  <Object><Key>file2.txt</Key></Object>
  <Quiet>false</Quiet>
</Delete>"#;

        let request = parse_delete_objects_xml(xml).unwrap();
        assert_eq!(request.objects.len(), 2);
        assert_eq!(request.objects[0].key, "file1.txt");
        assert_eq!(request.objects[1].key, "file2.txt");
        assert!(!request.quiet);
    }

    #[test]
    fn test_parse_delete_objects_with_versions() {
        let xml = r#"<Delete>
  <Object>
    <Key>file.txt</Key>
    <VersionId>abc123</VersionId>
  </Object>
</Delete>"#;

        let request = parse_delete_objects_xml(xml).unwrap();
        assert_eq!(request.objects.len(), 1);
        assert_eq!(request.objects[0].key, "file.txt");
        assert_eq!(request.objects[0].version_id, Some("abc123".to_string()));
    }

    #[test]
    fn test_parse_delete_objects_too_many() {
        let mut xml = String::from("<Delete>");
        for i in 0..1001 {
            xml.push_str(&format!("<Object><Key>file{}.txt</Key></Object>", i));
        }
        xml.push_str("</Delete>");

        assert!(parse_delete_objects_xml(&xml).is_err());
    }
}
