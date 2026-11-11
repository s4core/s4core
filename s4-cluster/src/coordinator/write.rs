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

//! Quorum write coordinator.
//!
//! Fans out PUT/DELETE operations to all replicas in parallel, waits for
//! W=2 ACKs (configurable), and stores hints for unreachable replicas.
//!
//! # Single-Node Bypass
//!
//! When there is only one replica (the local node), the coordinator writes
//! directly to the local storage engine without any gRPC overhead.
//!
//! # Write Flow
//!
//! ```text
//! 1. Determine placement (pool + replicas)
//! 2. Generate operation_id (UUID v4) + HLC timestamp
//! 3. Fan out to ALL replicas in parallel:
//!    - Local replica: direct storage engine call
//!    - Remote replicas: gRPC WriteBlobRequest
//! 4. Wait for W responses (tokio::select on FuturesUnordered)
//! 5. If W met: return success + ETag
//! 6. If W not met after timeout: return 503
//! 7. For unreachable replicas: store hint for later delivery
//! ```

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use s4_core::types::{
    composite::{MultipartPartRecord, MultipartUploadSession, MultipartUploadState},
    ObjectLayout, S4_STORAGE_CLASS_METADATA_KEY,
};
use s4_core::{IndexRecord, PutOutcome, StorageEngine};
use sha2::{Digest, Sha256};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tokio_util::io::StreamReader;
use tracing::{debug, error, info, warn};

use crate::cluster_metrics::{observe_quorum, QuorumOperation};
use crate::config::ClusterConfig;
use crate::error::ClusterError;
use crate::hints::{HintEntry, HintedHandoffManager};
use crate::hlc::{HlcTimestamp, HybridClock};
use crate::iam_lease::{IamLeaseKeeper, LeaseFence, Refusal};
use crate::identity::{NodeId, PoolId};
use crate::placement::{PlacementDecision, PlacementRouter, ReplicationClass, WriteRule};
use crate::replica::MultipartReplicaStorage;
use crate::rpc::proto;
use crate::rpc::NodeClient;

const MULTIPART_RPC_CHUNK_SIZE: usize = 1024 * 1024;
const MULTIPART_TRANSFER_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Result of a quorum write operation.
#[derive(Debug, Clone)]
pub struct QuorumWriteResult {
    /// ETag of the written object (from the first successful replica).
    pub etag: String,
    /// Number of replicas that acknowledged the write.
    pub replicas_acked: u8,
    /// Total number of replicas targeted.
    pub replicas_total: u8,
    /// Replica nodes targeted by the placement router.
    pub replica_nodes: Vec<NodeId>,
    /// HLC timestamp assigned to this write.
    pub hlc: HlcTimestamp,
}

/// Result of a quorum delete operation.
#[derive(Debug, Clone)]
pub struct QuorumDeleteResult {
    /// Number of replicas that acknowledged the delete.
    pub replicas_acked: u8,
    /// Total number of replicas targeted.
    pub replicas_total: u8,
    /// Replica nodes targeted by the placement router.
    pub replica_nodes: Vec<NodeId>,
    /// HLC timestamp assigned to this delete.
    pub hlc: HlcTimestamp,
    /// Idempotency ID assigned to this delete.
    pub operation_id: uuid::Uuid,
}

/// Result of a quorum multipart create operation.
#[derive(Debug, Clone)]
pub struct QuorumMultipartCreateResult {
    /// Number of replicas that acknowledged the operation.
    pub replicas_acked: u8,
    /// Total number of replicas targeted.
    pub replicas_total: u8,
}

/// Result of a quorum multipart upload-part operation.
#[derive(Debug, Clone)]
pub struct QuorumMultipartPartResult {
    /// ETag of the uploaded part.
    pub etag: String,
    /// Durable part record from one successful replica.
    pub part_record: MultipartPartRecord,
    /// Number of replicas that acknowledged the operation.
    pub replicas_acked: u8,
    /// Total number of replicas targeted.
    pub replicas_total: u8,
}

/// Result of a quorum multipart ListParts operation.
#[derive(Debug, Clone)]
pub struct QuorumMultipartListPartsResult {
    /// Durable part records selected from a quorum-visible replica.
    pub parts: Vec<MultipartPartRecord>,
    /// Number of replicas that returned upload metadata.
    pub replicas_responded: u8,
    /// Total number of replicas targeted.
    pub replicas_total: u8,
}

/// Result of a quorum multipart complete operation.
#[derive(Debug, Clone)]
pub struct QuorumMultipartCompleteResult {
    /// S3-compatible multipart ETag of the completed object.
    pub s3_etag: String,
    /// Total logical object size.
    pub total_size: u64,
    /// Number of replicas that acknowledged the operation.
    pub replicas_acked: u8,
    /// Total number of replicas targeted.
    pub replicas_total: u8,
    /// Replica nodes targeted by the placement router.
    pub replica_nodes: Vec<NodeId>,
    /// HLC timestamp assigned to the completed object.
    pub hlc: HlcTimestamp,
}

#[derive(Debug, Clone)]
struct MultipartCompletePlan {
    selected_parts: Vec<MultipartPartRecord>,
    s3_etag: String,
    total_size: u64,
    content_type: String,
    metadata: HashMap<String, String>,
    /// The newest version of the key among the replicas inspected.
    newest_key_version: Option<HlcTimestamp>,
}

#[derive(Debug, Clone)]
struct MultipartReplicaInspection {
    node_id: NodeId,
    session: MultipartUploadSession,
    parts: Vec<MultipartPartRecord>,
    /// The HLC of the version the replica holds for the key, if any.
    key_hlc: Option<HlcTimestamp>,
}

/// Timeout configuration for write operations.
#[derive(Debug, Clone)]
pub struct WriteTimeouts {
    /// Maximum time to wait for W replica ACKs.
    pub quorum_timeout: Duration,
    /// Maximum time for a single replica write.
    pub replica_write_timeout: Duration,
}

impl Default for WriteTimeouts {
    fn default() -> Self {
        Self {
            quorum_timeout: Duration::from_secs(60),
            replica_write_timeout: Duration::from_secs(60),
        }
    }
}

/// Quorum write coordinator.
///
/// Orchestrates writes across replicas, ensures quorum, and handles
/// hinted handoff for unreachable nodes.
pub struct QuorumWriteCoordinator {
    local_node_id: NodeId,
    storage: Arc<dyn StorageEngine>,
    multipart_storage: Option<Arc<dyn MultipartReplicaStorage>>,
    rpc_client: Arc<NodeClient>,
    router: Arc<PlacementRouter>,
    clock: Arc<HybridClock>,
    hints: Arc<HintedHandoffManager>,
    timeouts: WriteTimeouts,
    topology_epoch: u64,
    /// This node's grants of the lease of IAM changes: its own replica fences
    /// the writes of the cluster's control state as a remote one does.
    iam_lease: Option<Arc<IamLeaseKeeper>>,
    placement_minimum: crate::placement_fence::PlacementFloor,
    /// Brings the replicas of a growing pool's new generation to an upload
    /// begun before the growth, before a part or the completion needs them.
    uploads: Option<Arc<crate::rebalance::MultipartTransfer>>,
}

impl QuorumWriteCoordinator {
    /// Create a new quorum write coordinator.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        local_node_id: NodeId,
        storage: Arc<dyn StorageEngine>,
        rpc_client: Arc<NodeClient>,
        router: Arc<PlacementRouter>,
        clock: Arc<HybridClock>,
        hints: Arc<HintedHandoffManager>,
        cluster_config: &ClusterConfig,
        timeouts: WriteTimeouts,
    ) -> Self {
        Self {
            local_node_id,
            storage,
            multipart_storage: None,
            rpc_client,
            router,
            clock,
            hints,
            timeouts,
            topology_epoch: cluster_config.epoch,
            iam_lease: None,
            placement_minimum: crate::placement_fence::PlacementFloor::default(),
            uploads: None,
        }
    }

    /// Fence the local replica by the same floor as remote replicas.
    pub fn with_placement_generation(mut self, minimum: u64) -> Self {
        self.placement_minimum = crate::placement_fence::PlacementFloor::new(minimum);
        self
    }

    /// Fence the local replica by `floor`, shared with this node's replica
    /// handlers, as it rises when the pool's move begins.
    pub fn with_placement_floor(mut self, floor: crate::placement_fence::PlacementFloor) -> Self {
        self.placement_minimum = floor;
        self
    }

    fn admit_placement(
        &self,
        decision: &PlacementDecision,
        bucket: &str,
        key: &str,
    ) -> Result<(), ClusterError> {
        crate::placement_fence::check(
            self.placement_minimum.get(),
            decision.placement_generation,
            bucket,
            key,
            false,
            None,
        )
    }

    /// The local replica fencing the writes of the cluster's control state
    /// by `keeper`, as the node's replica handler does for remote ones (plan
    /// CLUSTER-IAM-REPLICATION.md, decision 3).
    pub fn with_iam_lease(mut self, keeper: Arc<IamLeaseKeeper>) -> Self {
        self.iam_lease = Some(keeper);
        self
    }

    /// The keeper the local replica fences class writes by, for a write of
    /// `decision`'s class: `None` for any other class.
    fn lease_keeper(&self, decision: &PlacementDecision) -> Option<Arc<IamLeaseKeeper>> {
        (decision.class == ReplicationClass::ClusterControl)
            .then(|| self.iam_lease.clone())
            .flatten()
    }

    /// Whether the replica `node` of `decision` is sent its writes and deletes
    /// ([`super::takes_class`]).
    fn takes(&self, node: NodeId, decision: &PlacementDecision) -> bool {
        super::takes_class(&self.rpc_client, self.local_node_id, node, decision.class)
    }

    fn full_data_replicas(
        &self,
        decision: &PlacementDecision,
        bucket: &str,
        key: &str,
    ) -> Result<Vec<NodeId>, ClusterError> {
        if self.storage.data_write_kind(bucket, key)
            != s4_core::storage::disk_guard::WriteKind::ClientData
        {
            return Ok(Vec::new());
        }
        let full: Vec<_> = decision
            .replicas
            .iter()
            .copied()
            .filter(|node| {
                self.rpc_client.node_disk_state(*node).is_some_and(|report| report.fresh_full())
            })
            .collect();
        let candidates: Vec<_> =
            decision.replicas.iter().copied().filter(|node| !full.contains(node)).collect();
        if !full.is_empty() && !decision.write_rule.met(&candidates) {
            return Err(ClusterError::InsufficientCapacity(
                "fresh disk announcements leave no possible write quorum".into(),
            ));
        }
        Ok(full)
    }

    /// Attach native multipart storage for cluster-mode multipart quorum writes.
    pub fn with_multipart_storage(mut self, storage: Arc<dyn MultipartReplicaStorage>) -> Self {
        self.multipart_storage = Some(storage);
        self
    }

    /// Hands an upload begun before a pool's growth to the replicas of the new
    /// generation that lack it, before a part or the completion goes to them
    /// (`align_upload`).
    pub fn with_upload_transfer(
        mut self,
        transfer: Arc<crate::rebalance::MultipartTransfer>,
    ) -> Self {
        self.uploads = Some(transfer);
        self
    }

    /// Brings every replica of a growing pool — both generations — that holds
    /// no session of the upload to it, while a write quorum of one of them
    /// holds it: an upload begun before the growth lives on the old owners
    /// only, and the part or the completion about to go out needs the joint
    /// quorum. Without this a new owner answers `NoSuchUpload` to an upload
    /// that exists until the move hands it over. Nothing is sent when the
    /// pool does not grow, or when the upload is closed — the operation then
    /// answers as it would.
    ///
    /// # Errors
    ///
    /// `Unavailable` (503) when the upload could not be handed over now: the
    /// client tries again, and no replica took the operation.
    async fn align_upload(
        &self,
        decision: &PlacementDecision,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<(), ClusterError> {
        if decision.write_rule.requirements().len() < 2 {
            return Ok(());
        }
        let Some(uploads) = &self.uploads else {
            return Ok(());
        };
        match uploads.bring_to(bucket, key, upload_id, None).await {
            crate::rebalance::UploadHandedOver::InStep { .. }
            | crate::rebalance::UploadHandedOver::Gone => Ok(()),
            crate::rebalance::UploadHandedOver::NoRoom(why) => {
                Err(ClusterError::InsufficientCapacity(why))
            }
            crate::rebalance::UploadHandedOver::Failed(why)
            | crate::rebalance::UploadHandedOver::Damaged(why) => {
                Err(ClusterError::Unavailable(format!(
                    "upload {upload_id} could not be handed to the grown pool's new owners yet: \
                     {why}"
                )))
            }
        }
    }

    fn metadata_with_pool_storage_class(
        &self,
        pool_id: PoolId,
        metadata: &HashMap<String, String>,
    ) -> HashMap<String, String> {
        let mut metadata = metadata.clone();
        if let Some(pool) = self.router.pool_config(&pool_id) {
            metadata.insert(
                S4_STORAGE_CLASS_METADATA_KEY.to_string(),
                pool.storage_class.as_metadata_value().to_string(),
            );
        }
        metadata
    }

    /// Execute a quorum write (PUT object).
    ///
    /// Fans out to all replicas, waits for W ACKs, stores hints for
    /// unreachable replicas.
    pub async fn write(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
    ) -> Result<QuorumWriteResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Write,
            self.write_inner(bucket, key, data, content_type, metadata),
        )
        .await
    }

    /// A quorum write of the cluster's control state made under the lease of
    /// IAM changes `fence`: its HLC inside the epoch's window, and every
    /// replica, this node's own too, fencing it by the epoch.
    ///
    /// # Errors
    ///
    /// `Unavailable` when this node's clock is already past the epoch's
    /// ceiling; `QuorumNotMet` when too few replicas took it, fenced or not.
    pub async fn write_fenced(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
        fence: LeaseFence,
    ) -> Result<QuorumWriteResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Write,
            self.write_inner_fenced(bucket, key, data, content_type, metadata, Some(fence)),
        )
        .await
    }

    async fn write_inner(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
    ) -> Result<QuorumWriteResult, ClusterError> {
        self.write_inner_fenced(bucket, key, data, content_type, metadata, None).await
    }

    async fn write_inner_fenced(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
        fence: Option<LeaseFence>,
    ) -> Result<QuorumWriteResult, ClusterError> {
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        let metadata = self.metadata_with_pool_storage_class(decision.pool_id, metadata);
        let replicas = &decision.replicas;

        // Single-node bypass: write directly, no quorum needed
        if replicas.len() == 1 && replicas[0] == self.local_node_id {
            return self.write_single_node(bucket, key, data, content_type, &metadata).await;
        }

        let hlc = self.clock.now();
        check_window(fence.as_ref(), hlc)?;
        let (result, superseded_by) = self
            .write_attempt(
                bucket,
                key,
                data,
                content_type,
                &metadata,
                &decision,
                hlc,
                fence,
            )
            .await?;
        let Some(newer) = superseded_by.filter(|newer| *newer > hlc) else {
            return Ok(result);
        };
        // A replica holds a version newer than this write's HLC: this
        // coordinator's clock is behind the one that issued it. The write
        // goes again above that version (plan ANTI-ENTROPY-PHASE-1-2.md,
        // `AE12-013`); a version newer still was written during this write,
        // and the two are concurrent.
        self.clock.observe(&newer);
        let raised = self.clock.now();
        debug!(%bucket, %key, %hlc, %newer, %raised, "write outranked, raising its HLC");
        check_window(fence.as_ref(), raised)?;
        let (result, still_superseded) = self
            .write_attempt(
                bucket,
                key,
                data,
                content_type,
                &metadata,
                &decision,
                raised,
                fence,
            )
            .await?;
        if let Some(newer) = still_superseded.filter(|newer| *newer > raised) {
            info!(%bucket, %key, %raised, %newer, "write ordered before a concurrent one");
        }
        Ok(result)
    }

    /// One fan-out of a quorum write at `hlc`: the result, and the HLC of the
    /// newest version that outranked the write on a replica that answered,
    /// if any did.
    #[allow(clippy::too_many_arguments)]
    async fn write_attempt(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
        decision: &PlacementDecision,
        hlc: HlcTimestamp,
        fence: Option<LeaseFence>,
    ) -> Result<(QuorumWriteResult, Option<HlcTimestamp>), ClusterError> {
        let full_replicas = self.full_data_replicas(decision, bucket, key)?;
        let replicas = &decision.replicas;
        let operation_id = uuid::Uuid::new_v4().as_u128();
        let content_hash = compute_sha256(data);
        let lease_keeper = self.lease_keeper(decision);

        let replicas_total = replicas.len() as u8;

        // Fan out to ALL replicas in parallel
        let mut handles = Vec::with_capacity(replicas.len());

        for &node_id in replicas {
            if full_replicas.contains(&node_id) {
                let hints = self.hints.clone();
                let hint = HintEntry::written(bucket, key, hlc);
                handles.push(tokio::spawn(async move {
                    let outcome = ReplicaResult::NoRoom {
                        node_id,
                        error: "fresh disk announcement is full".into(),
                    };
                    hint_if_failed(&hints, &outcome, hint);
                    outcome
                }));
                continue;
            }
            if !self.takes(node_id, decision) {
                continue;
            }
            let handle = if node_id == self.local_node_id {
                // Local write: direct storage engine call
                let storage = self.storage.clone();
                let bucket = bucket.to_string();
                let key = key.to_string();
                let data = data.to_vec();
                let content_type = content_type.to_string();
                // Pass HLC via reserved metadata keys — BitcaskStorageEngine
                // extracts them during put_object and stamps the IndexRecord
                // atomically in the same batch (no race with concurrent writes).
                let mut metadata_with_hlc = metadata.clone();
                metadata_with_hlc.insert("_s4_hlc_wall".to_string(), hlc.wall_time.to_string());
                metadata_with_hlc.insert("_s4_hlc_logical".to_string(), hlc.logical.to_string());
                metadata_with_hlc.insert("_s4_hlc_node_id".to_string(), hlc.node_id.to_string());
                metadata_with_hlc.insert("_s4_operation_id".to_string(), operation_id.to_string());
                let timeout_dur = self.timeouts.replica_write_timeout;
                let lease_keeper = lease_keeper.clone();

                tokio::spawn(async move {
                    // Held until the write is in storage: no newer epoch is
                    // granted here before it lands.
                    let _admitted = match admit_local(lease_keeper, fence.as_ref(), hlc).await {
                        Ok(admitted) => admitted,
                        Err(refusal) => return refused_locally(node_id, refusal),
                    };
                    let result = timeout(
                        timeout_dur,
                        storage.put_object_outcome(
                            &bucket,
                            &key,
                            &data,
                            &content_type,
                            &metadata_with_hlc,
                        ),
                    )
                    .await;

                    match result {
                        Ok(Ok(PutOutcome::Stored { etag })) => {
                            ReplicaResult::Success { node_id, etag }
                        }
                        Ok(Ok(PutOutcome::Superseded { by })) => ReplicaResult::Superseded {
                            node_id,
                            by: HlcTimestamp::of_record(&by),
                        },
                        Ok(Err(e)) => ReplicaResult::from_storage_error(node_id, e),
                        Err(_) => ReplicaResult::Failure {
                            node_id,
                            error: "local write timeout".into(),
                        },
                    }
                })
            } else {
                // Remote write: gRPC
                let client = self.rpc_client.clone();
                let request = proto::WriteBlobRequest {
                    verify_content: false,
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    data: data.to_vec(),
                    content_hash: content_hash.to_vec(),
                    content_type: content_type.to_string(),
                    metadata: metadata.clone(),
                    hlc: Some(hlc.to_proto()),
                    version_id: None,
                    coordinator_id: self.local_node_id.to_bytes().to_vec(),
                    operation_id: operation_id.to_be_bytes().to_vec(),
                    topology_epoch: self.topology_epoch,
                    placement_generation: decision.placement_generation,
                    etag: String::new(),
                    bucket_metadata_stage: stage_on_wire(decision),
                    repair_copy: false,
                    iam_lease: fence.map(|fence| fence.to_proto()),
                };
                let timeout_dur = self.timeouts.replica_write_timeout;
                let hints = self.hints.clone();
                let hint = HintEntry::written(bucket, key, hlc);

                tokio::spawn(async move {
                    let result = timeout(timeout_dur, client.send_write(node_id, request)).await;

                    let outcome = match result {
                        Ok(Ok(resp)) if resp.no_room => ReplicaResult::NoRoom {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.success => match &resp.superseded_by {
                            Some(by) => ReplicaResult::Superseded {
                                node_id,
                                by: HlcTimestamp::from_proto(by),
                            },
                            None => ReplicaResult::Success {
                                node_id,
                                etag: String::new(),
                            },
                        },
                        Ok(Ok(resp)) if resp.stage_fenced => ReplicaResult::Fenced {
                            node_id,
                            error: resp.error,
                        },
                        // Behind or ahead of the holder's epoch: a hint brings
                        // the replica to the current state, whatever it is.
                        Ok(Ok(resp)) if resp.lease_fenced => ReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            ReplicaResult::EpochMismatch { node_id }
                        }
                        Ok(Ok(resp)) => ReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Err(e)) => ReplicaResult::from_remote_error(node_id, e),
                        Err(_) => ReplicaResult::Failure {
                            node_id,
                            error: "replica write timeout".into(),
                        },
                    };
                    hint_if_failed(&hints, &outcome, hint);
                    outcome
                })
            };

            let handle = if node_id == self.local_node_id {
                let hints = self.hints.clone();
                let hint = HintEntry::written(bucket, key, hlc);
                tokio::spawn(async move {
                    let outcome = match handle.await {
                        Ok(outcome) => outcome,
                        Err(error) => ReplicaResult::Failure {
                            node_id,
                            error: error.to_string(),
                        },
                    };
                    if outcome.no_room_node().is_some() || outcome.poisoned_node().is_some() {
                        hint_if_failed(&hints, &outcome, hint);
                    }
                    outcome
                })
            } else {
                handle
            };
            handles.push(handle);
        }

        // Wait for W responses with quorum timeout
        let results = self.collect_quorum_results(handles, &decision.write_rule).await?;

        let acked: Vec<_> = results.iter().filter(|r| r.is_success()).collect();
        let acked_nodes: Vec<NodeId> = acked.iter().map(|r| r.node_id()).collect();

        if let Some((needed, achieved)) = decision.write_rule.unmet(&acked_nodes) {
            return Err(rule_failure(
                &decision.write_rule,
                &acked_nodes,
                &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
                needed,
                achieved,
            ));
        }

        // Extract ETag from the first successful response, or compute it as
        // the storage does when no local replica stored the write
        let etag = acked
            .iter()
            .find_map(|r| match r {
                ReplicaResult::Success { etag, .. } if !etag.is_empty() => Some(etag.clone()),
                _ => None,
            })
            .unwrap_or_else(|| format!("{:x}", md5::compute(data)));
        let superseded_by = superseded_by(&results);

        info!(
            bucket = %bucket,
            key = %key,
            acked = acked.len(),
            "quorum write completed"
        );

        Ok((
            QuorumWriteResult {
                etag,
                replicas_acked: acked.len() as u8,
                replicas_total,
                replica_nodes: replicas.to_vec(),
                hlc,
            },
            superseded_by,
        ))
    }

    /// Execute a quorum delete (DELETE object).
    ///
    /// A client's delete: when a replica holds a version newer than the
    /// delete's HLC, this coordinator's clock is behind the one that issued
    /// it, and the delete goes again above that version, once (plan
    /// ANTI-ENTROPY-PHASE-1-2.md, `AE12-013`).
    pub async fn delete(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        observe_quorum(QuorumOperation::Delete, self.delete_raised(bucket, key)).await
    }

    /// Execute a quorum delete that is never raised above a newer version: a
    /// replica that holds one keeps it. For a delete that is not a client's
    /// — the erasure-coding garbage collector removing the replicated copy of
    /// an object deleted earlier, where a newer version is a client's write
    /// made since.
    pub async fn delete_once(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        observe_quorum(QuorumOperation::Delete, async {
            let hlc = self.clock.now();
            Ok(self.delete_with_expected_hlc(bucket, key, None, hlc, None).await?.0)
        })
        .await
    }

    /// Execute a quorum physical purge only if replicas still store the expected HLC.
    pub async fn delete_if_hlc(
        &self,
        bucket: &str,
        key: &str,
        expected_source_hlc: HlcTimestamp,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        observe_quorum(QuorumOperation::Delete, async {
            let hlc = self.clock.now();
            Ok(self
                .delete_with_expected_hlc(bucket, key, Some(expected_source_hlc), hlc, None)
                .await?
                .0)
        })
        .await
    }

    /// A quorum delete of the cluster's control state made under the lease
    /// of IAM changes `fence`, as [`Self::write_fenced`] writes: the
    /// tombstone's HLC inside the epoch's window, every replica fencing it.
    ///
    /// # Errors
    ///
    /// `Unavailable` when this node's clock is already past the epoch's
    /// ceiling; `QuorumNotMet` when too few replicas took it.
    pub async fn delete_fenced(
        &self,
        bucket: &str,
        key: &str,
        fence: LeaseFence,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Delete,
            self.delete_raised_fenced(bucket, key, Some(fence)),
        )
        .await
    }

    async fn delete_raised(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        self.delete_raised_fenced(bucket, key, None).await
    }

    async fn delete_raised_fenced(
        &self,
        bucket: &str,
        key: &str,
        fence: Option<LeaseFence>,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        let hlc = self.clock.now();
        check_window(fence.as_ref(), hlc)?;
        let (result, superseded_by) =
            self.delete_with_expected_hlc(bucket, key, None, hlc, fence).await?;
        let Some(newer) = superseded_by.filter(|newer| *newer > hlc) else {
            return Ok(result);
        };
        self.clock.observe(&newer);
        let raised = self.clock.now();
        debug!(%bucket, %key, %hlc, %newer, %raised, "delete outranked, raising its HLC");
        check_window(fence.as_ref(), raised)?;
        let (result, still_superseded) =
            self.delete_with_expected_hlc(bucket, key, None, raised, fence).await?;
        if let Some(newer) = still_superseded.filter(|newer| *newer > raised) {
            info!(%bucket, %key, %raised, %newer, "delete ordered before a concurrent write");
        }
        Ok(result)
    }

    /// Allocate a coordinator HLC for metadata-only delete commits.
    pub fn next_delete_hlc(&self) -> HlcTimestamp {
        self.clock.now()
    }

    /// One fan-out of a quorum delete at `hlc`: the result, and the HLC of
    /// the newest version that kept a replica from leaving the tombstone, if
    /// any did.
    async fn delete_with_expected_hlc(
        &self,
        bucket: &str,
        key: &str,
        expected_source_hlc: Option<HlcTimestamp>,
        hlc: HlcTimestamp,
        fence: Option<LeaseFence>,
    ) -> Result<(QuorumDeleteResult, Option<HlcTimestamp>), ClusterError> {
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        // A purge of the garbage collector removes a version the pool
        // settled; it is no change of IAM.
        let lease_keeper = if expected_source_hlc.is_none() {
            self.lease_keeper(&decision)
        } else {
            None
        };
        let replicas = &decision.replicas;
        let operation_uuid = uuid::Uuid::new_v4();
        let operation_id = operation_uuid.as_u128();

        // Single-node bypass
        if replicas.len() == 1 && replicas[0] == self.local_node_id {
            if let Some(expected) = expected_source_hlc {
                self.storage
                    .delete_object_if_hlc(
                        bucket,
                        key,
                        expected.wall_time,
                        expected.logical,
                        expected.node_id,
                    )
                    .await
                    .map_err(local_quorum_storage_error)?;
            } else {
                self.storage
                    .delete_object(bucket, key)
                    .await
                    .map_err(local_quorum_storage_error)?;
            }
            return Ok((
                QuorumDeleteResult {
                    replicas_acked: 1,
                    replicas_total: 1,
                    replica_nodes: replicas.clone(),
                    hlc,
                    operation_id: operation_uuid,
                },
                None,
            ));
        }

        let replicas_total = replicas.len() as u8;
        let leaves_tombstone = crate::replica::delete_leaves_tombstone(bucket, key);

        let mut handles = Vec::with_capacity(replicas.len());

        for &node_id in replicas {
            if !self.takes(node_id, &decision) {
                continue;
            }
            let handle = if node_id == self.local_node_id {
                let storage = self.storage.clone();
                let bucket = bucket.to_string();
                let key = key.to_string();
                let timeout_dur = self.timeouts.replica_write_timeout;
                let lease_keeper = lease_keeper.clone();

                tokio::spawn(async move {
                    let _admitted = match admit_local(lease_keeper, fence.as_ref(), hlc).await {
                        Ok(admitted) => admitted,
                        Err(refusal) => return refused_locally(node_id, refusal),
                    };
                    // The local replica takes the delete as a remote one does:
                    // a purge removes its generation, a delete leaves the
                    // tombstone at the delete's HLC where the key keeps one.
                    let result = if let Some(expected) = expected_source_hlc {
                        timeout(
                            timeout_dur,
                            storage.delete_object_if_hlc(
                                &bucket,
                                &key,
                                expected.wall_time,
                                expected.logical,
                                expected.node_id,
                            ),
                        )
                        .await
                        .map(|inner| inner.map(|_| None))
                    } else if leaves_tombstone {
                        timeout(
                            timeout_dur,
                            crate::replica::leave_tombstone(&*storage, &bucket, &key, hlc),
                        )
                        .await
                    } else {
                        timeout(timeout_dur, storage.delete_object(&bucket, &key))
                            .await
                            .map(|inner| inner.map(|()| None))
                    };
                    match result {
                        Ok(Ok(Some(by))) => ReplicaResult::Superseded { node_id, by },
                        Ok(Ok(None)) => ReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                        },
                        Ok(Err(e)) => ReplicaResult::from_storage_error(node_id, e),
                        Err(_) => ReplicaResult::Failure {
                            node_id,
                            error: "local delete timeout".into(),
                        },
                    }
                })
            } else {
                let client = self.rpc_client.clone();
                let request = proto::DeleteBlobRequest {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    hlc: Some(hlc.to_proto()),
                    coordinator_id: self.local_node_id.to_bytes().to_vec(),
                    operation_id: operation_id.to_be_bytes().to_vec(),
                    topology_epoch: self.topology_epoch,
                    placement_generation: decision.placement_generation,
                    version_id: None,
                    expected_source_hlc: expected_source_hlc.map(|hlc| hlc.to_proto()),
                    bucket_metadata_stage: stage_on_wire(&decision),
                    repair_copy: false,
                    iam_lease: fence.map(|fence| fence.to_proto()),
                };
                let timeout_dur = self.timeouts.replica_write_timeout;
                let hints = self.hints.clone();
                let hint = match expected_source_hlc {
                    Some(expected) => HintEntry::purge(bucket, key, hlc, expected),
                    None => HintEntry::deleted(bucket, key, hlc),
                };

                tokio::spawn(async move {
                    let result = timeout(timeout_dur, client.send_delete(node_id, request)).await;
                    let outcome = match result {
                        Ok(Ok(resp)) if resp.no_room => ReplicaResult::NoRoom {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.success => match &resp.superseded_by {
                            Some(by) => ReplicaResult::Superseded {
                                node_id,
                                by: HlcTimestamp::from_proto(by),
                            },
                            None => ReplicaResult::Success {
                                node_id,
                                etag: String::new(),
                            },
                        },
                        Ok(Ok(resp)) if resp.stage_fenced => ReplicaResult::Fenced {
                            node_id,
                            error: resp.error,
                        },
                        // Behind or ahead of the holder's epoch: a hint brings
                        // the replica to the current state, whatever it is.
                        Ok(Ok(resp)) if resp.lease_fenced => ReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            ReplicaResult::EpochMismatch { node_id }
                        }
                        Ok(Ok(resp)) => ReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Err(e)) => ReplicaResult::from_remote_error(node_id, e),
                        Err(_) => ReplicaResult::Failure {
                            node_id,
                            error: "replica delete timeout".into(),
                        },
                    };
                    hint_if_failed(&hints, &outcome, hint);
                    outcome
                })
            };

            let handle = if node_id == self.local_node_id {
                let hints = self.hints.clone();
                let hint = HintEntry::deleted(bucket, key, hlc);
                tokio::spawn(async move {
                    let outcome = match handle.await {
                        Ok(outcome) => outcome,
                        Err(error) => ReplicaResult::Failure {
                            node_id,
                            error: error.to_string(),
                        },
                    };
                    if outcome.no_room_node().is_some() || outcome.poisoned_node().is_some() {
                        hint_if_failed(&hints, &outcome, hint);
                    }
                    outcome
                })
            } else {
                handle
            };
            handles.push(handle);
        }

        let results = self.collect_quorum_results(handles, &decision.write_rule).await?;

        let acked_nodes: Vec<NodeId> =
            results.iter().filter(|r| r.is_success()).map(|r| r.node_id()).collect();
        let acked = acked_nodes.len() as u8;

        if let Some((needed, achieved)) = decision.write_rule.unmet(&acked_nodes) {
            return Err(rule_failure(
                &decision.write_rule,
                &acked_nodes,
                &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
                needed,
                achieved,
            ));
        }

        Ok((
            QuorumDeleteResult {
                replicas_acked: acked,
                replicas_total,
                replica_nodes: replicas.clone(),
                hlc,
                operation_id: operation_uuid,
            },
            superseded_by(&results),
        ))
    }

    /// Release the replicas' local copies of an object, keeping it in the
    /// namespace with an erasure-coded layout.
    ///
    /// This is the cutover step of a hot-to-EC migration. It is a write, not a
    /// delete: the object keeps its size, ETag, metadata and its place in every
    /// listing, and only the bytes move. Deleting instead — which is what this
    /// replaces — left the object readable by key but invisible to anything
    /// that enumerates a bucket, including lifecycle rules.
    ///
    /// Guarded by `expected_source_hlc`, so an object overwritten while the
    /// transcode was in flight is left untouched on every replica.
    ///
    /// A replica that does not ACK keeps its hot copy: nothing is lost and the
    /// object stays listable there, but that node's space is reclaimed later,
    /// by EC reconciliation rather than by a hint.
    pub async fn detach_object_data_if_hlc(
        &self,
        bucket: &str,
        key: &str,
        expected_source_hlc: HlcTimestamp,
        erasure_set_id: u64,
        ec_topology_epoch: u64,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Write,
            self.detach_object_data_if_hlc_inner(
                bucket,
                key,
                expected_source_hlc,
                erasure_set_id,
                ec_topology_epoch,
            ),
        )
        .await
    }

    async fn detach_object_data_if_hlc_inner(
        &self,
        bucket: &str,
        key: &str,
        expected_source_hlc: HlcTimestamp,
        erasure_set_id: u64,
        ec_topology_epoch: u64,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        let layout = ObjectLayout::ErasureCoded {
            erasure_set_id,
            topology_epoch: ec_topology_epoch,
        };
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        let replicas = &decision.replicas;
        let operation_uuid = uuid::Uuid::new_v4();
        let operation_id = operation_uuid.as_u128();
        let hlc = self.clock.now();

        // Single-node bypass
        if replicas.len() == 1 && replicas[0] == self.local_node_id {
            self.storage
                .detach_object_data_if_hlc(
                    bucket,
                    key,
                    expected_source_hlc.wall_time,
                    expected_source_hlc.logical,
                    expected_source_hlc.node_id,
                    layout,
                )
                .await
                .map_err(local_quorum_storage_error)?;
            return Ok(QuorumDeleteResult {
                replicas_acked: 1,
                replicas_total: 1,
                replica_nodes: replicas.clone(),
                hlc,
                operation_id: operation_uuid,
            });
        }

        let replicas_total = replicas.len() as u8;
        let mut handles = Vec::with_capacity(replicas.len());

        for &node_id in replicas {
            let handle = if node_id == self.local_node_id {
                let storage = self.storage.clone();
                let bucket = bucket.to_string();
                let key = key.to_string();
                let timeout_dur = self.timeouts.replica_write_timeout;
                let layout = layout.clone();

                tokio::spawn(async move {
                    let result = timeout(
                        timeout_dur,
                        storage.detach_object_data_if_hlc(
                            &bucket,
                            &key,
                            expected_source_hlc.wall_time,
                            expected_source_hlc.logical,
                            expected_source_hlc.node_id,
                            layout,
                        ),
                    )
                    .await;

                    match result {
                        Ok(Ok(_)) => ReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                        },
                        Ok(Err(e)) => ReplicaResult::from_storage_error(node_id, e),
                        Err(_) => ReplicaResult::Failure {
                            node_id,
                            error: "local detach timeout".into(),
                        },
                    }
                })
            } else {
                let client = self.rpc_client.clone();
                let request = proto::DetachObjectDataRequest {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    coordinator_id: self.local_node_id.to_bytes().to_vec(),
                    operation_id: operation_id.to_be_bytes().to_vec(),
                    topology_epoch: self.topology_epoch,
                    placement_generation: decision.placement_generation,
                    expected_source_hlc: Some(expected_source_hlc.to_proto()),
                    erasure_set_id,
                    ec_topology_epoch,
                };
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let result = timeout(
                        timeout_dur,
                        client.send_detach_object_data(node_id, request),
                    )
                    .await;
                    match result {
                        Ok(Ok(resp)) if resp.no_room => ReplicaResult::NoRoom {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.success => ReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                        },
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            ReplicaResult::EpochMismatch { node_id }
                        }
                        Ok(Ok(resp)) => ReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Err(e)) => ReplicaResult::from_remote_error(node_id, e),
                        Err(_) => ReplicaResult::Failure {
                            node_id,
                            error: "replica detach timeout".into(),
                        },
                    }
                })
            };

            handles.push(handle);
        }

        let results = self.collect_quorum_results(handles, &decision.write_rule).await?;
        let acked_nodes: Vec<_> =
            results.iter().filter(|r| r.is_success()).map(|r| r.node_id()).collect();
        require_write_rule(
            &decision.write_rule,
            &acked_nodes,
            &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
        )?;
        let acked = acked_nodes.len() as u8;

        Ok(QuorumDeleteResult {
            replicas_acked: acked,
            replicas_total,
            replica_nodes: replicas.clone(),
            hlc,
            operation_id: operation_uuid,
        })
    }

    /// Put the object's bytes back on its replicas, undoing a detach.
    ///
    /// This is the cutover step of an EC-to-hot promotion. `data` is the object
    /// decoded from its shards once, by the caller, and handed to every replica
    /// unchanged, so all of them store the same blob and the object keeps its
    /// size, ETag, metadata, timestamps and generation.
    ///
    /// Guarded by `expected_source_hlc` for a stronger reason than its mirror:
    /// a client PUT that landed while the shards were being decoded is newer
    /// than these bytes, and writing them over it would roll the object back.
    ///
    /// `replicas_acked` counts only the replicas that actually took the bytes,
    /// not the ones that merely answered. The caller is expected to compare it
    /// against `replicas_total` and treat anything less as unfinished: unlike
    /// the detach, where a replica that kept its copy still serves the object,
    /// a replica left erasure coded answers a reader on the hot path with "these
    /// bytes are shards in the pool". Reaching write quorum is enough to make
    /// the object durable but not enough to make it readable everywhere.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError::QuorumNotMet`] when fewer than the write quorum
    /// of replicas took the bytes.
    pub async fn attach_object_data_if_hlc(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        expected_source_hlc: HlcTimestamp,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Write,
            self.attach_object_data_if_hlc_inner(bucket, key, data, expected_source_hlc),
        )
        .await
    }

    async fn attach_object_data_if_hlc_inner(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        expected_source_hlc: HlcTimestamp,
    ) -> Result<QuorumDeleteResult, ClusterError> {
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        let replicas = &decision.replicas;
        let operation_uuid = uuid::Uuid::new_v4();
        let operation_id = operation_uuid.as_u128();
        let hlc = self.clock.now();

        // Single-node bypass
        if replicas.len() == 1 && replicas[0] == self.local_node_id {
            self.storage
                .attach_object_data_if_hlc(
                    bucket,
                    key,
                    expected_source_hlc.wall_time,
                    expected_source_hlc.logical,
                    expected_source_hlc.node_id,
                    data,
                )
                .await
                .map_err(local_quorum_storage_error)?;
            return Ok(QuorumDeleteResult {
                replicas_acked: 1,
                replicas_total: 1,
                replica_nodes: replicas.clone(),
                hlc,
                operation_id: operation_uuid,
            });
        }

        let replicas_total = replicas.len() as u8;
        let mut handles = Vec::with_capacity(replicas.len());

        for &node_id in replicas {
            let handle = if node_id == self.local_node_id {
                let storage = self.storage.clone();
                let bucket = bucket.to_string();
                let key = key.to_string();
                let data = data.to_vec();
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let result = timeout(
                        timeout_dur,
                        storage.attach_object_data_if_hlc(
                            &bucket,
                            &key,
                            expected_source_hlc.wall_time,
                            expected_source_hlc.logical,
                            expected_source_hlc.node_id,
                            &data,
                        ),
                    )
                    .await;

                    match result {
                        // Only a replica that actually took the bytes counts.
                        // One that answered "the generation does not match" is
                        // still serving the object out of the pool, and a
                        // promotion that went ahead without it would leave a
                        // replica answering "these bytes are shards" to a
                        // reader sent down the hot path.
                        Ok(Ok(true)) => ReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                        },
                        Ok(Ok(false)) => ReplicaResult::Failure {
                            node_id,
                            error: "local attach found no matching generation".into(),
                        },
                        Ok(Err(e)) => ReplicaResult::from_storage_error(node_id, e),
                        Err(_) => ReplicaResult::Failure {
                            node_id,
                            error: "local attach timeout".into(),
                        },
                    }
                })
            } else {
                let client = self.rpc_client.clone();
                let request = proto::AttachObjectDataRequest {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    coordinator_id: self.local_node_id.to_bytes().to_vec(),
                    operation_id: operation_id.to_be_bytes().to_vec(),
                    topology_epoch: self.topology_epoch,
                    placement_generation: decision.placement_generation,
                    expected_source_hlc: Some(expected_source_hlc.to_proto()),
                    data: data.to_vec(),
                };
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let result = timeout(
                        timeout_dur,
                        client.send_attach_object_data(node_id, request),
                    )
                    .await;
                    match result {
                        // As above: success is not enough, the replica has to
                        // have taken the bytes.
                        Ok(Ok(resp)) if resp.no_room => ReplicaResult::NoRoom {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.success && resp.attached => ReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                        },
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            ReplicaResult::EpochMismatch { node_id }
                        }
                        Ok(Ok(resp)) if resp.no_room => ReplicaResult::NoRoom {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.success => ReplicaResult::Failure {
                            node_id,
                            error: "replica attach found no matching generation".into(),
                        },
                        Ok(Ok(resp)) => ReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Err(e)) => ReplicaResult::from_remote_error(node_id, e),
                        Err(_) => ReplicaResult::Failure {
                            node_id,
                            error: "replica attach timeout".into(),
                        },
                    }
                })
            };

            handles.push(handle);
        }

        let results = self.collect_quorum_results(handles, &decision.write_rule).await?;
        let acked_nodes: Vec<_> =
            results.iter().filter(|r| r.is_success()).map(|r| r.node_id()).collect();
        require_write_rule(
            &decision.write_rule,
            &acked_nodes,
            &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
        )?;
        let acked = acked_nodes.len() as u8;

        Ok(QuorumDeleteResult {
            replicas_acked: acked,
            replicas_total,
            replica_nodes: replicas.clone(),
            hlc,
            operation_id: operation_uuid,
        })
    }

    /// Put back the namespace entry of an erasure-coded object on its replicas.
    ///
    /// Repair path for objects whose entry was lost — by a cutover from before
    /// layout migration existed, or by a replica that was down when its peers
    /// converted theirs. The record is rebuilt from the EC manifest by the
    /// caller; replicas that already have an entry keep it.
    ///
    /// Issued as a quorum operation because the caller is whichever node holds
    /// the manifest, and that is not necessarily one of the object's replicas.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError::QuorumNotMet`] when fewer than the write quorum
    /// of replicas accepted the entry.
    pub async fn restore_namespace_entry(
        &self,
        bucket: &str,
        key: &str,
        record: &IndexRecord,
    ) -> Result<usize, ClusterError> {
        observe_quorum(
            QuorumOperation::Write,
            self.restore_namespace_entry_inner(bucket, key, record),
        )
        .await
    }

    async fn restore_namespace_entry_inner(
        &self,
        bucket: &str,
        key: &str,
        record: &IndexRecord,
    ) -> Result<usize, ClusterError> {
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        let replicas = &decision.replicas;
        let operation_id = uuid::Uuid::new_v4().as_u128();
        let encoded = bincode::serialize(record)
            .map_err(|error| ClusterError::Storage(format!("cannot encode entry: {error}")))?;

        let mut handles = Vec::with_capacity(replicas.len());
        let mut restored = 0usize;

        for &node_id in replicas {
            let handle = if node_id == self.local_node_id {
                let storage = self.storage.clone();
                let bucket = bucket.to_string();
                let key = key.to_string();
                let record = record.clone();
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    match timeout(
                        timeout_dur,
                        storage.restore_erasure_coded_entry(&bucket, &key, record),
                    )
                    .await
                    {
                        Ok(Ok(written)) => (
                            ReplicaResult::Success {
                                node_id,
                                etag: String::new(),
                            },
                            written,
                        ),
                        Ok(Err(e)) => (ReplicaResult::from_storage_error(node_id, e), false),
                        Err(_) => (
                            ReplicaResult::Failure {
                                node_id,
                                error: "local namespace restore timeout".into(),
                            },
                            false,
                        ),
                    }
                })
            } else {
                let client = self.rpc_client.clone();
                let request = proto::RestoreNamespaceEntryRequest {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    record: encoded.clone(),
                    coordinator_id: self.local_node_id.to_bytes().to_vec(),
                    operation_id: operation_id.to_be_bytes().to_vec(),
                    topology_epoch: self.topology_epoch,
                    placement_generation: decision.placement_generation,
                };
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    match timeout(
                        timeout_dur,
                        client.send_restore_namespace_entry(node_id, request),
                    )
                    .await
                    {
                        Ok(Ok(resp)) if resp.no_room => (
                            ReplicaResult::NoRoom {
                                node_id,
                                error: resp.error,
                            },
                            false,
                        ),
                        Ok(Ok(resp)) if resp.success => (
                            ReplicaResult::Success {
                                node_id,
                                etag: String::new(),
                            },
                            resp.restored,
                        ),
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            (ReplicaResult::EpochMismatch { node_id }, false)
                        }
                        Ok(Ok(resp)) => (
                            ReplicaResult::Failure {
                                node_id,
                                error: resp.error,
                            },
                            false,
                        ),
                        Ok(Err(e)) => (ReplicaResult::from_remote_error(node_id, e), false),
                        Err(_) => (
                            ReplicaResult::Failure {
                                node_id,
                                error: "replica namespace restore timeout".into(),
                            },
                            false,
                        ),
                    }
                })
            };

            handles.push(handle);
        }

        let mut acked = Vec::new();
        let mut results = Vec::new();
        for handle in handles {
            match handle.await {
                Ok((result, written)) => {
                    if result.is_success() {
                        acked.push(result.node_id());
                    }
                    if written {
                        restored = restored.saturating_add(1);
                    }
                    results.push(result);
                }
                Err(error) => {
                    error!(error = %error, "namespace restore task panicked");
                }
            }
        }

        require_write_rule(
            &decision.write_rule,
            &acked,
            &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
        )?;

        Ok(restored)
    }

    /// Create a native multipart upload session on a quorum of replicas.
    pub async fn create_multipart_upload(
        &self,
        upload_id: &str,
        bucket: &str,
        key: &str,
        content_type: &str,
        metadata: &HashMap<String, String>,
    ) -> Result<QuorumMultipartCreateResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Multipart,
            self.create_multipart_upload_inner(upload_id, bucket, key, content_type, metadata),
        )
        .await
    }

    async fn create_multipart_upload_inner(
        &self,
        upload_id: &str,
        bucket: &str,
        key: &str,
        content_type: &str,
        metadata: &HashMap<String, String>,
    ) -> Result<QuorumMultipartCreateResult, ClusterError> {
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        let hints_uploads = self.hints_uploads(&decision);
        let metadata = self.metadata_with_pool_storage_class(decision.pool_id, metadata);
        let full_replicas = self.full_data_replicas(&decision, bucket, key)?;
        let replicas = &decision.replicas;
        let operation_id = uuid::Uuid::new_v4().as_u128();
        let replicas_total = replicas.len() as u8;
        let mut handles = Vec::with_capacity(replicas.len());

        for &node_id in replicas {
            if full_replicas.contains(&node_id) {
                let hints = self.hints.clone();
                let hint = HintEntry::multipart(bucket, key, upload_id, self.clock.now());
                handles.push(tokio::spawn(async move {
                    let outcome = MultipartReplicaResult::NoRoom {
                        node_id,
                        error: "fresh disk announcement is full".into(),
                    };
                    hint_multipart_if_failed(&hints, &outcome, hint);
                    outcome
                }));
                continue;
            }
            let handle = if node_id == self.local_node_id {
                let storage = self.multipart_storage.clone().ok_or_else(|| {
                    ClusterError::Config("multipart storage not configured".into())
                })?;
                let upload_id = upload_id.to_string();
                let bucket = bucket.to_string();
                let key = key.to_string();
                let content_type = content_type.to_string();
                let metadata = metadata.clone();
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let result = timeout(
                        timeout_dur,
                        storage.create_multipart_session(
                            &upload_id,
                            &bucket,
                            &key,
                            &content_type,
                            &metadata,
                        ),
                    )
                    .await;
                    match result {
                        Ok(Ok(())) => MultipartReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                            part_record: None,
                        },
                        Ok(Err(e)) => MultipartReplicaResult::from_storage_error(node_id, e),
                        Err(_) => MultipartReplicaResult::Failure {
                            node_id,
                            error: "local multipart create timeout".into(),
                        },
                    }
                })
            } else {
                let client = self.rpc_client.clone();
                let request = proto::CreateMultipartUploadReplicaRequest {
                    upload_id: upload_id.to_string(),
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    content_type: content_type.to_string(),
                    metadata: metadata.clone(),
                    coordinator_id: self.local_node_id.to_bytes().to_vec(),
                    operation_id: operation_id.to_be_bytes().to_vec(),
                    topology_epoch: self.topology_epoch,
                    placement_generation: decision.placement_generation,
                };
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let result =
                        timeout(timeout_dur, client.send_multipart_create(node_id, request)).await;
                    match result {
                        Ok(Ok(resp)) if resp.no_room => MultipartReplicaResult::NoRoom {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.success => MultipartReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                            part_record: None,
                        },
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            MultipartReplicaResult::EpochMismatch { node_id }
                        }
                        Ok(Ok(resp)) => MultipartReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Err(e)) => MultipartReplicaResult::from_remote_error(node_id, e),
                        Err(_) => MultipartReplicaResult::Failure {
                            node_id,
                            error: "replica multipart create timeout".into(),
                        },
                    }
                })
            };
            let self_local = self.local_node_id;
            let handle = {
                let hints = self.hints.clone();
                let hint = HintEntry::multipart(bucket, key, upload_id, self.clock.now());
                tokio::spawn(async move {
                    let result = match handle.await {
                        Ok(result) => result,
                        Err(error) => MultipartReplicaResult::Failure {
                            node_id,
                            error: error.to_string(),
                        },
                    };
                    if hints_uploads && node_id != self_local || result.no_room_node().is_some() {
                        hint_multipart_if_failed(&hints, &result, hint);
                    }
                    result
                })
            };
            handles.push(handle);
        }

        let results = self
            .collect_multipart_results(handles, &decision.write_rule, self.timeouts.quorum_timeout)
            .await?;
        let acked_nodes: Vec<_> =
            results.iter().filter(|r| r.is_success()).map(|r| r.node_id()).collect();
        require_write_rule(
            &decision.write_rule,
            &acked_nodes,
            &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
        )?;
        let acked = acked_nodes.len() as u8;

        Ok(QuorumMultipartCreateResult {
            replicas_acked: acked,
            replicas_total,
        })
    }

    /// Upload one native multipart part to a quorum of replicas.
    pub async fn upload_multipart_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: u32,
        data: Vec<u8>,
    ) -> Result<QuorumMultipartPartResult, ClusterError> {
        let content_length = data.len() as u64;
        let stream = tokio_stream::iter(
            split_bytes_for_stream(Bytes::from(data))
                .into_iter()
                .map(Ok::<Bytes, io::Error>),
        );
        self.upload_multipart_part_streaming(
            bucket,
            key,
            upload_id,
            part_number,
            stream,
            content_length,
        )
        .await
    }

    /// Upload one native multipart part to a quorum of replicas from a stream.
    pub async fn upload_multipart_part_streaming<S>(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: u32,
        body_stream: S,
        content_length: u64,
    ) -> Result<QuorumMultipartPartResult, ClusterError>
    where
        S: Stream<Item = Result<Bytes, io::Error>> + Send + 'static,
    {
        observe_quorum(
            QuorumOperation::Multipart,
            self.upload_multipart_part_streaming_inner(
                bucket,
                key,
                upload_id,
                part_number,
                body_stream,
                content_length,
            ),
        )
        .await
    }

    async fn upload_multipart_part_streaming_inner<S>(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: u32,
        body_stream: S,
        content_length: u64,
    ) -> Result<QuorumMultipartPartResult, ClusterError>
    where
        S: Stream<Item = Result<Bytes, io::Error>> + Send + 'static,
    {
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        let full_replicas = self.full_data_replicas(&decision, bucket, key)?;
        self.align_upload(&decision, bucket, key, upload_id).await?;
        let hints_uploads = self.hints_uploads(&decision);
        let replicas = &decision.replicas;
        let operation_id = uuid::Uuid::new_v4().as_u128();
        let replicas_total = replicas.len() as u8;
        let mut handles = Vec::with_capacity(replicas.len());
        let mut local_senders = Vec::new();
        let mut remote_senders = Vec::new();
        let timeout_dur = self.multipart_transfer_timeout(content_length);

        for &node_id in replicas {
            if full_replicas.contains(&node_id) {
                let hints = self.hints.clone();
                let hint = HintEntry::multipart(bucket, key, upload_id, self.clock.now());
                handles.push(tokio::spawn(async move {
                    let outcome = MultipartReplicaResult::NoRoom {
                        node_id,
                        error: "fresh disk announcement is full".into(),
                    };
                    hint_multipart_if_failed(&hints, &outcome, hint);
                    outcome
                }));
                continue;
            }
            let handle = if node_id == self.local_node_id {
                let storage = self.multipart_storage.clone().ok_or_else(|| {
                    ClusterError::Config("multipart storage not configured".into())
                })?;
                let upload_id = upload_id.to_string();
                let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, io::Error>>(16);
                local_senders.push(tx);

                tokio::spawn(async move {
                    let session =
                        timeout(timeout_dur, storage.get_multipart_session(&upload_id)).await;
                    match session {
                        Ok(Ok(_)) => {}
                        Ok(Err(error)) => {
                            return match error {
                                s4_core::StorageError::MultipartUploadNotFound { .. } => {
                                    MultipartReplicaResult::Failure {
                                        node_id,
                                        error: "NoSuchUpload".into(),
                                    }
                                }
                                error => MultipartReplicaResult::from_storage_error(node_id, error),
                            };
                        }
                        Err(_) => {
                            return MultipartReplicaResult::Failure {
                                node_id,
                                error: "local multipart session lookup timeout".into(),
                            };
                        }
                    }

                    let reader = StreamReader::new(ReceiverStream::new(rx));
                    let result = timeout(
                        timeout_dur,
                        storage.upload_multipart_part_streaming(
                            &upload_id,
                            part_number,
                            Box::new(reader),
                            content_length,
                        ),
                    )
                    .await;
                    match result {
                        Ok(Ok(part)) => MultipartReplicaResult::Success {
                            node_id,
                            etag: part.etag_md5_hex.clone(),
                            part_record: Some(part),
                        },
                        Ok(Err(e)) => MultipartReplicaResult::from_storage_error(node_id, e),
                        Err(_) => MultipartReplicaResult::Failure {
                            node_id,
                            error: "local multipart part timeout".into(),
                        },
                    }
                })
            } else {
                let client = self.rpc_client.clone();
                let (tx, rx) =
                    tokio::sync::mpsc::channel::<proto::UploadMultipartPartReplicaChunk>(16);
                let header = proto::UploadMultipartPartReplicaChunk {
                    payload: Some(proto::upload_multipart_part_replica_chunk::Payload::Header(
                        proto::UploadMultipartPartReplicaHeader {
                            upload_id: upload_id.to_string(),
                            part_number,
                            coordinator_id: self.local_node_id.to_bytes().to_vec(),
                            operation_id: operation_id.to_be_bytes().to_vec(),
                            topology_epoch: self.topology_epoch,
                            placement_generation: decision.placement_generation,
                            total_size: content_length,
                        },
                    )),
                };
                if tx.send(header).await.is_err() {
                    return Err(ClusterError::Rpc(format!(
                        "failed to initialize multipart stream to {node_id}"
                    )));
                }
                remote_senders.push(tx);

                tokio::spawn(async move {
                    let result = timeout(
                        timeout_dur,
                        client.send_multipart_upload_part_stream(node_id, ReceiverStream::new(rx)),
                    )
                    .await;
                    match result {
                        Ok(Ok(resp)) if resp.no_room => MultipartReplicaResult::NoRoom {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.success => {
                            let part_record = if resp.part_record.is_empty() {
                                None
                            } else {
                                match bincode::deserialize::<MultipartPartRecord>(&resp.part_record)
                                {
                                    Ok(part) => Some(part),
                                    Err(e) => {
                                        return MultipartReplicaResult::Failure {
                                            node_id,
                                            error: format!("part record decode error: {e}"),
                                        };
                                    }
                                }
                            };
                            MultipartReplicaResult::Success {
                                node_id,
                                etag: resp.etag,
                                part_record,
                            }
                        }
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            MultipartReplicaResult::EpochMismatch { node_id }
                        }
                        Ok(Ok(resp)) => MultipartReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Err(e)) => MultipartReplicaResult::from_remote_error(node_id, e),
                        Err(_) => MultipartReplicaResult::Failure {
                            node_id,
                            error: "replica multipart part timeout".into(),
                        },
                    }
                })
            };
            let self_local = self.local_node_id;
            let handle = {
                let hints = self.hints.clone();
                let hint = HintEntry::multipart(bucket, key, upload_id, self.clock.now());
                tokio::spawn(async move {
                    let result = match handle.await {
                        Ok(result) => result,
                        Err(error) => MultipartReplicaResult::Failure {
                            node_id,
                            error: error.to_string(),
                        },
                    };
                    if hints_uploads && node_id != self_local || result.no_room_node().is_some() {
                        hint_multipart_if_failed(&hints, &result, hint);
                    }
                    result
                })
            };
            handles.push(handle);
        }

        tokio::pin!(body_stream);
        let mut pending = BytesMut::new();
        while let Some(chunk) = body_stream.next().await {
            let chunk = chunk?;
            if chunk.is_empty() {
                continue;
            }
            pending.extend_from_slice(&chunk);
            while pending.len() >= MULTIPART_RPC_CHUNK_SIZE {
                let piece = pending.split_to(MULTIPART_RPC_CHUNK_SIZE).freeze();
                fanout_multipart_piece(piece, &local_senders, &remote_senders).await;
            }
        }
        if !pending.is_empty() {
            fanout_multipart_piece(pending.freeze(), &local_senders, &remote_senders).await;
        }
        drop(local_senders);
        drop(remote_senders);

        let results = self
            .collect_multipart_results(handles, &decision.write_rule, timeout_dur)
            .await?;
        let acked: Vec<_> = results.iter().filter(|r| r.is_success()).collect();
        let acked_nodes: Vec<_> = acked.iter().map(|r| r.node_id()).collect();
        if let Some((needed, achieved)) = decision.write_rule.unmet(&acked_nodes) {
            if upload_not_found(&acked_nodes, &results) {
                return Err(ClusterError::MultipartUploadNotFound {
                    upload_id: upload_id.to_string(),
                });
            }
            return Err(rule_failure(
                &decision.write_rule,
                &acked_nodes,
                &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
                needed,
                achieved,
            ));
        }

        let etag = acked
            .iter()
            .find_map(|r| r.etag().filter(|e| !e.is_empty()).map(str::to_string))
            .ok_or_else(|| ClusterError::Storage("multipart part succeeded without ETag".into()))?;

        let part_record = acked.iter().find_map(|r| r.part_record().cloned()).ok_or_else(|| {
            ClusterError::Storage("multipart part succeeded without part record".into())
        })?;

        Ok(QuorumMultipartPartResult {
            etag,
            part_record,
            replicas_acked: acked.len() as u8,
            replicas_total,
        })
    }

    /// The plan of a completion, from the replicas' sessions and parts.
    ///
    /// While the pool grows (a joint write rule), every replica of both
    /// generations is inspected, and the replicas with a valid plan must meet
    /// every requirement of the rule: a completion the old owners would take
    /// and the new ones refuse would be applied while the client is told it
    /// failed. Short of that the completion is refused before any replica is
    /// sent it.
    async fn prepare_multipart_complete(
        &self,
        decision: &PlacementDecision,
        bucket: &str,
        key: &str,
        upload_id: &str,
        manifest_parts: &[(u32, String)],
    ) -> Result<MultipartCompletePlan, ClusterError> {
        let joint = decision.write_rule.requirements().len() > 1;
        let write_quorum = decision.read_quorum;
        let inspections = if joint {
            self.inspect_multipart_upload_on(bucket, key, upload_id, &decision.replicas, 1)
                .await?
        } else {
            self.inspect_multipart_upload(bucket, key, upload_id).await?
        };
        let mut valid_nodes = Vec::new();

        let mut valid_plans = Vec::new();
        let mut first_validation_error = None;
        for inspection in &inspections {
            if inspection.session.state != MultipartUploadState::Open {
                if first_validation_error.is_none() {
                    first_validation_error = Some(ClusterError::InvalidMultipartPart {
                        upload_id: upload_id.to_string(),
                        message: format!("upload is not open on {}", inspection.node_id),
                    });
                }
                continue;
            }

            match validate_cluster_manifest_parts(upload_id, manifest_parts, &inspection.parts) {
                Ok(selected_parts) => {
                    let s3_etag = compute_native_multipart_etag(&selected_parts);
                    let total_size = selected_parts.iter().map(|p| p.size).sum();
                    valid_nodes.push(inspection.node_id);
                    valid_plans.push(MultipartCompletePlan {
                        selected_parts,
                        s3_etag,
                        total_size,
                        content_type: inspection.session.content_type.clone(),
                        metadata: inspection.session.metadata.clone(),
                        newest_key_version: None,
                    });
                }
                Err(e) => {
                    if first_validation_error.is_none() {
                        first_validation_error = Some(e);
                    }
                }
            }
        }

        if joint && !valid_plans.is_empty() {
            if let Some((needed, achieved)) = decision.write_rule.unmet(&valid_nodes) {
                return Err(rule_failure(
                    &decision.write_rule,
                    &valid_nodes,
                    &[],
                    needed,
                    achieved,
                ));
            }
        }
        if (valid_plans.len() as u8) < write_quorum {
            if inspections.is_empty() {
                return Err(ClusterError::MultipartUploadNotFound {
                    upload_id: upload_id.to_string(),
                });
            }
            if valid_plans.is_empty() {
                return Err(first_validation_error.unwrap_or_else(|| {
                    ClusterError::InvalidMultipartPart {
                        upload_id: upload_id.to_string(),
                        message: "no replica has a valid manifest".to_string(),
                    }
                }));
            }
            return Err(ClusterError::QuorumNotMet {
                needed: write_quorum,
                achieved: valid_plans.len() as u8,
            });
        }

        let mut plan = valid_plans.remove(0);
        plan.newest_key_version =
            inspections.iter().filter_map(|inspection| inspection.key_hlc).max();
        Ok(plan)
    }

    async fn inspect_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<Vec<MultipartReplicaInspection>, ClusterError> {
        let decision = self.router.route(bucket, key)?;
        self.inspect_multipart_upload_on(
            bucket,
            key,
            upload_id,
            &decision.read_replicas,
            decision.read_quorum,
        )
        .await
    }

    /// The sessions and parts of the upload on `replicas`, at least
    /// `write_quorum` of them answering with one.
    async fn inspect_multipart_upload_on(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        replicas: &[NodeId],
        write_quorum: u8,
    ) -> Result<Vec<MultipartReplicaInspection>, ClusterError> {
        let operation_id = uuid::Uuid::new_v4().as_u128();
        let mut handles = Vec::with_capacity(replicas.len());

        for &node_id in replicas {
            let handle = if node_id == self.local_node_id {
                let storage = self.multipart_storage.clone().ok_or_else(|| {
                    ClusterError::Config("multipart storage not configured".into())
                })?;
                let bucket = bucket.to_string();
                let key = key.to_string();
                let upload_id = upload_id.to_string();
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let session =
                        timeout(timeout_dur, storage.get_multipart_session(&upload_id)).await;
                    let session = match session {
                        Ok(Ok(session)) => session,
                        Ok(Err(error)) => {
                            return MultipartInspectResult::Failure {
                                node_id,
                                error: match error {
                                    s4_core::StorageError::MultipartUploadNotFound { .. } => {
                                        "NoSuchUpload".into()
                                    }
                                    error => error.to_string(),
                                },
                            };
                        }
                        Err(_) => {
                            return MultipartInspectResult::Failure {
                                node_id,
                                error: "local multipart inspect session timeout".into(),
                            };
                        }
                    };

                    if session.bucket != bucket || session.key != key {
                        return MultipartInspectResult::Failure {
                            node_id,
                            error: "NoSuchUpload".to_string(),
                        };
                    }

                    let parts =
                        timeout(timeout_dur, storage.list_multipart_parts(&upload_id)).await;
                    let key_hlc = match timeout(
                        timeout_dur,
                        storage.current_key_version(&bucket, &key),
                    )
                    .await
                    {
                        Ok(Ok(version)) => version.record().map(HlcTimestamp::of_record),
                        Ok(Err(e)) => {
                            return MultipartInspectResult::Failure {
                                node_id,
                                error: e.to_string(),
                            };
                        }
                        Err(_) => {
                            return MultipartInspectResult::Failure {
                                node_id,
                                error: "local multipart inspect key timeout".into(),
                            };
                        }
                    };
                    match parts {
                        Ok(Ok(parts)) => {
                            MultipartInspectResult::Success(Box::new(MultipartReplicaInspection {
                                node_id,
                                session,
                                parts,
                                key_hlc,
                            }))
                        }
                        Ok(Err(e)) => MultipartInspectResult::Failure {
                            node_id,
                            error: e.to_string(),
                        },
                        Err(_) => MultipartInspectResult::Failure {
                            node_id,
                            error: "local multipart inspect parts timeout".into(),
                        },
                    }
                })
            } else {
                let client = self.rpc_client.clone();
                let request = proto::InspectMultipartUploadReplicaRequest {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    upload_id: upload_id.to_string(),
                    coordinator_id: self.local_node_id.to_bytes().to_vec(),
                    operation_id: operation_id.to_be_bytes().to_vec(),
                    topology_epoch: self.topology_epoch,
                };
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let result =
                        timeout(timeout_dur, client.send_multipart_inspect(node_id, request)).await;
                    match result {
                        Ok(Ok(resp)) if resp.success => {
                            let session =
                                match bincode::deserialize::<MultipartUploadSession>(&resp.session)
                                {
                                    Ok(session) => session,
                                    Err(e) => {
                                        return MultipartInspectResult::Failure {
                                            node_id,
                                            error: format!("session decode error: {e}"),
                                        };
                                    }
                                };
                            let mut parts = Vec::with_capacity(resp.part_records.len());
                            for raw in &resp.part_records {
                                match bincode::deserialize::<MultipartPartRecord>(raw) {
                                    Ok(part) => parts.push(part),
                                    Err(e) => {
                                        return MultipartInspectResult::Failure {
                                            node_id,
                                            error: format!("part record decode error: {e}"),
                                        };
                                    }
                                }
                            }
                            MultipartInspectResult::Success(Box::new(MultipartReplicaInspection {
                                node_id,
                                session,
                                parts,
                                key_hlc: resp.key_hlc.as_ref().map(HlcTimestamp::from_proto),
                            }))
                        }
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            MultipartInspectResult::EpochMismatch { node_id }
                        }
                        Ok(Ok(resp)) => MultipartInspectResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Err(e)) => MultipartInspectResult::Failure {
                            node_id,
                            error: e.to_string(),
                        },
                        Err(_) => MultipartInspectResult::Failure {
                            node_id,
                            error: "replica multipart inspect timeout".into(),
                        },
                    }
                })
            };
            handles.push(handle);
        }

        let results = self.collect_multipart_inspections(handles, write_quorum).await?;
        let success_count = results.iter().filter(|result| result.is_success()).count() as u8;
        if success_count < write_quorum {
            if results.iter().any(|result| !result.is_success() && !result.is_no_such_upload()) {
                return Err(ClusterError::QuorumNotMet {
                    needed: write_quorum,
                    achieved: success_count,
                });
            }
            return Err(ClusterError::MultipartUploadNotFound {
                upload_id: upload_id.to_string(),
            });
        }

        let successes: Vec<_> = results
            .into_iter()
            .filter_map(|result| match result {
                MultipartInspectResult::Success(inspection) => Some(*inspection),
                _ => None,
            })
            .collect();

        Ok(successes)
    }

    /// List multipart parts through the same no-sticky replica inspection path
    /// used by complete. The selected response is a quorum-visible snapshot,
    /// not local-node state.
    pub async fn list_multipart_parts(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<QuorumMultipartListPartsResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Multipart,
            self.list_multipart_parts_inner(bucket, key, upload_id),
        )
        .await
    }

    async fn list_multipart_parts_inner(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<QuorumMultipartListPartsResult, ClusterError> {
        let decision = self.router.route(bucket, key)?;
        let replicas_total = decision.replicas.len() as u8;
        let write_quorum = decision.read_quorum;
        let inspections = self.inspect_multipart_upload(bucket, key, upload_id).await?;
        let replicas_responded = inspections.len() as u8;

        if inspections.is_empty() {
            return Err(ClusterError::MultipartUploadNotFound {
                upload_id: upload_id.to_string(),
            });
        }
        if replicas_responded < write_quorum {
            return Err(ClusterError::QuorumNotMet {
                needed: write_quorum,
                achieved: replicas_responded,
            });
        }

        let mut selected = inspections
            .into_iter()
            .max_by_key(|inspection| inspection.parts.len())
            .ok_or_else(|| ClusterError::MultipartUploadNotFound {
                upload_id: upload_id.to_string(),
            })?;
        selected.parts.sort_by_key(|part| part.part_number);

        Ok(QuorumMultipartListPartsResult {
            parts: selected.parts,
            replicas_responded,
            replicas_total,
        })
    }

    /// Complete a native multipart upload on a quorum of replicas.
    #[allow(clippy::too_many_arguments)]
    pub async fn complete_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        manifest_parts: &[(u32, String)],
    ) -> Result<QuorumMultipartCompleteResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Multipart,
            self.complete_multipart_upload_inner(bucket, key, upload_id, manifest_parts),
        )
        .await
    }

    async fn complete_multipart_upload_inner(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        manifest_parts: &[(u32, String)],
    ) -> Result<QuorumMultipartCompleteResult, ClusterError> {
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        let full_replicas = self.full_data_replicas(&decision, bucket, key)?;
        self.align_upload(&decision, bucket, key, upload_id).await?;
        let mut plan = self
            .prepare_multipart_complete(&decision, bucket, key, upload_id, manifest_parts)
            .await?;
        plan.metadata = self.metadata_with_pool_storage_class(decision.pool_id, &plan.metadata);
        let replicas = &decision.replicas;
        let operation_id = uuid::Uuid::new_v4().as_u128();
        // Above every version of the key the inspection saw: a completion
        // cannot be raised and sent again once a replica has closed its
        // upload, so it is issued above them from the start (plan
        // ANTI-ENTROPY-PHASE-1-2.md, `AE12-013`).
        if let Some(newest) = &plan.newest_key_version {
            self.clock.observe(newest);
        }
        let hlc = self.clock.now();
        let replicas_total = replicas.len() as u8;

        let selected_part_records: Vec<Vec<u8>> = plan
            .selected_parts
            .iter()
            .map(|p| bincode::serialize(p).map_err(|e| ClusterError::Codec(e.to_string())))
            .collect::<Result<_, _>>()?;

        let mut handles = Vec::with_capacity(replicas.len());

        for &node_id in replicas {
            if full_replicas.contains(&node_id) {
                let hints = self.hints.clone();
                let hint = HintEntry::multipart(bucket, key, upload_id, self.clock.now());
                handles.push(tokio::spawn(async move {
                    let outcome = MultipartReplicaResult::NoRoom {
                        node_id,
                        error: "fresh disk announcement is full".into(),
                    };
                    hint_multipart_if_failed(&hints, &outcome, hint);
                    outcome
                }));
                continue;
            }
            let handle = if node_id == self.local_node_id {
                let storage = self.multipart_storage.clone().ok_or_else(|| {
                    ClusterError::Config("multipart storage not configured".into())
                })?;
                let bucket = bucket.to_string();
                let key = key.to_string();
                let upload_id = upload_id.to_string();
                let selected_parts = plan.selected_parts.clone();
                let s3_etag = plan.s3_etag.clone();
                let content_type = plan.content_type.clone();
                let mut metadata = plan.metadata.clone();
                metadata.insert("_s4_hlc_wall".to_string(), hlc.wall_time.to_string());
                metadata.insert("_s4_hlc_logical".to_string(), hlc.logical.to_string());
                metadata.insert("_s4_hlc_node_id".to_string(), hlc.node_id.to_string());
                metadata.insert("_s4_operation_id".to_string(), operation_id.to_string());
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let result = timeout(
                        timeout_dur,
                        storage.complete_multipart_native(
                            &bucket,
                            &key,
                            &upload_id,
                            &selected_parts,
                            &s3_etag,
                            &content_type,
                            &metadata,
                        ),
                    )
                    .await;

                    match result {
                        Ok(Ok(_record)) => MultipartReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                            part_record: None,
                        },
                        Ok(Err(e)) => MultipartReplicaResult::from_storage_error(node_id, e),
                        Err(_) => MultipartReplicaResult::Failure {
                            node_id,
                            error: "local multipart complete timeout".into(),
                        },
                    }
                })
            } else {
                let client = self.rpc_client.clone();
                let request = proto::CompleteMultipartUploadReplicaRequest {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    upload_id: upload_id.to_string(),
                    selected_part_records: selected_part_records.clone(),
                    s3_etag: plan.s3_etag.clone(),
                    content_type: plan.content_type.clone(),
                    metadata: plan.metadata.clone(),
                    hlc: Some(hlc.to_proto()),
                    coordinator_id: self.local_node_id.to_bytes().to_vec(),
                    operation_id: operation_id.to_be_bytes().to_vec(),
                    topology_epoch: self.topology_epoch,
                    placement_generation: decision.placement_generation,
                };
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let result = timeout(
                        timeout_dur,
                        client.send_multipart_complete(node_id, request),
                    )
                    .await;
                    match result {
                        Ok(Ok(resp)) if resp.no_room => MultipartReplicaResult::NoRoom {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.success => MultipartReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                            part_record: None,
                        },
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            MultipartReplicaResult::EpochMismatch { node_id }
                        }
                        Ok(Ok(resp)) => MultipartReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Err(e)) => MultipartReplicaResult::from_remote_error(node_id, e),
                        Err(_) => MultipartReplicaResult::Failure {
                            node_id,
                            error: "replica multipart complete timeout".into(),
                        },
                    }
                })
            };
            let self_local = self.local_node_id;
            let handle = {
                let hints = self.hints.clone();
                let hint = HintEntry::written(bucket, key, hlc);
                tokio::spawn(async move {
                    let result = match handle.await {
                        Ok(result) => result,
                        Err(error) => MultipartReplicaResult::Failure {
                            node_id,
                            error: error.to_string(),
                        },
                    };
                    if node_id != self_local || result.no_room_node().is_some() {
                        hint_multipart_if_failed(&hints, &result, hint);
                    }
                    result
                })
            };
            handles.push(handle);
        }

        let results = self
            .collect_multipart_results(handles, &decision.write_rule, self.timeouts.quorum_timeout)
            .await?;
        let acked_nodes: Vec<_> =
            results.iter().filter(|r| r.is_success()).map(|r| r.node_id()).collect();
        let acked = acked_nodes.len() as u8;
        if let Some((needed, achieved)) = decision.write_rule.unmet(&acked_nodes) {
            if upload_not_found(&acked_nodes, &results) {
                return Err(ClusterError::MultipartUploadNotFound {
                    upload_id: upload_id.to_string(),
                });
            }
            return Err(rule_failure(
                &decision.write_rule,
                &acked_nodes,
                &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
                needed,
                achieved,
            ));
        }

        Ok(QuorumMultipartCompleteResult {
            s3_etag: plan.s3_etag,
            total_size: plan.total_size,
            replicas_acked: acked,
            replicas_total,
            replica_nodes: replicas.clone(),
            hlc,
        })
    }

    /// Abort a native multipart upload on a quorum of replicas.
    pub async fn abort_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<QuorumMultipartCreateResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Multipart,
            self.abort_multipart_upload_inner(bucket, key, upload_id),
        )
        .await
    }

    async fn abort_multipart_upload_inner(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<QuorumMultipartCreateResult, ClusterError> {
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        let hints_uploads = self.hints_uploads(&decision);
        let replicas = &decision.replicas;
        let operation_id = uuid::Uuid::new_v4().as_u128();
        let replicas_total = replicas.len() as u8;
        let mut handles = Vec::with_capacity(replicas.len());

        for &node_id in replicas {
            let handle = if node_id == self.local_node_id {
                let storage = self.multipart_storage.clone().ok_or_else(|| {
                    ClusterError::Config("multipart storage not configured".into())
                })?;
                let upload_id = upload_id.to_string();
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let session =
                        timeout(timeout_dur, storage.get_multipart_session(&upload_id)).await;
                    match session {
                        Ok(Ok(session)) => {
                            if session.state
                                == s4_core::types::composite::MultipartUploadState::Completing
                            {
                                return MultipartReplicaResult::Failure {
                                    node_id,
                                    error: "Cannot abort upload while CompleteMultipartUpload is in progress"
                                        .to_string(),
                                };
                            }
                            match timeout(timeout_dur, storage.abort_multipart_native(&upload_id))
                                .await
                            {
                                Ok(Ok(())) => MultipartReplicaResult::Success {
                                    node_id,
                                    etag: String::new(),
                                    part_record: None,
                                },
                                Ok(Err(e)) => {
                                    MultipartReplicaResult::from_storage_error(node_id, e)
                                }
                                Err(_) => MultipartReplicaResult::Failure {
                                    node_id,
                                    error: "local multipart abort timeout".into(),
                                },
                            }
                        }
                        Ok(Err(s4_core::StorageError::MultipartUploadNotFound { .. })) => {
                            MultipartReplicaResult::Success {
                                node_id,
                                etag: String::new(),
                                part_record: None,
                            }
                        }
                        Ok(Err(error)) => {
                            MultipartReplicaResult::from_storage_error(node_id, error)
                        }
                        Err(_) => MultipartReplicaResult::Failure {
                            node_id,
                            error: "local multipart abort lookup timeout".into(),
                        },
                    }
                })
            } else {
                let client = self.rpc_client.clone();
                let request = proto::AbortMultipartUploadReplicaRequest {
                    upload_id: upload_id.to_string(),
                    coordinator_id: self.local_node_id.to_bytes().to_vec(),
                    operation_id: operation_id.to_be_bytes().to_vec(),
                    topology_epoch: self.topology_epoch,
                    placement_generation: decision.placement_generation,
                };
                let timeout_dur = self.timeouts.replica_write_timeout;

                tokio::spawn(async move {
                    let result =
                        timeout(timeout_dur, client.send_multipart_abort(node_id, request)).await;
                    match result {
                        Ok(Ok(resp)) if resp.no_room => MultipartReplicaResult::NoRoom {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Ok(resp)) if resp.success => MultipartReplicaResult::Success {
                            node_id,
                            etag: String::new(),
                            part_record: None,
                        },
                        Ok(Ok(resp)) if resp.epoch_mismatch => {
                            MultipartReplicaResult::EpochMismatch { node_id }
                        }
                        Ok(Ok(resp)) => MultipartReplicaResult::Failure {
                            node_id,
                            error: resp.error,
                        },
                        Ok(Err(e)) => MultipartReplicaResult::from_remote_error(node_id, e),
                        Err(_) => MultipartReplicaResult::Failure {
                            node_id,
                            error: "replica multipart abort timeout".into(),
                        },
                    }
                })
            };
            let self_local = self.local_node_id;
            let handle = {
                let hints = self.hints.clone();
                let hint = HintEntry::multipart(bucket, key, upload_id, self.clock.now());
                tokio::spawn(async move {
                    let result = match handle.await {
                        Ok(result) => result,
                        Err(error) => MultipartReplicaResult::Failure {
                            node_id,
                            error: error.to_string(),
                        },
                    };
                    if hints_uploads && node_id != self_local || result.no_room_node().is_some() {
                        hint_multipart_if_failed(&hints, &result, hint);
                    }
                    result
                })
            };
            handles.push(handle);
        }

        let results = self
            .collect_multipart_results(handles, &decision.write_rule, self.timeouts.quorum_timeout)
            .await?;
        let acked_nodes: Vec<_> =
            results.iter().filter(|r| r.is_success()).map(|r| r.node_id()).collect();
        require_write_rule(
            &decision.write_rule,
            &acked_nodes,
            &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
        )?;
        let acked = acked_nodes.len() as u8;

        Ok(QuorumMultipartCreateResult {
            replicas_acked: acked,
            replicas_total,
        })
    }

    /// Single-node write bypass — no quorum, no gRPC, no hints.
    async fn write_single_node(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
    ) -> Result<QuorumWriteResult, ClusterError> {
        let hlc = self.clock.now();
        let operation_id = uuid::Uuid::new_v4().as_u128();
        // Pass HLC via reserved metadata keys for atomic stamping
        let mut metadata_with_hlc = metadata.clone();
        metadata_with_hlc.insert("_s4_hlc_wall".to_string(), hlc.wall_time.to_string());
        metadata_with_hlc.insert("_s4_hlc_logical".to_string(), hlc.logical.to_string());
        metadata_with_hlc.insert("_s4_hlc_node_id".to_string(), hlc.node_id.to_string());
        metadata_with_hlc.insert("_s4_operation_id".to_string(), operation_id.to_string());
        let etag = self
            .storage
            .put_object(bucket, key, data, content_type, &metadata_with_hlc)
            .await
            .map_err(local_quorum_storage_error)?;

        debug!(
            bucket = %bucket,
            key = %key,
            etag = %etag,
            "single-node write completed"
        );

        Ok(QuorumWriteResult {
            etag,
            replicas_acked: 1,
            replicas_total: 1,
            replica_nodes: vec![self.local_node_id],
            hlc,
        })
    }

    /// Replicate data to remote replicas only (skip local node).
    ///
    /// Used by CompleteMultipartUpload: the local node already has the correct
    /// composite manifest from `complete_multipart_native()`, so we only need
    /// to send the assembled data to remote replicas. Every write requirement
    /// that contains the local node counts that existing copy as one ACK; all
    /// other requirements, including a disjoint successor generation, remain
    /// unchanged.
    pub async fn replicate_to_remotes(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
    ) -> Result<QuorumWriteResult, ClusterError> {
        observe_quorum(
            QuorumOperation::Write,
            self.replicate_to_remotes_inner(bucket, key, data, content_type, metadata),
        )
        .await
    }

    async fn replicate_to_remotes_inner(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        content_type: &str,
        metadata: &HashMap<String, String>,
    ) -> Result<QuorumWriteResult, ClusterError> {
        let decision = self.router.route(bucket, key)?;
        self.admit_placement(&decision, bucket, key)?;
        let metadata = self.metadata_with_pool_storage_class(decision.pool_id, metadata);
        let replicas = &decision.replicas;

        // Single-node: nothing to replicate
        if replicas.len() == 1 && replicas[0] == self.local_node_id {
            return Ok(QuorumWriteResult {
                etag: String::new(),
                replicas_acked: 1,
                replicas_total: 1,
                replica_nodes: vec![self.local_node_id],
                hlc: self.clock.now(),
            });
        }

        let operation_id = uuid::Uuid::new_v4().as_u128();
        let hlc = self.clock.now();
        let content_hash = compute_sha256(data);

        let replicas_total = replicas.len() as u8;

        // Fan out to REMOTE replicas only (skip local)
        let mut handles = Vec::with_capacity(replicas.len());

        for &node_id in replicas {
            if node_id == self.local_node_id {
                continue; // Skip local — already has the data
            }

            let client = self.rpc_client.clone();
            let request = proto::WriteBlobRequest {
                verify_content: false,
                bucket: bucket.to_string(),
                key: key.to_string(),
                data: data.to_vec(),
                content_hash: content_hash.to_vec(),
                content_type: content_type.to_string(),
                metadata: metadata.clone(),
                hlc: Some(hlc.to_proto()),
                version_id: None,
                coordinator_id: self.local_node_id.to_bytes().to_vec(),
                operation_id: operation_id.to_be_bytes().to_vec(),
                topology_epoch: self.topology_epoch,
                placement_generation: decision.placement_generation,
                etag: String::new(),
                bucket_metadata_stage: stage_on_wire(&decision),
                repair_copy: false,
                iam_lease: None,
            };
            let timeout_dur = self.timeouts.replica_write_timeout;
            let hints = self.hints.clone();
            let hint = HintEntry::written(bucket, key, hlc);

            let handle = tokio::spawn(async move {
                let result = timeout(timeout_dur, client.send_write(node_id, request)).await;

                let outcome = match result {
                    Ok(Ok(resp)) if resp.no_room => ReplicaResult::NoRoom {
                        node_id,
                        error: resp.error,
                    },
                    Ok(Ok(resp)) if resp.success => ReplicaResult::Success {
                        node_id,
                        etag: String::new(),
                    },
                    Ok(Ok(resp)) if resp.epoch_mismatch => ReplicaResult::EpochMismatch { node_id },
                    Ok(Ok(resp)) => ReplicaResult::Failure {
                        node_id,
                        error: resp.error,
                    },
                    Ok(Err(e)) => ReplicaResult::from_remote_error(node_id, e),
                    Err(_) => ReplicaResult::Failure {
                        node_id,
                        error: "replica write timeout".into(),
                    },
                };
                hint_if_failed(&hints, &outcome, hint);
                outcome
            });

            handles.push(handle);
        }

        let local_acked = replicas.contains(&self.local_node_id);
        let remote_rule = WriteRule::all(
            decision
                .write_rule
                .requirements()
                .iter()
                .map(|requirement| crate::placement::WriteRequirement {
                    nodes: requirement
                        .nodes
                        .iter()
                        .copied()
                        .filter(|node| *node != self.local_node_id)
                        .collect(),
                    count: requirement.count.saturating_sub(u8::from(
                        local_acked && requirement.nodes.contains(&self.local_node_id),
                    )),
                })
                .collect(),
        );
        let results = self.collect_quorum_results(handles, &remote_rule).await?;
        let acked: Vec<_> = results.iter().filter(|r| r.is_success()).collect();
        let mut acked_nodes: Vec<_> = acked.iter().map(|r| r.node_id()).collect();
        if local_acked {
            acked_nodes.push(self.local_node_id);
        }
        require_write_rule(
            &decision.write_rule,
            &acked_nodes,
            &results.iter().filter_map(|r| r.no_room_node()).collect::<Vec<_>>(),
        )?;

        info!(
            bucket = %bucket,
            key = %key,
            acked = acked_nodes.len(),
            "multipart remote replication completed"
        );

        Ok(QuorumWriteResult {
            etag: String::new(),
            replicas_acked: acked_nodes.len() as u8,
            replicas_total,
            replica_nodes: replicas.clone(),
            hlc,
        })
    }

    /// Collect results from spawned tasks, returning as soon as we have
    /// enough for quorum OR all tasks complete.
    async fn collect_quorum_results(
        &self,
        handles: Vec<tokio::task::JoinHandle<ReplicaResult>>,
        rule: &WriteRule,
    ) -> Result<Vec<ReplicaResult>, ClusterError> {
        let total = handles.len();
        if total == 0 {
            return Ok(Vec::new());
        }
        let mut results = Vec::with_capacity(total);
        let mut acked: Vec<NodeId> = Vec::with_capacity(total);

        let (tx, mut rx) = tokio::sync::mpsc::channel(total);
        for handle in handles {
            let tx = tx.clone();
            tokio::spawn(async move {
                match handle.await {
                    Ok(result) => {
                        let _ = tx.send(result).await;
                    }
                    Err(e) => {
                        error!(error = %e, "join error in quorum collection");
                    }
                }
            });
        }
        drop(tx);

        let deadline = tokio::time::Instant::now() + self.timeouts.quorum_timeout;

        loop {
            tokio::select! {
                maybe_result = rx.recv() => {
                    match maybe_result {
                        Some(result) => {
                            if result.is_success() {
                                acked.push(result.node_id());
                            }
                            results.push(result);

                            if rule.met(&acked) {
                                break;
                            }
                        }
                        None => break, // All tasks completed
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    warn!(
                        success = acked.len(),
                        needed = ?rule.unmet(&acked).map(|(needed, _)| needed),
                        pending = total - results.len(),
                        "quorum timeout reached"
                    );
                    break;
                }
            }
        }

        let poisoned: Vec<_> = results.iter().filter_map(|r| r.poisoned_node()).collect();
        let no_room: Vec<_> = results.iter().filter_map(|r| r.no_room_node()).collect();
        if rule.no_room_in_unmet(&acked, &poisoned) && !rule.no_room_in_unmet(&acked, &no_room) {
            return Err(ClusterError::IndexPoisoned(
                "a required replica must recover its poisoned index".into(),
            ));
        }
        Ok(results)
    }

    async fn collect_multipart_results(
        &self,
        handles: Vec<tokio::task::JoinHandle<MultipartReplicaResult>>,
        rule: &WriteRule,
        wait_timeout: Duration,
    ) -> Result<Vec<MultipartReplicaResult>, ClusterError> {
        let total = handles.len();
        if total == 0 {
            return Ok(Vec::new());
        }
        let mut results = Vec::with_capacity(total);
        let mut acked = Vec::new();

        let (tx, mut rx) = tokio::sync::mpsc::channel(total);
        for handle in handles {
            let tx = tx.clone();
            tokio::spawn(async move {
                match handle.await {
                    Ok(result) => {
                        let _ = tx.send(result).await;
                    }
                    Err(e) => {
                        error!(error = %e, "join error in multipart quorum collection");
                    }
                }
            });
        }
        drop(tx);

        let deadline = tokio::time::Instant::now() + wait_timeout;

        loop {
            tokio::select! {
                maybe_result = rx.recv() => {
                    match maybe_result {
                        Some(result) => {
                            if result.is_success() {
                                acked.push(result.node_id());
                            }
                            results.push(result);

                            if rule.met(&acked) {
                                break;
                            }
                        }
                        None => break,
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    warn!(
                        success = acked.len(),
                        needed = ?rule.unmet(&acked),
                        pending = total - results.len(),
                        "multipart quorum timeout reached"
                    );
                    break;
                }
            }
        }

        let poisoned: Vec<_> = results.iter().filter_map(|r| r.poisoned_node()).collect();
        let no_room: Vec<_> = results.iter().filter_map(|r| r.no_room_node()).collect();
        if rule.no_room_in_unmet(&acked, &poisoned) && !rule.no_room_in_unmet(&acked, &no_room) {
            return Err(ClusterError::IndexPoisoned(
                "a required replica must recover its poisoned index".into(),
            ));
        }
        Ok(results)
    }

    async fn collect_multipart_inspections(
        &self,
        handles: Vec<tokio::task::JoinHandle<MultipartInspectResult>>,
        quorum: u8,
    ) -> Result<Vec<MultipartInspectResult>, ClusterError> {
        let total = handles.len();
        if total == 0 {
            return Ok(Vec::new());
        }
        let mut results = Vec::with_capacity(total);
        let mut success_count = 0u8;

        let mut set = tokio::task::JoinSet::new();
        for handle in handles {
            set.spawn(handle);
        }

        let deadline = tokio::time::Instant::now() + self.timeouts.quorum_timeout;

        loop {
            tokio::select! {
                maybe_result = set.join_next() => {
                    match maybe_result {
                        Some(Ok(Ok(result))) => {
                            if result.is_success() {
                                success_count += 1;
                            }
                            results.push(result);

                        }
                        Some(Ok(Err(e))) => {
                            error!(error = %e, "multipart inspect task panicked");
                        }
                        Some(Err(e)) => {
                            error!(error = %e, "join error in multipart inspect collection");
                        }
                        None => break,
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    warn!(
                        success = success_count,
                        needed = quorum,
                        pending = total - results.len(),
                        "multipart inspect quorum timeout reached"
                    );
                    break;
                }
            }
        }

        Ok(results)
    }

    /// Whether a replica that missed a native multipart operation on a key
    /// placed by `decision` gets a multipart hint: only while its pool grows.
    /// A replica of a stable pool catches up as before growth existed — the
    /// write quorum holds the upload, and its completion reaches the replica
    /// as the object's own write — and the hint log of a stable pool stays
    /// readable by the release before, which knows no multipart hints: a
    /// rollback is allowed until a growth begins.
    fn hints_uploads(&self, decision: &PlacementDecision) -> bool {
        self.router.pool_generation_moving(&decision.pool_id)
    }

    fn multipart_transfer_timeout(&self, _content_length: u64) -> Duration {
        if self.timeouts.replica_write_timeout > MULTIPART_TRANSFER_TIMEOUT {
            self.timeouts.replica_write_timeout
        } else {
            MULTIPART_TRANSFER_TIMEOUT
        }
    }
}

/// Result from a single replica operation.
#[derive(Debug)]
#[allow(dead_code)]
enum ReplicaResult {
    IndexPoisoned {
        node_id: NodeId,
        error: String,
    },
    NoRoom {
        node_id: NodeId,
        error: String,
    },
    Success {
        node_id: NodeId,
        etag: String,
    },
    /// The replica answered, and holds a version newer than the operation,
    /// at `by`: it did not apply it.
    Superseded {
        node_id: NodeId,
        by: HlcTimestamp,
    },
    Failure {
        node_id: NodeId,
        error: String,
    },
    EpochMismatch {
        node_id: NodeId,
    },
    /// The replica refused admission by a metadata stage or placement generation.
    /// The operation must not be replayed as repair.
    Fenced {
        node_id: NodeId,
        error: String,
    },
}

#[derive(Debug)]
enum MultipartReplicaResult {
    IndexPoisoned {
        node_id: NodeId,
        error: String,
    },
    NoRoom {
        node_id: NodeId,
        error: String,
    },
    Success {
        node_id: NodeId,
        etag: String,
        part_record: Option<MultipartPartRecord>,
    },
    Failure {
        node_id: NodeId,
        error: String,
    },
    EpochMismatch {
        node_id: NodeId,
    },
    /// An explicit admission refusal, which must not generate a repair hint.
    Fenced {
        node_id: NodeId,
        error: String,
    },
}

#[derive(Debug)]
#[allow(dead_code)]
enum MultipartInspectResult {
    Success(Box<MultipartReplicaInspection>),
    Failure { node_id: NodeId, error: String },
    EpochMismatch { node_id: NodeId },
}

impl MultipartInspectResult {
    fn is_success(&self) -> bool {
        matches!(self, MultipartInspectResult::Success(_))
    }

    fn is_no_such_upload(&self) -> bool {
        matches!(
            self,
            MultipartInspectResult::Failure { error, .. } if error.contains("NoSuchUpload")
        )
    }
}

impl MultipartReplicaResult {
    fn from_storage_error(node_id: NodeId, error: s4_core::StorageError) -> Self {
        Self::from_remote_error(node_id, ClusterError::from_storage(error))
    }
    fn poisoned_node(&self) -> Option<NodeId> {
        if let Self::IndexPoisoned { node_id, error } = self {
            debug!(%node_id, %error, "replica waits for index recovery");
            Some(*node_id)
        } else {
            None
        }
    }
    fn no_room_node(&self) -> Option<NodeId> {
        if let Self::NoRoom { node_id, error } = self {
            debug!(%node_id, %error, "replica waits for disk space");
            Some(*node_id)
        } else {
            None
        }
    }
    fn from_remote_error(node_id: NodeId, error: ClusterError) -> Self {
        if let ClusterError::NoRoom(error) = error {
            Self::NoRoom { node_id, error }
        } else if let ClusterError::IndexPoisoned(error) = error {
            Self::IndexPoisoned { node_id, error }
        } else if is_replica_fencing_refusal(&error) {
            Self::Fenced {
                node_id,
                error: error.to_string(),
            }
        } else {
            Self::Failure {
                node_id,
                error: error.to_string(),
            }
        }
    }

    /// Only a missed operation may be replayed as repair; a refusal must not land.
    fn hint_target(&self) -> Option<NodeId> {
        match self {
            Self::Failure { node_id, .. }
            | Self::NoRoom { node_id, .. }
            | Self::IndexPoisoned { node_id, .. } => Some(*node_id),
            _ => None,
        }
    }

    fn is_success(&self) -> bool {
        matches!(self, MultipartReplicaResult::Success { .. })
    }

    fn is_no_such_upload(&self) -> bool {
        matches!(
            self,
            MultipartReplicaResult::Failure { error, .. } if error.contains("NoSuchUpload")
        )
    }

    fn etag(&self) -> Option<&str> {
        match self {
            MultipartReplicaResult::Success { etag, .. } => Some(etag.as_str()),
            _ => None,
        }
    }

    fn part_record(&self) -> Option<&MultipartPartRecord> {
        match self {
            MultipartReplicaResult::Success { part_record, .. } => part_record.as_ref(),
            _ => None,
        }
    }

    #[allow(dead_code)]
    fn node_id(&self) -> NodeId {
        match self {
            MultipartReplicaResult::Success { node_id, .. }
            | MultipartReplicaResult::Failure { node_id, .. }
            | MultipartReplicaResult::EpochMismatch { node_id }
            | MultipartReplicaResult::Fenced { node_id, .. }
            | MultipartReplicaResult::IndexPoisoned { node_id, .. }
            | MultipartReplicaResult::NoRoom { node_id, .. } => *node_id,
        }
    }
}

impl ReplicaResult {
    fn from_storage_error(node_id: NodeId, error: s4_core::StorageError) -> Self {
        Self::from_remote_error(node_id, ClusterError::from_storage(error))
    }
    fn poisoned_node(&self) -> Option<NodeId> {
        if let Self::IndexPoisoned { node_id, error } = self {
            debug!(%node_id, %error, "replica waits for index recovery");
            Some(*node_id)
        } else {
            None
        }
    }
    fn no_room_node(&self) -> Option<NodeId> {
        if let Self::NoRoom { node_id, error } = self {
            debug!(%node_id, %error, "replica waits for disk space");
            Some(*node_id)
        } else {
            None
        }
    }
    fn from_remote_error(node_id: NodeId, error: ClusterError) -> Self {
        if let ClusterError::NoRoom(error) = error {
            Self::NoRoom { node_id, error }
        } else if let ClusterError::IndexPoisoned(error) = error {
            Self::IndexPoisoned { node_id, error }
        } else if is_replica_fencing_refusal(&error) {
            Self::Fenced {
                node_id,
                error: error.to_string(),
            }
        } else {
            Self::Failure {
                node_id,
                error: error.to_string(),
            }
        }
    }

    fn is_success(&self) -> bool {
        matches!(
            self,
            ReplicaResult::Success { .. } | ReplicaResult::Superseded { .. }
        )
    }

    fn node_id(&self) -> NodeId {
        match self {
            ReplicaResult::Success { node_id, .. }
            | ReplicaResult::Superseded { node_id, .. }
            | ReplicaResult::Failure { node_id, .. }
            | ReplicaResult::EpochMismatch { node_id }
            | ReplicaResult::Fenced { node_id, .. }
            | ReplicaResult::IndexPoisoned { node_id, .. }
            | ReplicaResult::NoRoom { node_id, .. } => *node_id,
        }
    }
}

/// Keep an explicit refusal distinct from failures that hinted handoff repairs.
fn is_replica_fencing_refusal(error: &ClusterError) -> bool {
    matches!(
        error,
        ClusterError::ReplicaFenced(_) | ClusterError::PlacementGenerationFenced { .. }
    )
}

/// Checks every layout's acknowledgement requirement.
fn require_write_rule(
    rule: &WriteRule,
    acked: &[NodeId],
    no_room: &[NodeId],
) -> Result<(), ClusterError> {
    match rule.unmet(acked) {
        Some((needed, achieved)) => Err(rule_failure(rule, acked, no_room, needed, achieved)),
        None => Ok(()),
    }
}

fn local_quorum_storage_error(error: s4_core::StorageError) -> ClusterError {
    match ClusterError::from_storage(error) {
        ClusterError::NoRoom(reason) => ClusterError::InsufficientCapacity(reason),
        other => other,
    }
}

fn rule_failure(
    rule: &WriteRule,
    acked: &[NodeId],
    no_room: &[NodeId],
    needed: u8,
    achieved: u8,
) -> ClusterError {
    if rule.no_room_in_unmet(acked, no_room) {
        ClusterError::InsufficientCapacity(
            "a required replica refused physical disk admission".into(),
        )
    } else {
        ClusterError::QuorumNotMet { needed, achieved }
    }
}

/// The stage a write of `decision` carries to the replicas: the stage of
/// moving bucket metadata it was placed by, 0 for any other key.
fn stage_on_wire(decision: &PlacementDecision) -> u32 {
    decision.bucket_metadata_stage.map_or(0, |stage| u32::from(stage.number()))
}

/// The newest version that outranked an operation on a replica that
/// answered, if any did.
fn superseded_by(results: &[ReplicaResult]) -> Option<HlcTimestamp> {
    results
        .iter()
        .filter_map(|result| match result {
            ReplicaResult::Superseded { by, .. } => Some(*by),
            _ => None,
        })
        .max()
}

fn compute_sha256(data: &[u8]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().to_vec()
}

/// Refuses a write of the cluster's control state at `hlc` outside the
/// window of its lease's epoch before any replica is asked: this node's clock
/// ran past the epoch's ceiling, and the lease with it.
fn check_window(fence: Option<&LeaseFence>, hlc: HlcTimestamp) -> Result<(), ClusterError> {
    match fence {
        Some(fence) if !fence.admits_hlc(hlc) => Err(ClusterError::Unavailable(format!(
            "IAM lease epoch {} ran out before the change was written",
            fence.epoch
        ))),
        _ => Ok(()),
    }
}

/// Whether the local replica takes a write at `hlc` under `fence`, when it
/// fences the writes of the key's class at all.
async fn admit_local(
    keeper: Option<Arc<IamLeaseKeeper>>,
    fence: Option<&LeaseFence>,
    hlc: HlcTimestamp,
) -> Result<Option<crate::iam_lease::Admitted>, Refusal> {
    match keeper {
        Some(keeper) => keeper.admit(fence, hlc).await.map(Some),
        None => Ok(None),
    }
}

/// The local replica's refusal of a write made outside the lease.
fn refused_locally(node_id: NodeId, refusal: Refusal) -> ReplicaResult {
    ReplicaResult::Failure {
        node_id,
        error: format!("local replica: {refusal}"),
    }
}

/// Leaves `hint` for a replica whose own write or delete did not land.
///
/// Decided by the replica's own outcome, whenever it arrives: a replica that
/// answers after the client already has its quorum is not behind, and one
/// that fails or times out is, whether or not the quorum was met without it.
/// Fencing is not hinted. The local replica gets here only for typed NoRoom:
/// space can be reclaimed later and delivery uses LocalReplica, without self-RPC.
fn hint_if_failed(hints: &Arc<HintedHandoffManager>, outcome: &ReplicaResult, hint: HintEntry) {
    if let ReplicaResult::Failure { node_id, .. }
    | ReplicaResult::NoRoom { node_id, .. }
    | ReplicaResult::IndexPoisoned { node_id, .. } = outcome
    {
        hints.store_in_background(*node_id, hint);
    }
}

/// Queue missed multipart work, including NoRoom, while fencing stays unhinted.
/// Whether a multipart operation that missed its write rule answers
/// `NoSuchUpload`: only when no replica took it and one has no such upload.
/// Once a replica took it the upload exists, and the client is told to try
/// again (503) rather than that it does not (404) — a completion may already
/// have closed the upload on the replicas that took it.
fn upload_not_found(acked: &[NodeId], results: &[MultipartReplicaResult]) -> bool {
    acked.is_empty()
        && !results
            .iter()
            .any(|r| r.no_room_node().is_some() || r.poisoned_node().is_some())
        && results.iter().any(MultipartReplicaResult::is_no_such_upload)
}

fn hint_multipart_if_failed(
    hints: &Arc<HintedHandoffManager>,
    outcome: &MultipartReplicaResult,
    hint: HintEntry,
) {
    if let Some(node_id) = outcome.hint_target() {
        hints.store_in_background(node_id, hint);
    } else if let MultipartReplicaResult::Fenced { node_id, error } = outcome {
        debug!(%node_id, %error, "multipart admission refused; repair hint not queued");
    }
}

fn compute_native_multipart_etag(parts: &[MultipartPartRecord]) -> String {
    let mut ctx = md5::Context::new();
    for part in parts {
        ctx.consume(part.etag_md5_bytes);
    }
    let hash = ctx.compute();
    format!("{:x}-{}", hash, parts.len())
}

fn validate_cluster_manifest_parts(
    upload_id: &str,
    manifest_parts: &[(u32, String)],
    all_parts: &[MultipartPartRecord],
) -> Result<Vec<MultipartPartRecord>, ClusterError> {
    let mut selected_parts = Vec::with_capacity(manifest_parts.len());
    for (part_number, etag) in manifest_parts {
        let Some(stored) = all_parts.iter().find(|part| part.part_number == *part_number) else {
            return Err(ClusterError::InvalidMultipartPart {
                upload_id: upload_id.to_string(),
                message: format!("part {part_number} is missing on replica"),
            });
        };
        if stored.etag_md5_hex != *etag {
            return Err(ClusterError::InvalidMultipartPart {
                upload_id: upload_id.to_string(),
                message: format!(
                    "part {part_number} ETag mismatch: manifest={etag}, stored={}",
                    stored.etag_md5_hex
                ),
            });
        }
        selected_parts.push(stored.clone());
    }

    if selected_parts.is_empty() {
        return Err(ClusterError::InvalidMultipartPart {
            upload_id: upload_id.to_string(),
            message: "no selected parts".to_string(),
        });
    }

    const MIN_PART_SIZE: u64 = 5 * 1024 * 1024;
    if selected_parts.len() > 1 {
        for part in &selected_parts[..selected_parts.len() - 1] {
            if part.size < MIN_PART_SIZE {
                return Err(ClusterError::MultipartPartTooSmall {
                    part_number: part.part_number,
                    size: part.size,
                });
            }
        }
    }

    Ok(selected_parts)
}

fn split_bytes_for_stream(bytes: Bytes) -> Vec<Bytes> {
    if bytes.len() <= MULTIPART_RPC_CHUNK_SIZE {
        return vec![bytes];
    }

    let mut chunks = Vec::with_capacity(bytes.len().div_ceil(MULTIPART_RPC_CHUNK_SIZE));
    let mut remaining = bytes;
    while !remaining.is_empty() {
        let next_len = remaining.len().min(MULTIPART_RPC_CHUNK_SIZE);
        chunks.push(remaining.split_to(next_len));
    }
    chunks
}

async fn fanout_multipart_piece(
    piece: Bytes,
    local_senders: &[tokio::sync::mpsc::Sender<Result<Bytes, io::Error>>],
    remote_senders: &[tokio::sync::mpsc::Sender<proto::UploadMultipartPartReplicaChunk>],
) {
    for sender in local_senders {
        let _ = sender.send(Ok(piece.clone())).await;
    }

    if remote_senders.is_empty() {
        return;
    }

    let payload = piece.to_vec();
    for sender in remote_senders {
        let msg = proto::UploadMultipartPartReplicaChunk {
            payload: Some(proto::upload_multipart_part_replica_chunk::Payload::Data(
                payload.clone(),
            )),
        };
        let _ = sender.send(msg).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn disk_admission_rule_uses_only_the_unmet_requirement() {
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let rule = WriteRule::quorum(&nodes, 2);
        for (acks, refusals, expect_space) in [
            (vec![nodes[0], nodes[1]], vec![nodes[2]], false),
            (vec![nodes[0]], vec![nodes[1]], true),
            (vec![], vec![nodes[0]], true),
            (vec![nodes[0]], vec![], false),
        ] {
            let result = require_write_rule(&rule, &acks, &refusals);
            if rule.met(&acks) {
                assert!(result.is_ok());
            } else {
                assert_eq!(
                    matches!(result, Err(ClusterError::InsufficientCapacity(_))),
                    expect_space
                );
            }
        }
        let joint = WriteRule::all(vec![
            crate::placement::WriteRequirement {
                nodes: vec![NodeId(1), NodeId(2)],
                count: 1,
            },
            crate::placement::WriteRequirement {
                nodes: vec![NodeId(3), NodeId(4)],
                count: 2,
            },
        ]);
        assert!(matches!(
            require_write_rule(&joint, &[NodeId(1), NodeId(3)], &[NodeId(2)]),
            Err(ClusterError::QuorumNotMet { .. })
        ));
        assert!(matches!(
            require_write_rule(&joint, &[NodeId(1), NodeId(3)], &[NodeId(4)]),
            Err(ClusterError::InsufficientCapacity(_))
        ));
        let mixed = vec![
            MultipartReplicaResult::NoRoom {
                node_id: NodeId(1),
                error: "space".into(),
            },
            MultipartReplicaResult::Failure {
                node_id: NodeId(2),
                error: "NoSuchUpload".into(),
            },
        ];
        assert!(!upload_not_found(&[], &mixed));
    }

    #[tokio::test(start_paused = true)]
    async fn disk_admission_does_not_stop_collection_at_the_first_no_room() {
        let (coordinator, _dir) = setup_single_node();
        let handles = vec![
            tokio::spawn(async {
                ReplicaResult::Success {
                    node_id: NodeId(1),
                    etag: "ok".into(),
                }
            }),
            tokio::spawn(async {
                ReplicaResult::NoRoom {
                    node_id: NodeId(2),
                    error: "space".into(),
                }
            }),
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                ReplicaResult::Success {
                    node_id: NodeId(3),
                    etag: "ok".into(),
                }
            }),
        ];
        let rule = WriteRule::quorum(&[NodeId(1), NodeId(2), NodeId(3)], 2);
        let results = coordinator.collect_quorum_results(handles, &rule).await.unwrap();
        let acked: Vec<_> =
            results.iter().filter(|r| r.is_success()).map(|r| r.node_id()).collect();
        assert!(rule.met(&acked));
    }

    use crate::coordinator::test_pool::controlled_disk as disk_guard;

    #[tokio::test]
    async fn disk_admission_unary_and_streamed_rpc_refuse_without_poisoning_idempotency_and_retry_succeeds(
    ) {
        use crate::coordinator::test_pool::{at, TestPool, BUCKET};
        let metrics = crate::test_metrics::TestMetrics::install();
        let (guard, source) = disk_guard().await;
        let pool = TestPool::start_with_guards(29210, [None, None, Some(guard.clone())]).await;
        let request = proto::WriteBlobRequest {
            bucket: BUCKET.into(),
            key: "retry".into(),
            data: b"confirmed".to_vec(),
            content_type: "text/plain".into(),
            content_hash: compute_sha256(b"confirmed"),
            operation_id: 123u128.to_be_bytes().to_vec(),
            hlc: Some(at(10).to_proto()),
            topology_epoch: pool.epoch(),
            ..Default::default()
        };
        let response = pool.rpc_client.send_write(NodeId(3), request.clone()).await.unwrap();
        assert!(
            response.no_room
                && !response.success
                && !response.epoch_mismatch
                && !response.stage_fenced
                && !response.lease_fenced
                && response.superseded_by.is_none()
        );
        let chunks = vec![
            proto::WriteBlobChunk {
                payload: Some(proto::write_blob_chunk::Payload::Header(
                    proto::WriteBlobHeader {
                        bucket: BUCKET.into(),
                        key: "retry".into(),
                        content_type: "text/plain".into(),
                        total_size: 9,
                        operation_id: request.operation_id.clone(),
                        hlc: request.hlc.clone(),
                        topology_epoch: pool.epoch(),
                        ..Default::default()
                    },
                )),
            },
            proto::WriteBlobChunk {
                payload: Some(proto::write_blob_chunk::Payload::Data(
                    b"confirmed".to_vec(),
                )),
            },
        ];
        let response = pool
            .rpc_client
            .send_write_stream(NodeId(3), tokio_stream::iter(chunks))
            .await
            .unwrap();
        assert!(response.no_room && !response.success && response.superseded_by.is_none());
        assert_eq!(
            metrics.value("s4_disk_write_refused_total", &[("path", "replica")]),
            Some(2.0)
        );
        assert!(pool.storage(3).head_object(BUCKET, "retry").await.is_err());
        source.0.store(12 * 1024 * 1024, std::sync::atomic::Ordering::SeqCst);
        guard.refresh().await.unwrap();
        assert!(pool.rpc_client.send_write(NodeId(3), request.clone()).await.unwrap().success);
        source.0.store(0, std::sync::atomic::Ordering::SeqCst);
        guard.refresh().await.unwrap();
        assert!(pool.rpc_client.send_write(NodeId(3), request).await.unwrap().success);
        assert_eq!(
            pool.storage(3).get_object(BUCKET, "retry").await.unwrap().0,
            b"confirmed"
        );
    }

    #[tokio::test]
    async fn disk_admission_fresh_full_can_refuse_before_fanout_but_stale_is_unknown_and_reclaim_is_allowed(
    ) {
        use crate::coordinator::test_pool::{Replica, TestPool, BUCKET};
        use s4_core::storage::disk_guard::DiskSpaceState;
        let pool = TestPool::start(Replica::Up, Replica::Up, 29180).await;
        let dir = tempfile::tempdir().unwrap();
        let coordinator = pool.write_coordinator(dir.path());
        for node in [NodeId(2), NodeId(3)] {
            pool.gossip.set_disk_for_testing(node, DiskSpaceState::Full, Duration::ZERO);
        }
        assert!(matches!(
            coordinator
                .write(
                    BUCKET,
                    "early-full",
                    b"untouched",
                    "text/plain",
                    &HashMap::new()
                )
                .await,
            Err(ClusterError::InsufficientCapacity(_))
        ));
        for node in 1..=3 {
            assert!(pool.storage(node).head_object(BUCKET, "early-full").await.is_err());
            assert_eq!(coordinator.hints.pending(NodeId(node)).await, 0);
        }
        coordinator.delete(BUCKET, "early-full").await.unwrap();
        // Hints may be scheduled asynchronously only for attempted operations.
        for node in [NodeId(2), NodeId(3)] {
            pool.gossip
                .set_disk_for_testing(node, DiskSpaceState::Full, Duration::from_secs(61));
        }
        coordinator
            .write(
                BUCKET,
                "stale-full",
                b"confirmed",
                "text/plain",
                &HashMap::new(),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn disk_admission_one_full_replica_keeps_hints_across_two_passes_and_releases_them_after_reclaim(
    ) {
        use crate::coordinator::test_pool::{TestPool, BUCKET};
        let (guard, source) = disk_guard().await;
        let pool = TestPool::start_with_guards(29100, [None, None, Some(guard.clone())]).await;
        let dir = tempfile::tempdir().unwrap();
        let coordinator = pool.write_coordinator(dir.path());
        coordinator
            .write(
                BUCKET,
                "disk-key",
                b"confirmed",
                "text/plain",
                &HashMap::new(),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while coordinator.hints.pending(NodeId(3)).await == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let saved = coordinator.hints.hints_for(NodeId(3)).await;
        let delivery = crate::hints::HintDelivery::new(
            Arc::new(pool.read_coordinator()),
            pool.rpc_client.clone(),
            pool.gossip.clone(),
            NodeId(1),
            1,
        )
        .with_settle_time(Duration::ZERO);
        for _ in 0..2 {
            coordinator.hints.deliver(&delivery).await;
            assert_eq!(coordinator.hints.hints_for(NodeId(3)).await, saved);
        }
        let restarted = Arc::new(HintedHandoffManager::new(
            HintedHandoffConfig::new(dir.path()),
            pool.rpc_client.clone(),
        ));
        assert_eq!(restarted.hints_for(NodeId(3)).await, saved);
        source.0.store(12 * 1024 * 1024, std::sync::atomic::Ordering::SeqCst);
        guard.refresh().await.unwrap();
        restarted.deliver(&delivery).await;
        assert_eq!(restarted.pending(NodeId(3)).await, 0);
        assert_eq!(
            pool.storage(3).get_object(BUCKET, "disk-key").await.unwrap().0,
            b"confirmed"
        );
    }

    #[tokio::test]
    async fn disk_admission_local_no_room_is_hinted_and_delivered_without_self_rpc() {
        use crate::coordinator::test_pool::{TestPool, BUCKET};
        let (guard, source) = disk_guard().await;
        let pool = TestPool::start_with_guards(29120, [Some(guard.clone()), None, None]).await;
        let dir = tempfile::tempdir().unwrap();
        let coordinator = pool.write_coordinator(dir.path());
        coordinator
            .write(
                BUCKET,
                "local-full",
                b"confirmed remotely",
                "text/plain",
                &HashMap::new(),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while coordinator.hints.pending(NodeId(1)).await == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let local = crate::repair::reconcile::LocalReplica {
            write: Arc::new(crate::replica::ReplicaWriteHandler::new(
                pool.storage(1).clone(),
                Arc::new(crate::IdempotencyTracker::new()),
                1,
            )),
            read: Arc::new(crate::replica::ReplicaReadHandler::new(
                pool.storage(1).clone(),
                1,
            )),
        };
        let delivery = crate::hints::HintDelivery::new(
            Arc::new(pool.read_coordinator()),
            pool.rpc_client.clone(),
            pool.gossip.clone(),
            NodeId(1),
            1,
        )
        .with_local_replica(local)
        .with_settle_time(Duration::ZERO);
        coordinator.hints.deliver(&delivery).await;
        assert!(coordinator.hints.pending(NodeId(1)).await > 0);
        source.0.store(12 * 1024 * 1024, std::sync::atomic::Ordering::SeqCst);
        guard.refresh().await.unwrap();
        coordinator.hints.deliver(&delivery).await;
        assert_eq!(coordinator.hints.pending(NodeId(1)).await, 0);
        assert_eq!(
            pool.storage(1).get_object(BUCKET, "local-full").await.unwrap().0,
            b"confirmed remotely"
        );
    }

    #[tokio::test]
    async fn disk_admission_reconcile_defers_and_does_not_confirm_a_full_receiver() {
        use crate::coordinator::test_pool::{at, TestPool, BUCKET};
        use crate::repair::reconcile::{KeyRef, Settled};
        let (guard, source) = disk_guard().await;
        let pool = TestPool::start_with_guards(29130, [None, None, Some(guard.clone())]).await;
        for node in 1..=2 {
            pool.put(node, "repair-full", b"confirmed", at(10)).await;
        }
        assert!(matches!(
            pool.reconciler()
                .settle(
                    KeyRef {
                        bucket: BUCKET,
                        key: "repair-full"
                    },
                    &[NodeId(1), NodeId(3)],
                    Duration::MAX
                )
                .await,
            Settled::DeferredNoRoom(_)
        ));
        assert!(pool.storage(3).head_object(BUCKET, "repair-full").await.is_err());
        source.0.store(12 * 1024 * 1024, std::sync::atomic::Ordering::SeqCst);
        guard.refresh().await.unwrap();
        assert_eq!(
            pool.reconciler()
                .settle(
                    KeyRef {
                        bucket: BUCKET,
                        key: "repair-full"
                    },
                    &[NodeId(1), NodeId(3)],
                    Duration::MAX
                )
                .await,
            Settled::InStep
        );
    }

    #[tokio::test]
    async fn disk_admission_read_repair_queues_hint_without_counting_failure_or_success() {
        use crate::coordinator::test_pool::{at, TestPool, BUCKET};
        use crate::repair::read_repair::{ReadRepairService, Repair, RepairTask};
        let (guard, source) = disk_guard().await;
        let pool = TestPool::start_with_guards(29190, [None, None, Some(guard.clone())]).await;
        for node in [1, 2] {
            pool.put(node, "read-full", b"confirmed", at(10)).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let coordinator = pool.write_coordinator(dir.path());
        let worker = ReadRepairService::start_with_capacity(pool.rpc_client.clone(), 16)
            .with_hinted_handoff(coordinator.hints.clone());
        worker.submit(RepairTask {
            target_node: NodeId(3),
            bucket: BUCKET.into(),
            key: "read-full".into(),
            hlc: at(10),
            topology_epoch: pool.epoch(),
            repair: Repair::Copy {
                data: b"confirmed".to_vec(),
                etag: "confirmed".into(),
                content_hash: compute_sha256(b"confirmed"),
                content_type: "text/plain".into(),
                metadata: HashMap::new(),
                version_id: None,
            },
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while coordinator.hints.pending(NodeId(3)).await == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(worker.repairs_completed(), 0);
        assert_eq!(worker.repairs_failed(), 0);
        assert!(pool.storage(3).head_object(BUCKET, "read-full").await.is_err());
        source.0.store(12 * 1024 * 1024, std::sync::atomic::Ordering::SeqCst);
        guard.refresh().await.unwrap();
        let delivery = crate::hints::HintDelivery::new(
            Arc::new(pool.read_coordinator()),
            pool.rpc_client.clone(),
            pool.gossip.clone(),
            NodeId(1),
            pool.epoch(),
        )
        .with_settle_time(Duration::ZERO);
        coordinator.hints.deliver(&delivery).await;
        assert_eq!(coordinator.hints.pending(NodeId(3)).await, 0);
        assert_eq!(
            pool.storage(3).get_object(BUCKET, "read-full").await.unwrap().0,
            b"confirmed"
        );
    }

    #[tokio::test]
    async fn disk_admission_two_full_replicas_return_capacity_error_but_delete_can_use_reclaim() {
        use crate::coordinator::test_pool::{TestPool, BUCKET};
        let (guard2, _) = disk_guard().await;
        let (guard3, _) = disk_guard().await;
        let pool = TestPool::start_with_guards(29110, [None, Some(guard2), Some(guard3)]).await;
        let dir = tempfile::tempdir().unwrap();
        let coordinator = pool.write_coordinator(dir.path());
        assert!(matches!(
            coordinator
                .write(
                    BUCKET,
                    "disk-key",
                    b"partial",
                    "text/plain",
                    &HashMap::new()
                )
                .await,
            Err(ClusterError::InsufficientCapacity(_))
        ));
        assert!(coordinator.delete(BUCKET, "disk-key").await.is_ok());
    }

    use crate::config::PoolConfig;
    use crate::gossip::GossipHandle;
    use crate::hints::HintedHandoffConfig;
    use crate::identity::NodeAddr;
    use crate::placement::bucket_placement::BucketPlacement;
    use crate::placement::PlacementRouter;
    use crate::rpc::NodeClientConfig;
    use s4_core::types::StorageClass;

    #[test]
    fn replica_admission_refusals_are_not_acknowledgements_or_hint_targets() {
        for error in [
            ClusterError::ReplicaFenced("placement refused".into()),
            ClusterError::PlacementGenerationFenced {
                coordinator: 0,
                minimum: 2,
            },
        ] {
            let outcome = ReplicaResult::from_remote_error(NodeId(2), error);
            assert!(matches!(outcome, ReplicaResult::Fenced { .. }));
            assert!(!outcome.is_success());
            assert_eq!(outcome.node_id(), NodeId(2));
        }
        for error in [
            ClusterError::ReplicaFenced("multipart refused".into()),
            ClusterError::PlacementGenerationFenced {
                coordinator: 0,
                minimum: 2,
            },
        ] {
            let outcome = MultipartReplicaResult::from_remote_error(NodeId(2), error);
            assert!(matches!(outcome, MultipartReplicaResult::Fenced { .. }));
            assert!(!outcome.is_success());
            assert_eq!(outcome.node_id(), NodeId(2));
            assert_eq!(outcome.hint_target(), None);
        }
        let ordinary = MultipartReplicaResult::from_remote_error(
            NodeId(2),
            ClusterError::Rpc("connection lost".into()),
        );
        assert_eq!(ordinary.hint_target(), Some(NodeId(2)));
    }

    fn setup_single_node() -> (QuorumWriteCoordinator, tempfile::TempDir) {
        let tmp = tempfile::tempdir().unwrap();
        let node_id = NodeId(1);
        let gossip = Arc::new(GossipHandle::new_for_testing(Default::default()));
        let rpc_client = Arc::new(NodeClient::new(gossip.clone(), NodeClientConfig::default()));
        let router = Arc::new(PlacementRouter::single_node(node_id));
        let clock = Arc::new(HybridClock::new(node_id));
        let hint_config = HintedHandoffConfig::new(tmp.path());
        let hints = Arc::new(HintedHandoffManager::new(hint_config, rpc_client.clone()));
        let storage = Arc::new(MockStorage::default());

        let config = ClusterConfig::default();
        let coordinator = QuorumWriteCoordinator::new(
            node_id,
            storage,
            rpc_client,
            router,
            clock,
            hints,
            &config,
            WriteTimeouts::default(),
        );

        (coordinator, tmp)
    }

    fn setup_pool_storage_class(
        storage_class: StorageClass,
    ) -> (QuorumWriteCoordinator, tempfile::TempDir, PoolId) {
        let tmp = tempfile::tempdir().unwrap();
        let node_id = NodeId(1);
        let pool_id = PoolId::new(7);
        let grpc_addr = "127.0.0.1:19001".parse().unwrap();
        let gossip = Arc::new(GossipHandle::new_for_testing(Default::default()));
        let rpc_client = Arc::new(NodeClient::new(gossip.clone(), NodeClientConfig::default()));
        let clock = Arc::new(HybridClock::new(node_id));
        let hint_config = HintedHandoffConfig::new(tmp.path());
        let hints = Arc::new(HintedHandoffManager::new(hint_config, rpc_client.clone()));
        let storage = Arc::new(MockStorage::default());
        let config = ClusterConfig {
            pools: vec![PoolConfig {
                pool_id,
                name: "ec-pool".to_string(),
                nodes: vec![NodeAddr {
                    grpc_addr,
                    http_addr: "127.0.0.1:9001".parse().unwrap(),
                    gossip_addr: "127.0.0.1:19002".parse().unwrap(),
                }],
                replication_factor: Some(1),
                write_quorum: Some(1),
                read_quorum: Some(1),
                storage_class,
            }],
            default_replication_factor: 1,
            default_write_quorum: 1,
            default_read_quorum: 1,
            ..ClusterConfig::default()
        };
        let resolver = HashMap::from([(grpc_addr, node_id)]);
        let router = Arc::new(
            PlacementRouter::new(&config, node_id, BucketPlacement::new(), &resolver).unwrap(),
        );

        let coordinator = QuorumWriteCoordinator::new(
            node_id,
            storage,
            rpc_client,
            router,
            clock,
            hints,
            &config,
            WriteTimeouts::default(),
        );

        (coordinator, tmp, pool_id)
    }

    #[test]
    fn metadata_with_pool_storage_class_overrides_reserved_key() {
        let (coordinator, _tmp, pool_id) = setup_pool_storage_class(StorageClass::ErasureCoded);
        let metadata = HashMap::from([
            (
                S4_STORAGE_CLASS_METADATA_KEY.to_string(),
                StorageClass::Standard.as_metadata_value().to_string(),
            ),
            ("x-amz-meta-owner".to_string(), "alice".to_string()),
        ]);

        let metadata = coordinator.metadata_with_pool_storage_class(pool_id, &metadata);

        assert_eq!(
            metadata.get(S4_STORAGE_CLASS_METADATA_KEY).map(String::as_str),
            Some(StorageClass::ErasureCoded.as_metadata_value())
        );
        assert_eq!(
            metadata.get("x-amz-meta-owner").map(String::as_str),
            Some("alice")
        );
    }

    #[tokio::test]
    async fn single_node_write_bypasses_quorum() {
        let (coordinator, _tmp) = setup_single_node();
        let result = coordinator
            .write(
                "test-bucket",
                "key.txt",
                b"hello",
                "text/plain",
                &HashMap::new(),
            )
            .await
            .unwrap();

        assert_eq!(result.replicas_acked, 1);
        assert_eq!(result.replicas_total, 1);
        assert_eq!(result.etag, "\"mock-etag\"");
    }

    #[tokio::test]
    async fn single_node_delete_bypasses_quorum() {
        let (coordinator, _tmp) = setup_single_node();
        let result = coordinator.delete("test-bucket", "key.txt").await.unwrap();
        assert_eq!(result.replicas_acked, 1);
        assert_eq!(result.replicas_total, 1);
    }

    #[test]
    fn compute_sha256_produces_32_bytes() {
        let hash = compute_sha256(b"hello world");
        assert_eq!(hash.len(), 32);
    }

    #[test]
    fn write_timeouts_default() {
        let t = WriteTimeouts::default();
        assert_eq!(t.quorum_timeout, Duration::from_secs(60));
        assert_eq!(t.replica_write_timeout, Duration::from_secs(60));
    }

    #[tokio::test]
    async fn collect_quorum_results_returns_after_quorum() {
        let (coordinator, _tmp) = setup_single_node();
        let handles = vec![
            tokio::spawn(async {
                ReplicaResult::Success {
                    node_id: NodeId(1),
                    etag: "etag-1".to_string(),
                }
            }),
            tokio::spawn(async {
                ReplicaResult::Success {
                    node_id: NodeId(2),
                    etag: "etag-2".to_string(),
                }
            }),
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                ReplicaResult::Success {
                    node_id: NodeId(3),
                    etag: "etag-3".to_string(),
                }
            }),
        ];

        let results = tokio::time::timeout(
            Duration::from_secs(1),
            coordinator.collect_quorum_results(
                handles,
                &WriteRule::quorum(&[NodeId(1), NodeId(2), NodeId(3)], 2),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(results.iter().filter(|r| r.is_success()).count(), 2);
    }

    #[tokio::test]
    async fn multipart_collection_waits_for_both_generation_quorums() {
        let (coordinator, _tmp) = setup_single_node();
        let handles = [1u128, 2, 4, 5]
            .into_iter()
            .map(|n| {
                tokio::spawn(async move {
                    if n > 3 {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    MultipartReplicaResult::Success {
                        node_id: NodeId(n),
                        etag: String::new(),
                        part_record: None,
                    }
                })
            })
            .collect();
        let joint = WriteRule::all(vec![
            crate::placement::WriteRequirement {
                nodes: vec![NodeId(1), NodeId(2), NodeId(3)],
                count: 2,
            },
            crate::placement::WriteRequirement {
                nodes: vec![NodeId(4), NodeId(5), NodeId(6)],
                count: 2,
            },
        ]);
        let results = coordinator
            .collect_multipart_results(handles, &joint, Duration::from_secs(1))
            .await
            .unwrap();
        let acked: Vec<_> = results
            .iter()
            .filter(|r| r.is_success())
            .map(MultipartReplicaResult::node_id)
            .collect();
        assert!(
            joint.met(&acked),
            "multipart returned before the new generation acknowledged: {acked:?}"
        );
    }

    #[tokio::test]
    async fn collect_multipart_results_accepts_any_quorum() {
        let (coordinator, _tmp) = setup_single_node();
        let handles = vec![
            tokio::spawn(async {
                MultipartReplicaResult::Failure {
                    node_id: NodeId(1),
                    error: "temporary failure".to_string(),
                }
            }),
            tokio::spawn(async {
                MultipartReplicaResult::Success {
                    node_id: NodeId(2),
                    etag: "etag-2".to_string(),
                    part_record: None,
                }
            }),
            tokio::spawn(async {
                MultipartReplicaResult::Success {
                    node_id: NodeId(3),
                    etag: "etag-3".to_string(),
                    part_record: None,
                }
            }),
        ];

        let results = tokio::time::timeout(
            Duration::from_secs(1),
            coordinator.collect_multipart_results(
                handles,
                &WriteRule::quorum(&[NodeId(1), NodeId(2), NodeId(3)], 2),
                Duration::from_secs(60),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        let success_nodes: Vec<_> = results
            .iter()
            .filter(|r| r.is_success())
            .map(MultipartReplicaResult::node_id)
            .collect();
        assert_eq!(success_nodes, vec![NodeId(2), NodeId(3)]);
    }

    #[tokio::test]
    async fn collect_multipart_inspections_waits_beyond_first_success_quorum() {
        let (coordinator, _tmp) = setup_single_node();
        let handles = vec![
            tokio::spawn(async {
                MultipartInspectResult::Success(Box::new(sample_inspection(NodeId(1), Vec::new())))
            }),
            tokio::spawn(async {
                MultipartInspectResult::Success(Box::new(sample_inspection(NodeId(2), Vec::new())))
            }),
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                MultipartInspectResult::Success(Box::new(sample_inspection(NodeId(3), Vec::new())))
            }),
        ];

        let results = tokio::time::timeout(
            Duration::from_secs(1),
            coordinator.collect_multipart_inspections(handles, 2),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(results.iter().filter(|r| r.is_success()).count(), 3);
    }

    #[test]
    fn validate_cluster_manifest_rejects_missing_part() {
        let err = validate_cluster_manifest_parts("upload-1", &[(1, "etag".to_string())], &[])
            .unwrap_err();
        assert!(matches!(err, ClusterError::InvalidMultipartPart { .. }));
    }

    #[test]
    fn validate_cluster_manifest_rejects_small_non_final_part() {
        let parts = vec![
            sample_part("upload-1", 1, 1024, [1u8; 16]),
            sample_part("upload-1", 2, 5 * 1024 * 1024, [2u8; 16]),
        ];
        let manifest = vec![
            (1, parts[0].etag_md5_hex.clone()),
            (2, parts[1].etag_md5_hex.clone()),
        ];

        let err = validate_cluster_manifest_parts("upload-1", &manifest, &parts).unwrap_err();
        assert!(matches!(err, ClusterError::MultipartPartTooSmall { .. }));
    }

    fn sample_part(
        upload_id: &str,
        part_number: u32,
        size: u64,
        etag_md5_bytes: [u8; 16],
    ) -> MultipartPartRecord {
        let physical_hash = [part_number as u8; 32];
        MultipartPartRecord {
            upload_id: upload_id.to_string(),
            part_number,
            size,
            etag_md5_hex: format!("{part_number:032x}"),
            etag_md5_bytes,
            physical_hash,
            blob_id: s4_core::types::composite::BlobId::from_content_hash(physical_hash),
            crc32: part_number,
            created_at: 0,
        }
    }

    fn sample_inspection(
        node_id: NodeId,
        parts: Vec<MultipartPartRecord>,
    ) -> MultipartReplicaInspection {
        MultipartReplicaInspection {
            node_id,
            session: MultipartUploadSession {
                upload_id: "upload-1".to_string(),
                bucket: "test-bucket".to_string(),
                key: "object.bin".to_string(),
                content_type: "application/octet-stream".to_string(),
                metadata: HashMap::new(),
                state: MultipartUploadState::Open,
                created_at: 0,
                updated_at: 0,
            },
            parts,
            key_hlc: None,
        }
    }

    /// Minimal mock for unit tests.
    /// Storage that takes every write and delete, or, when it `refuses`,
    /// none of them.
    #[derive(Default)]
    struct MockStorage {
        refuses: bool,
    }

    impl MockStorage {
        fn refusing() -> Self {
            Self { refuses: true }
        }

        fn check(&self) -> Result<(), s4_core::StorageError> {
            if self.refuses {
                return Err(s4_core::StorageError::Io(std::io::Error::other(
                    "disk refuses",
                )));
            }
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl StorageEngine for MockStorage {
        async fn put_object(
            &self,
            _bucket: &str,
            _key: &str,
            _data: &[u8],
            _content_type: &str,
            _metadata: &HashMap<String, String>,
        ) -> Result<String, s4_core::StorageError> {
            self.check()?;
            Ok("\"mock-etag\"".into())
        }
        async fn get_object(
            &self,
            _b: &str,
            _k: &str,
        ) -> Result<(Vec<u8>, s4_core::IndexRecord), s4_core::StorageError> {
            Err(s4_core::StorageError::ObjectNotFound { key: "mock".into() })
        }
        async fn delete_object(&self, _b: &str, _k: &str) -> Result<(), s4_core::StorageError> {
            self.check()
        }
        async fn tombstone_object(
            &self,
            _b: &str,
            _k: &str,
            _wall: u64,
            _logical: u32,
            _node: u128,
        ) -> Result<bool, s4_core::StorageError> {
            self.check()?;
            Ok(true)
        }
        async fn head_object(
            &self,
            _b: &str,
            _k: &str,
        ) -> Result<s4_core::IndexRecord, s4_core::StorageError> {
            Err(s4_core::StorageError::ObjectNotFound { key: "mock".into() })
        }
        async fn list_objects(
            &self,
            _b: &str,
            _p: &str,
            _m: usize,
        ) -> Result<Vec<(String, s4_core::IndexRecord)>, s4_core::StorageError> {
            Ok(vec![])
        }
        async fn list_objects_after(
            &self,
            _b: &str,
            _p: &str,
            _s: &str,
            _m: usize,
        ) -> Result<Vec<(String, s4_core::IndexRecord)>, s4_core::StorageError> {
            Ok(vec![])
        }
        async fn put_object_versioned(
            &self,
            _b: &str,
            _k: &str,
            _d: &[u8],
            _ct: &str,
            _m: &HashMap<String, String>,
            _vs: s4_core::VersioningStatus,
        ) -> Result<(String, Option<String>), s4_core::StorageError> {
            Ok(("\"mock-etag\"".into(), None))
        }
        async fn get_object_version(
            &self,
            _b: &str,
            _k: &str,
            _v: &str,
        ) -> Result<(Vec<u8>, s4_core::IndexRecord), s4_core::StorageError> {
            Err(s4_core::StorageError::ObjectNotFound { key: "mock".into() })
        }
        async fn delete_object_versioned(
            &self,
            _b: &str,
            _k: &str,
            _v: Option<&str>,
            _vs: s4_core::VersioningStatus,
        ) -> Result<s4_core::DeleteResult, s4_core::StorageError> {
            Ok(s4_core::DeleteResult {
                delete_marker: false,
                version_id: None,
            })
        }
        async fn head_object_version(
            &self,
            _b: &str,
            _k: &str,
            _v: &str,
        ) -> Result<s4_core::IndexRecord, s4_core::StorageError> {
            Err(s4_core::StorageError::ObjectNotFound { key: "mock".into() })
        }
        async fn list_object_versions(
            &self,
            _b: &str,
            _p: &str,
            _km: Option<&str>,
            _vm: Option<&str>,
            _m: usize,
        ) -> Result<s4_core::ListVersionsResult, s4_core::StorageError> {
            Ok(Default::default())
        }
        #[allow(clippy::too_many_arguments)]
        async fn put_object_with_retention(
            &self,
            _b: &str,
            _k: &str,
            _d: &[u8],
            _ct: &str,
            _m: &HashMap<String, String>,
            _vs: s4_core::VersioningStatus,
            _dr: Option<s4_core::types::DefaultRetention>,
        ) -> Result<(String, Option<String>), s4_core::StorageError> {
            Ok(("\"mock-etag\"".into(), None))
        }
        async fn update_object_metadata(
            &self,
            _b: &str,
            _k: &str,
            _v: &str,
            _r: s4_core::IndexRecord,
        ) -> Result<(), s4_core::StorageError> {
            Ok(())
        }
        async fn open_object_stream(
            &self,
            _b: &str,
            _k: &str,
            _opts: s4_core::ReadOptions,
        ) -> Result<s4_core::ObjectStream, s4_core::StorageError> {
            Err(s4_core::StorageError::ObjectNotFound { key: "mock".into() })
        }
        async fn open_object_version_stream(
            &self,
            _b: &str,
            _k: &str,
            _v: &str,
            _opts: s4_core::ReadOptions,
        ) -> Result<s4_core::ObjectStream, s4_core::StorageError> {
            Err(s4_core::StorageError::ObjectNotFound { key: "mock".into() })
        }
        async fn put_object_streaming(
            &self,
            _b: &str,
            _k: &str,
            _r: Box<dyn tokio::io::AsyncRead + Unpin + Send>,
            _cl: u64,
            _ct: &str,
            _m: &HashMap<String, String>,
            _e: &str,
        ) -> Result<s4_core::StreamingPutResult, s4_core::StorageError> {
            Ok(s4_core::StreamingPutResult {
                content_hash: [0u8; 32],
                crc32: 0,
                bytes_written: 0,
                etag: "\"mock-etag\"".into(),
            })
        }
    }

    // ---- Quorum operations, as the metrics count them ----

    use crate::test_metrics::TestMetrics;

    const OPS: &str = "s4_quorum_operations_total";

    /// Node 1 of a three-node pool, RF=3 and W=2, whose two peers gossip holds
    /// dead: a write reaches the local replica and nothing else.
    fn setup_three_nodes_two_dead() -> (QuorumWriteCoordinator, tempfile::TempDir) {
        use crate::gossip::NodeState;
        use crate::identity::{NodeCapacity, NodeMeta, NodeStatus};

        let tmp = tempfile::tempdir().unwrap();
        let local = NodeId(1);
        let addr = |n: u128| NodeAddr {
            grpc_addr: format!("127.0.0.1:{}", 19400 + n).parse().unwrap(),
            http_addr: format!("127.0.0.1:{}", 19500 + n).parse().unwrap(),
            gossip_addr: format!("127.0.0.1:{}", 19600 + n).parse().unwrap(),
        };
        let pool_id = PoolId::new(1);
        let config = ClusterConfig {
            pools: vec![PoolConfig {
                pool_id,
                name: "pool-1".to_string(),
                nodes: (1..=3).map(addr).collect(),
                replication_factor: Some(3),
                write_quorum: Some(2),
                read_quorum: Some(2),
                storage_class: StorageClass::Standard,
            }],
            default_replication_factor: 3,
            default_write_quorum: 2,
            default_read_quorum: 2,
            ..ClusterConfig::default()
        };
        let resolver: HashMap<_, _> = (1..=3).map(|n| (addr(n).grpc_addr, NodeId(n))).collect();
        let placement = BucketPlacement::from_entries([("bucket".to_string(), pool_id)]);
        let router = Arc::new(PlacementRouter::new(&config, local, placement, &resolver).unwrap());
        let members = (2..=3)
            .map(|n| {
                let state = NodeState {
                    meta: NodeMeta {
                        node_id: NodeId(n),
                        node_name: format!("node-{n}"),
                        addr: addr(n),
                        pool_id,
                        topology_epoch: 1,
                        protocol_version: 1,
                        capacity: NodeCapacity::default(),
                        started_at: 0,
                        s4_version: "0.1.0".into(),
                        edition: crate::identity::Edition::Community,
                    },
                    status: NodeStatus::Dead,
                    last_seen: std::time::Instant::now(),
                };
                (NodeId(n), state)
            })
            .collect();
        let gossip = Arc::new(GossipHandle::new_for_testing(members));
        let rpc_client = Arc::new(NodeClient::new(gossip.clone(), NodeClientConfig::default()));
        let hints = Arc::new(HintedHandoffManager::new(
            HintedHandoffConfig::new(tmp.path()),
            rpc_client.clone(),
        ));
        let coordinator = QuorumWriteCoordinator::new(
            local,
            Arc::new(MockStorage::default()),
            rpc_client,
            router,
            Arc::new(HybridClock::new(local)),
            hints,
            &config,
            WriteTimeouts::default(),
        );
        (coordinator, tmp)
    }

    /// Served for a request, an operation is the client's; outside that scope
    /// it is the node's own work, whoever calls the coordinator.
    #[tokio::test]
    async fn each_operation_is_counted_once_with_its_outcome_duration_and_origin() {
        let metrics = TestMetrics::install();
        let (coordinator, _tmp) = setup_single_node();

        crate::cluster_metrics::on_behalf_of_client(async {
            coordinator
                .write("bucket", "key", b"data", "text/plain", &HashMap::new())
                .await
                .expect("single-node write");
            coordinator.delete("bucket", "key").await.expect("single-node delete");
            // The unary part upload hands its body to the streaming one: one
            // multipart operation, not two, whatever its outcome.
            let _ = coordinator
                .upload_multipart_part("bucket", "key", "upload", 1, b"part".to_vec())
                .await;
        })
        .await;
        coordinator
            .write("bucket", "own", b"data", "text/plain", &HashMap::new())
            .await
            .expect("single-node write");

        let client = ("origin", "client");
        assert_eq!(
            metrics.value(OPS, &[("operation", "write"), ("outcome", "ok"), client]),
            Some(1.0)
        );
        assert_eq!(
            metrics.value(OPS, &[("operation", "delete"), ("outcome", "ok"), client]),
            Some(1.0)
        );
        assert_eq!(metrics.sum(OPS, &[("operation", "multipart"), client]), 1.0);
        assert_eq!(metrics.sum(OPS, &[client]), 3.0);
        assert_eq!(
            metrics.value(
                OPS,
                &[
                    ("operation", "write"),
                    ("outcome", "ok"),
                    ("origin", "system")
                ]
            ),
            Some(1.0)
        );
        assert_eq!(metrics.sum(OPS, &[]), 4.0);
        assert_eq!(
            metrics.value(
                "s4_quorum_duration_seconds_count",
                &[("operation", "write"), client]
            ),
            Some(1.0)
        );
        assert_eq!(
            metrics.value(
                "s4_quorum_duration_seconds_count",
                &[("operation", "write"), ("origin", "system")]
            ),
            Some(1.0)
        );
    }

    #[tokio::test]
    async fn a_write_below_the_write_quorum_is_quorum_not_met_and_never_ok() {
        let metrics = TestMetrics::install();
        let (coordinator, _tmp) = setup_three_nodes_two_dead();

        let result =
            coordinator.write("bucket", "key", b"data", "text/plain", &HashMap::new()).await;

        assert!(
            matches!(
                result,
                Err(ClusterError::QuorumNotMet {
                    needed: 2,
                    achieved: 1
                })
            ),
            "{result:?}"
        );
        assert_eq!(
            metrics.value(
                OPS,
                &[
                    ("operation", "write"),
                    ("outcome", "quorum_not_met"),
                    ("origin", "system")
                ]
            ),
            Some(1.0)
        );
        assert_eq!(
            metrics.sum(OPS, &[("operation", "write"), ("outcome", "ok")]),
            0.0
        );
        // The replicas that failed are the two dead peers, each counted once.
        for peer in [NodeId(2), NodeId(3)] {
            assert_eq!(
                metrics.value(
                    "s4_peer_requests_total",
                    &[("peer", peer.to_string().as_str()), ("outcome", "skipped")]
                ),
                Some(1.0),
                "{}",
                metrics.render()
            );
        }
    }

    // ---- Hints, left by each replica's own outcome ----

    use crate::hints::{HintEntry, HintKind};

    /// How a peer of the test pool answers a write or a delete.
    #[derive(Clone, Copy)]
    enum Peer {
        /// Takes it and answers at once.
        Answers,
        /// Takes it and answers after this long: after the client already
        /// has its quorum.
        AnswersAfter(Duration),
        /// Runs on another topology epoch and refuses it for that.
        OtherEpoch,
        /// Held dead by gossip: skipped at once.
        Dead,
    }

    /// Node 1 of a three-node pool, RF=3 and W=2, with the local storage
    /// given and nodes 2 and 3 answering as `peers` says.
    struct TestPool {
        coordinator: QuorumWriteCoordinator,
        hints: Arc<HintedHandoffManager>,
        _servers: Vec<crate::rpc::server::RpcServerHandle>,
        _tmp: tempfile::TempDir,
    }

    /// Listens on `listen` and forwards every connection to `to`, but only
    /// after `delay`: a replica that takes the write and answers late.
    async fn start_slow_proxy(
        listen: std::net::SocketAddr,
        to: std::net::SocketAddr,
        delay: Duration,
    ) {
        let listener = tokio::net::TcpListener::bind(listen).await.unwrap();
        tokio::spawn(async move {
            while let Ok((mut inbound, _)) = listener.accept().await {
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    if let Ok(mut outbound) = tokio::net::TcpStream::connect(to).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    }
                });
            }
        });
    }

    async fn setup_pool(local: MockStorage, peers: [Peer; 2], base_port: u16) -> TestPool {
        use crate::gossip::NodeState;
        use crate::identity::{NodeCapacity, NodeMeta, NodeStatus};
        use crate::replica::ReplicaWriteHandler;
        use crate::rpc::server::{NodeRpcServer, RpcServerConfig};

        let tmp = tempfile::tempdir().unwrap();
        let local_id = NodeId(1);
        // A test listens on `base_port + 1..=6` and nothing else: gRPC of
        // nodes 1 to 3, then the proxies of late peers. The HTTP and gossip
        // addresses are never opened.
        let grpc_port = |n: u128| base_port + n as u16;
        let proxied_port = |n: u128| base_port + 3 + n as u16;
        let addr = |n: u128| NodeAddr {
            grpc_addr: format!("127.0.0.1:{}", grpc_port(n)).parse().unwrap(),
            http_addr: format!("127.0.0.1:{}", 9000 + n).parse().unwrap(),
            gossip_addr: format!("127.0.0.1:{}", 9200 + n).parse().unwrap(),
        };
        let pool_id = PoolId::new(1);
        let config = ClusterConfig {
            pools: vec![PoolConfig {
                pool_id,
                name: "pool-1".to_string(),
                nodes: (1..=3).map(addr).collect(),
                replication_factor: Some(3),
                write_quorum: Some(2),
                read_quorum: Some(2),
                storage_class: StorageClass::Standard,
            }],
            default_replication_factor: 3,
            default_write_quorum: 2,
            default_read_quorum: 2,
            ..ClusterConfig::default()
        };
        let meta = |n: u128| NodeMeta {
            node_id: NodeId(n),
            node_name: format!("node-{n}"),
            addr: addr(n),
            pool_id,
            topology_epoch: config.epoch,
            protocol_version: 1,
            capacity: NodeCapacity::default(),
            started_at: 0,
            s4_version: "0.1.0".into(),
            edition: crate::identity::Edition::Community,
        };

        let mut servers = Vec::new();
        let mut members = HashMap::new();
        for (n, peer) in (2..=3).zip(peers) {
            let status = match peer {
                Peer::Dead => NodeStatus::Dead,
                _ => NodeStatus::Alive,
            };
            members.insert(
                NodeId(n),
                NodeState {
                    meta: meta(n),
                    status,
                    last_seen: std::time::Instant::now(),
                },
            );
            if let Peer::Dead = peer {
                continue;
            }
            let epoch = match peer {
                Peer::OtherEpoch => config.epoch + 1,
                _ => config.epoch,
            };
            // A late peer is reached through a proxy on its advertised port.
            let listen = match peer {
                Peer::AnswersAfter(_) => format!("127.0.0.1:{}", proxied_port(n)).parse().unwrap(),
                _ => addr(n).grpc_addr,
            };
            let server = NodeRpcServer::new(
                NodeId(n),
                Arc::new(meta(n)),
                Arc::new(GossipHandle::new_for_testing(HashMap::new())),
            )
            .with_replica_handler(Arc::new(ReplicaWriteHandler::new(
                Arc::new(MockStorage::default()),
                Arc::new(crate::idempotency::IdempotencyTracker::new()),
                epoch,
            )));
            servers.push(
                server
                    .start(RpcServerConfig {
                        bind_addr: listen,
                        ..Default::default()
                    })
                    .await
                    .unwrap(),
            );
            if let Peer::AnswersAfter(delay) = peer {
                start_slow_proxy(addr(n).grpc_addr, listen, delay).await;
            }
        }

        let resolver: HashMap<_, _> = (1..=3).map(|n| (addr(n).grpc_addr, NodeId(n))).collect();
        let placement = BucketPlacement::from_entries([("bucket".to_string(), pool_id)]);
        let router =
            Arc::new(PlacementRouter::new(&config, local_id, placement, &resolver).unwrap());
        let gossip = Arc::new(GossipHandle::new_for_testing(members));
        let rpc_client = Arc::new(NodeClient::new(gossip, NodeClientConfig::default()));
        let hints = Arc::new(HintedHandoffManager::new(
            HintedHandoffConfig::new(tmp.path()),
            rpc_client.clone(),
        ));
        let coordinator = QuorumWriteCoordinator::new(
            local_id,
            Arc::new(local),
            rpc_client,
            router,
            Arc::new(HybridClock::new(local_id)),
            hints.clone(),
            &config,
            WriteTimeouts::default(),
        );
        TestPool {
            coordinator,
            hints,
            _servers: servers,
            _tmp: tmp,
        }
    }

    impl TestPool {
        /// The hints for `node` once `count` of them have landed; hints are
        /// written on tasks of their own, after the replica's outcome.
        async fn hints_once(&self, node: u128, count: usize) -> Vec<HintEntry> {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                let hints = self.hints.hints_for(NodeId(node)).await;
                if hints.len() >= count || std::time::Instant::now() >= deadline {
                    return hints;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        async fn no_hints_anywhere(&self) -> bool {
            for node in 1..=3 {
                if self.hints.pending(NodeId(node)).await > 0 {
                    return false;
                }
            }
            true
        }
    }

    /// The slowest replica used to be hinted on every write, even when it
    /// took the write a moment after the client had its answer.
    #[tokio::test]
    async fn a_replica_that_answers_after_the_quorum_gets_no_hint() {
        let late = Duration::from_millis(400);
        let pool = setup_pool(
            MockStorage::default(),
            [Peer::Answers, Peer::AnswersAfter(late)],
            19750,
        )
        .await;

        let started = std::time::Instant::now();
        pool.coordinator
            .write("bucket", "key", b"data", "text/plain", &HashMap::new())
            .await
            .expect("the local node and node 2 make the quorum");
        assert!(
            started.elapsed() < late,
            "the client must have its answer before node 3 answers"
        );

        tokio::time::sleep(late * 2).await;
        assert!(
            pool.no_hints_anywhere().await,
            "no replica missed the write"
        );
    }

    #[tokio::test]
    async fn a_replica_that_misses_a_write_gets_one_hint_with_its_hlc() {
        let pool = setup_pool(MockStorage::default(), [Peer::Answers, Peer::Dead], 19758).await;

        let written = pool
            .coordinator
            .write("bucket", "key", b"data", "text/plain", &HashMap::new())
            .await
            .expect("the local node and node 2 make the quorum");

        let hints = pool.hints_once(3, 1).await;
        assert_eq!(hints.len(), 1, "{hints:?}");
        assert_eq!(
            (hints[0].bucket.as_str(), hints[0].key.as_str()),
            ("bucket", "key")
        );
        assert_eq!(hints[0].kind, HintKind::Written);
        assert_eq!(hints[0].hlc, written.hlc);
        assert_eq!(pool.hints.pending(NodeId(1)).await, 0);
        assert_eq!(pool.hints.pending(NodeId(2)).await, 0);
    }

    /// The local node is never its own hint target: a write it could not
    /// make is not one a retry from here would make either.
    #[tokio::test]
    async fn the_local_node_never_hints_itself() {
        let pool = setup_pool(
            MockStorage::refusing(),
            [Peer::Answers, Peer::Answers],
            19766,
        )
        .await;

        pool.coordinator
            .write("bucket", "key", b"data", "text/plain", &HashMap::new())
            .await
            .expect("nodes 2 and 3 make the quorum");
        pool.coordinator
            .delete("bucket", "key")
            .await
            .expect("nodes 2 and 3 make the quorum");

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(pool.no_hints_anywhere().await);
    }

    /// A replica on another topology epoch refuses for that reason, and
    /// delivery would meet the same check: no hint.
    #[tokio::test]
    async fn a_replica_on_another_epoch_gets_no_hint() {
        let pool = setup_pool(
            MockStorage::default(),
            [Peer::Answers, Peer::OtherEpoch],
            19774,
        )
        .await;

        pool.coordinator
            .write("bucket", "key", b"data", "text/plain", &HashMap::new())
            .await
            .expect("the local node and node 2 make the quorum");

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(pool.no_hints_anywhere().await);
    }

    #[tokio::test]
    async fn deletes_purges_and_multipart_replication_hint_the_replica_that_missed_them() {
        let pool = setup_pool(MockStorage::default(), [Peer::Answers, Peer::Dead], 19782).await;
        let generation = HlcTimestamp::from_record(5, 0, 1);

        let deleted = pool.coordinator.delete("bucket", "gone").await.expect("delete");
        let purged = pool
            .coordinator
            .delete_if_hlc("bucket", "cold", generation)
            .await
            .expect("purge");
        let replicated = pool
            .coordinator
            .replicate_to_remotes(
                "bucket",
                "assembled",
                b"data",
                "text/plain",
                &HashMap::new(),
            )
            .await
            .expect("node 2 makes the remote quorum");

        let mut hints = pool.hints_once(3, 3).await;
        hints.sort_by(|a, b| a.key.cmp(&b.key));
        let got: Vec<_> = hints.iter().map(|h| (h.key.as_str(), h.kind.clone(), h.hlc)).collect();
        assert_eq!(
            got,
            [
                ("assembled", HintKind::Written, replicated.hlc),
                (
                    "cold",
                    HintKind::Purge {
                        expected: generation
                    },
                    purged.hlc
                ),
                ("gone", HintKind::Deleted, deleted.hlc),
            ]
        );
        assert_eq!(pool.hints.pending(NodeId(1)).await, 0);
        assert_eq!(pool.hints.pending(NodeId(2)).await, 0);
    }

    // ---- An operation from a clock behind another node's ----

    /// What `node` holds for `key` once it settles: the quorum answers after
    /// two replicas, and the third takes the operation a moment later.
    async fn settled_on(
        pool: &crate::coordinator::test_pool::TestPool,
        node: u128,
        key: &str,
        expected: HlcTimestamp,
    ) -> s4_core::KeyVersion {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let version = pool
                .storage(node)
                .key_version(crate::coordinator::test_pool::BUCKET, key)
                .await
                .unwrap();
            let settled = version.record().map(HlcTimestamp::of_record) == Some(expected);
            if settled || tokio::time::Instant::now() >= deadline {
                return version;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// An HLC an hour ahead of this node's clock: issued by a node whose
    /// clock runs ahead.
    fn from_a_clock_ahead() -> HlcTimestamp {
        crate::coordinator::test_pool::at(crate::hlc::now_millis() + 3_600_000)
    }

    /// A write that meets a delete issued by a clock ahead of this one is not
    /// lost: the replicas report the delete's HLC, and the write goes again
    /// above it, on every replica.
    #[tokio::test]
    async fn a_write_after_a_delete_from_a_clock_ahead_lands_above_it() {
        use crate::coordinator::test_pool::{Replica, TestPool, BUCKET};
        use s4_core::KeyVersion;

        let tmp = tempfile::tempdir().unwrap();
        let pool = TestPool::start(Replica::Up, Replica::Up, 21064).await;
        let deleted = from_a_clock_ahead();
        for node in 1..=3 {
            assert!(pool
                .storage(node)
                .tombstone_object(BUCKET, "key", deleted.wall_time, 0, deleted.node_id)
                .await
                .unwrap());
        }

        let written = pool
            .write_coordinator(tmp.path())
            .write(
                BUCKET,
                "key",
                b"after the delete",
                "text/plain",
                &HashMap::new(),
            )
            .await
            .unwrap();
        assert!(
            written.hlc > deleted,
            "{} is not above {deleted}",
            written.hlc
        );
        assert_eq!(
            written.etag,
            format!("{:x}", md5::compute(b"after the delete"))
        );
        for node in 1..=3 {
            assert!(
                matches!(
                    settled_on(&pool, node, "key", written.hlc).await,
                    KeyVersion::Live(record) if HlcTimestamp::of_record(&record) == written.hlc
                ),
                "node {node}"
            );
        }
    }

    /// A delete that meets a write issued by a clock ahead of this one is not
    /// lost either: it goes again above the write, and every replica keeps
    /// its tombstone.
    #[tokio::test]
    async fn a_delete_after_a_write_from_a_clock_ahead_lands_above_it() {
        use crate::coordinator::test_pool::{Replica, TestPool, BUCKET};
        use s4_core::KeyVersion;

        let tmp = tempfile::tempdir().unwrap();
        let pool = TestPool::start(Replica::Up, Replica::Up, 21068).await;
        let written = from_a_clock_ahead();
        for node in 1..=3 {
            pool.put(node, "key", b"from a clock ahead", written).await;
        }

        let deleted = pool.write_coordinator(tmp.path()).delete(BUCKET, "key").await.unwrap();
        assert!(
            deleted.hlc > written,
            "{} is not above {written}",
            deleted.hlc
        );
        for node in 1..=3 {
            assert!(
                matches!(
                    settled_on(&pool, node, "key", deleted.hlc).await,
                    KeyVersion::Tombstone(record) if HlcTimestamp::of_record(&record) == deleted.hlc
                ),
                "node {node}"
            );
        }
    }

    /// A delete that is not a client's is never raised: a newer version on
    /// the replicas — a client's write made since — stays.
    #[tokio::test]
    async fn a_delete_once_leaves_a_newer_version() {
        use crate::coordinator::test_pool::{Replica, TestPool, BUCKET};
        use s4_core::KeyVersion;

        let tmp = tempfile::tempdir().unwrap();
        let pool = TestPool::start(Replica::Up, Replica::Up, 21072).await;
        let written = from_a_clock_ahead();
        for node in 1..=3 {
            pool.put(node, "key", b"written since", written).await;
        }

        pool.write_coordinator(tmp.path()).delete_once(BUCKET, "key").await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        for node in 1..=3 {
            assert!(
                matches!(
                    pool.storage(node).key_version(BUCKET, "key").await.unwrap(),
                    KeyVersion::Live(record) if HlcTimestamp::of_record(&record) == written
                ),
                "node {node}"
            );
        }
    }

    // ---- A delete through the quorum, on real storage ----

    /// Every replica takes the delete as a tombstone at the HLC the client's
    /// delete was issued with, the coordinating node's own storage included,
    /// and a key no replica held gets one too. A write older than the delete
    /// that arrives afterwards does not bring the key back.
    #[tokio::test]
    async fn a_delete_leaves_the_same_tombstone_on_every_replica() {
        use crate::coordinator::test_pool::{at, Replica, TestPool, BUCKET};
        use s4_core::KeyVersion;

        let tmp = tempfile::tempdir().unwrap();
        let pool = TestPool::start(Replica::Up, Replica::Up, 21016).await;
        let coordinator = pool.write_coordinator(tmp.path());
        for node in 1..=3 {
            pool.put(node, "held", b"bytes", at(10)).await;
        }

        let held = coordinator.delete(BUCKET, "held").await.unwrap();
        let never_held = coordinator.delete(BUCKET, "never-held").await.unwrap();

        for (key, deleted) in [("held", held.hlc), ("never-held", never_held.hlc)] {
            for node in 1..=3 {
                // The quorum answers once two replicas have; the third takes
                // the delete a moment later.
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                let tombstone = loop {
                    match pool.storage(node).key_version(BUCKET, key).await.unwrap() {
                        KeyVersion::Tombstone(record) => break HlcTimestamp::of_record(&record),
                        other => assert!(
                            tokio::time::Instant::now() < deadline,
                            "{key} on node {node}: {other:?}"
                        ),
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                };
                assert_eq!(tombstone, deleted, "{key} on node {node}");
            }
        }

        pool.put(2, "held", b"older than the delete", at(10)).await;
        assert!(matches!(
            pool.storage(2).key_version(BUCKET, "held").await.unwrap(),
            KeyVersion::Tombstone(_)
        ));

        // Erasure-coding metadata in `__system__` keeps no tombstone: it goes
        // from every replica as it always did.
        let ec_key = "__s4_ec_v1/tiering/bucket";
        for node in 1..=3 {
            pool.storage(node)
                .put_object(
                    "__system__",
                    ec_key,
                    b"{}",
                    "application/json",
                    &HashMap::new(),
                )
                .await
                .unwrap();
        }
        coordinator.delete("__system__", ec_key).await.unwrap();
        for node in 1..=3 {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                match pool.storage(node).key_version("__system__", ec_key).await.unwrap() {
                    KeyVersion::Absent => break,
                    other => assert!(
                        tokio::time::Instant::now() < deadline,
                        "{ec_key} on node {node}: {other:?}"
                    ),
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        // A bucket configuration is a replicated key: its delete leaves the
        // same tombstone on every replica, and a write older than the delete
        // does not bring it back.
        let config_key = "__s4_bucket_cors_bucket";
        for node in 1..=3 {
            pool.put_system(node, config_key, b"<CORSConfiguration/>", at(10)).await;
        }
        let deleted = coordinator.delete("__system__", config_key).await.unwrap().hlc;
        for node in 1..=3 {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                match pool.storage(node).key_version("__system__", config_key).await.unwrap() {
                    KeyVersion::Tombstone(record) => {
                        assert_eq!(HlcTimestamp::of_record(&record), deleted);
                        break;
                    }
                    other => assert!(
                        tokio::time::Instant::now() < deadline,
                        "{config_key} on node {node}: {other:?}"
                    ),
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        pool.put_system(2, config_key, b"<CORSConfiguration/>", at(20)).await;
        assert!(matches!(
            pool.storage(2).key_version("__system__", config_key).await.unwrap(),
            KeyVersion::Tombstone(_)
        ));
    }
}
