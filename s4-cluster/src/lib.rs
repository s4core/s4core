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

//! S4 Cluster — membership, gossip, quorum operations, and node identity.
//!
//! This crate provides the foundation for S4's distributed mode:
//!
//! - **Node Identity** — persistent UUID-based node IDs
//! - **Cluster Configuration** — declarative pool-based topology
//! - **SWIM Gossip** — failure detection and metadata propagation
//! - **gRPC** — inter-node RPC for data/metadata replication
//! - **Data Placement** — key-to-replica routing via hash ring or full replication
//! - **Quorum Write** — coordinator fans out writes to W replicas (Phase 4)
//! - **Quorum Read** — digest-based quorum read with read repair (Phase 5)
//! - **Distributed LIST** — scatter-gather LIST across pool nodes (Phase 5)
//! - **Read Repair** — async repair of stale replicas on read (Phase 5)
//! - **Anti-Entropy** — background Merkle tree exchange for consistency (Phase 7)
//! - **Merkle Tree** — persistent hash tree for divergence detection (Phase 7)
//! - **Repair Frontier** — per-replica reconciliation markers for GC (Phase 7)
//! - **Distributed GC** — tombstone lifecycle, purge, zombie guard (Phase 8)
//! - **Dedup GC** — mark-sweep GC for per-node dedup entries (Phase 8)
//! - **Replica Handlers** — local write/read/head/list handlers (Phase 4-5)
//! - **Hinted Handoff** — temporary storage for offline replicas (Phase 4)
//! - **HLC** — Hybrid Logical Clock for causal ordering (Phase 4)
//! - **Conflict Resolution** — LWW by HLC for deterministic conflict resolution (Phase 6)
//! - **DVV** — Dotted Version Vectors, prepared for post-MVP (Phase 6)
//! - **Idempotency** — operation deduplication via LRU + journal (Phase 4)
//! - **Data Scrubber** — background CRC32 integrity verification with healing (Phase 9)
//! - **Deep Verify** — SHA-256 content hash verification utility (Phase 9)
//!
//! # Quick Start
//!
//! ```ignore
//! use s4_cluster::{GossipService, GossipConfig, GossipIdentity, NodeId, NodeMeta};
//!
//! let node_id = get_or_create_node_id(data_dir)?;
//! let (handle, events) = GossipService::start(config, identity, meta, None).await?;
//! ```

pub mod capability;
pub mod capacity;
pub mod clock;
pub mod cluster_admin;
pub mod cluster_metrics;
pub mod config;
pub mod conflict;
pub mod coordinator;
pub mod dedup;
pub mod ec_admin;
pub mod ec_object;
pub mod error;
pub mod gc;
pub mod gossip;
pub mod hints;
pub mod iam_adoption;
pub mod iam_catch_up;
pub mod iam_config;
pub mod iam_lease;
pub mod iam_status;
pub mod idempotency;
pub mod identity;
pub mod lifecycle;
pub mod metadata_placement;
pub mod migration;
pub mod peers;
pub mod placement;
pub mod pool_generation;
pub mod protocol;
pub mod rebalance;
pub mod repair;
pub mod replica;
pub mod rpc;
pub mod scrubber;
pub mod traits;

#[cfg(test)]
mod test_metrics;

/// Backward-compatible re-export of HLC types.
///
/// The canonical location is [`clock::hlc`], but existing code may use
/// `crate::hlc::*`. This module alias preserves that path.
pub mod hlc {
    pub use crate::clock::hlc::*;
}

// Re-export key types for convenience.
pub use capability::ClusterLimits;
pub use capacity::{
    DiskGuardCapacity, FilesystemCapacity, NodeCapacityProvider, NodeCapacitySample,
};
pub use clock::hlc::{HlcTimestamp, HybridClock};
pub use config::AntiEntropyConfig;
pub use config::{ClusterConfig, PoolConfig};
pub use conflict::{resolve_conflict, ConflictResolution};
pub use coordinator::{
    config_of_generation, BucketConfigRead, DistributedListCoordinator, DistributedListResult,
    ListEntry, ListTimeouts, OwnConfig, QuorumHeadResult, QuorumMultipartCompleteResult,
    QuorumMultipartCreateResult, QuorumMultipartListPartsResult, QuorumMultipartPartResult,
    QuorumReadCoordinator, QuorumReadResult, QuorumReadStreamResult, QuorumWriteCoordinator,
    ReadTimeouts, WithHolder, WriteTimeouts, LEGACY_CONFIG_CLOCK_TOLERANCE,
};
pub use dedup::{DedupGcConfig, DistributedDedupGc, SweepStats};
pub use ec_admin::{
    EcAdminAddSetRequest, EcAdminApplyTopologyRequest, EcAdminApproveRejoinRequest,
    EcAdminCodecHookRequest, EcAdminDeactivateSetRequest, EcAdminDedupReportRequest,
    EcAdminObjectRef, EcAdminOrphanGcRequest, EcAdminRepairRequest, EcAdminRepairStatusRequest,
    EcAdminService, EcAdminTestHookRequest, EcAdminTieringDryRunRequest,
    EcAdminTieringPolicyRequest, EcAdminTieringPromoteRequest, EcAdminTombstoneGcRequest,
    EcAdminTranscodePauseRequest, EcAdminUnpackSegmentsRequest, NoopEcAdminService,
    DEFAULT_EC_ADMIN_REPAIR_MAX_TASKS, MIN_TIERING_COLD_AFTER_SECS,
};
pub use ec_object::{
    EcContentDigest, EcContentDigestPage, EcContentDigestScan, EcHeatQuery, EcObjectByteRange,
    EcObjectDeleteCommit, EcObjectHeadRequest, EcObjectHeadResult, EcObjectHeatMark,
    EcObjectPutCommit, EcObjectPutDisposition, EcObjectReadError, EcObjectReadLayout,
    EcObjectReadRequest, EcObjectReadResult, EcObjectRuntime, EcTombstoneProbe,
    EcTombstoneProbeService, NoopEcObjectRuntime,
};
pub use error::ClusterError;
pub use gc::{
    can_purge_tombstone, DistributedGcService, GcConfig, RejoinDecision, TombstonePolicy,
    ZombieGuard,
};
#[cfg(any(test, feature = "test-util"))]
pub use gossip::MockClusterMembership;
pub use gossip::{
    ClusterEvent, ClusterMembershipQuery, GossipConfig, GossipHandle, GossipService,
    NodeCapacityReport, NodeState,
};
pub use hints::{HintDelivery, HintedHandoffConfig, HintedHandoffManager, KeyStateSource};
pub use iam_adoption::{
    pool_adopted as iam_pool_adopted, IamAdoptionCollector, IamAdoptionGate, IamOwnUsers,
    NodeOwnRecords, OwnRecordSealer,
};
pub use iam_catch_up::{
    IamAnnouncement, IamCatchUp, IamCatchUpConfig, IamCopy, IamFreshness, IamNodeView, IamPoolView,
    IamRefusal,
};
pub use iam_config::{IamConfigCheck, IamConfigKind, IamConfigMismatch, IamConfigPrint};
pub use iam_lease::{
    IamLeaseConfig, IamLeaseError, IamLeaseHolder, IamLeaseKeeper, IamMutationLease, LeaseFence,
};
pub use iam_status::{IamStatus, IamStatusSource};
pub use idempotency::IdempotencyTracker;
pub use identity::{
    get_or_create_node_id, load_node_identity, load_or_adopt_node_id, node_identity_path, Edition,
    GossipIdentity, NodeAddr, NodeCapacity, NodeId, NodeIdentity, NodeIdentityOrigin, NodeMeta,
    NodeStatus, PoolId,
};
pub use peers::{pool_peers_path, PoolPeer, PoolPeerRecord, POOL_PEERS_FORMAT_VERSION};
pub use placement::{
    BucketPlacement, ClassLayout, ConsistentHashRing, PlacementDecision, PlacementRouter,
    PlacementStrategy, PoolLayout, ReplicationClass,
};
pub use repair::{
    AdoptionReport, AntiEntropyGrowth, AntiEntropyMetrics, AntiEntropyResponder, AntiEntropyRounds,
    AntiEntropyService, AntiEntropySnapshot, ConfigAdoption, ConfigAdoptionPhase,
    ConfigAdoptionSnapshot, ConfigAdoptionStatus, ConfigReadGate, KeyRange, LocalReplica,
    MerkleTree, ReadRepairService, Reconciler, RepairFrontier, RoundEnd, RoundReport,
};
pub use replica::{
    MultipartReplicaStorage, ReplicaMultipartHandler, ReplicaReadHandler, ReplicaWriteHandler,
};
pub use rpc::{
    probe_node_identity, NodeClient, NodeClientConfig, NodeRpcServer, PoolMoveResponder,
    PoolMoveSlot, RpcServerConfig, TlsConfig,
};
pub use scrubber::{
    deep_verify::{deep_verify_object, VerifyResult},
    metrics::{ScrubberMetrics, ScrubberMetricsSnapshot},
    DataScrubber, HealingContext, ScrubCycleStats, ScrubberConfig,
};
pub use traits::{
    AuditEvent, AuditLogger, ClusterServices, DeepScrubber, NodeReplacer, NoopAuditLogger,
    NoopDeepScrubber, NoopNodeReplacer, NoopRollingUpgrader, RollingUpgrader,
};

// Phase 10 re-exports.
pub use cluster_admin::{
    health_level, BucketMetadataHealth, ClusterAdminService, ClusterHealthStatus, ClusterTopology,
    HealthLevel, IamAdoptionHealth, IamConfigHealth, NodeClusterAdmin, NodeHealthInfo,
    NodeTopology, NoopClusterAdminService, PlacementHoldout, PlacementShape, PoolShape,
    PoolTopology, RepairStatus, RoundCounts, ScrubberStatus,
};
pub use cluster_metrics::{
    describe_metrics, on_behalf_of_client, register_cluster_metrics, set_iam_records_by_key_id,
    CatalogEntry, CatalogLabel, MemberStatus, MetricKind, MetricScope, PeerNames, PoolRoster,
    DURATION_BUCKETS_SECONDS, METRIC_CATALOG,
};
pub use lifecycle::{
    graceful_shutdown, InFlightGuard, NodeLifecycle, DEFAULT_DRAIN_TIMEOUT,
    GOSSIP_PROPAGATION_DELAY,
};
pub use protocol::{
    check_compatibility, is_compatible, ANTI_ENTROPY_MIN_PROTOCOL_VERSION,
    BUCKET_CONFIG_MIN_PROTOCOL_VERSION, BUCKET_METADATA_MIN_PROTOCOL_VERSION,
    EC_SET_LAYOUT_MIN_PROTOCOL_VERSION, EC_V2_MIN_PROTOCOL_VERSION,
    IAM_REPLICATION_MIN_PROTOCOL_VERSION, MIN_COMPATIBLE_VERSION, PROTOCOL_VERSION, S4_VERSION,
    TOMBSTONE_MIN_PROTOCOL_VERSION,
};

/// Admission of mutations against a pool placement generation.
pub mod placement_fence;
