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

//! HTTP refusals through a real three-replica RPC pool; the HTTP node is a coordinator.
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use s4_api::{create_router, AppState};
use s4_cluster::{
    config::{ClusterConfig, PoolConfig},
    gossip::{GossipHandle, NodeState},
    hints::{HintedHandoffConfig, HintedHandoffManager},
    hlc::HybridClock,
    identity::{Edition, NodeAddr, NodeCapacity, NodeId, NodeMeta, NodeStatus, PoolId},
    placement::{BucketPlacement, PlacementRouter},
    rpc::{NodeClient, NodeClientConfig, NodeRpcServer, RpcServerConfig},
    IdempotencyTracker, QuorumWriteCoordinator, ReplicaWriteHandler, WriteTimeouts,
};
use s4_core::{
    storage::{
        capacity::{CapacityError, CapacitySource, DiskCapacity},
        disk_guard::{DiskGuard, DiskGuardConfig},
        BitcaskStorageEngine, IndexOptions,
    },
    StorageEngine,
};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tower::ServiceExt;
struct Source(AtomicU64);
impl CapacitySource for Source {
    fn measure(&self) -> Result<DiskCapacity, CapacityError> {
        Ok(DiskCapacity {
            total_bytes: 64 * 1024 * 1024,
            available_bytes: self.0.load(Ordering::SeqCst),
        })
    }
}
#[tokio::test]
async fn one_full_replica_accepts_http_put_two_full_return_507_and_bulk_delete_preserves_per_key_errors(
) {
    std::env::set_var("S4_DISABLE_AUTH", "1");
    let root = tempfile::tempdir().unwrap();
    let mut state = AppState::new(
        BitcaskStorageEngine::new(
            root.path().join("http-volumes"),
            root.path().join("http-metadata"),
            1024 * 1024,
            4096,
            true,
        )
        .await
        .unwrap(),
        "test-access".into(),
        "test-secret".into(),
        root.path(),
    )
    .await;
    state
        .storage
        .read()
        .await
        .put_object(
            "__system__",
            "__s4_bucket_marker_bucket",
            b"1",
            "text/plain",
            &HashMap::new(),
        )
        .await
        .unwrap();
    let mut servers = Vec::new();
    let mut storages = Vec::new();
    let mut capacities = Vec::new();
    let mut guards = Vec::new();
    let mut members = HashMap::new();
    let mut addrs = Vec::new();
    for id in 1..=3u128 {
        let source = Arc::new(Source(AtomicU64::new(48 * 1024 * 1024)));
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.7, 0.0, 8 * 1024 * 1024, Duration::from_secs(1)).unwrap(),
                source.clone(),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        let storage = Arc::new(
            BitcaskStorageEngine::open(
                root.path().join(format!("node-{id}/volumes")),
                root.path().join(format!("node-{id}/metadata")),
                16 * 1024 * 1024,
                4096,
                true,
                IndexOptions {
                    version_digests: true,
                },
            )
            .await
            .unwrap()
            .with_write_admission(guard.clone()),
        );
        storage
            .index_db()
            .settle_tombstone_horizon(s4_core::storage::TombstoneHorizon {
                hlc_timestamp: 1,
                hlc_logical: 0,
                origin_node_id: 1,
            })
            .await
            .unwrap();
        let meta = NodeMeta {
            node_id: NodeId(id),
            node_name: format!("node-{id}"),
            addr: NodeAddr {
                grpc_addr: format!("127.0.0.1:{}", 29200 + id).parse().unwrap(),
                http_addr: "127.0.0.1:0".parse().unwrap(),
                gossip_addr: "127.0.0.1:0".parse().unwrap(),
            },
            pool_id: PoolId(1),
            topology_epoch: 1,
            protocol_version: s4_cluster::PROTOCOL_VERSION,
            capacity: NodeCapacity::default(),
            started_at: 0,
            s4_version: "test".into(),
            edition: Edition::Community,
        };
        let server = NodeRpcServer::new(
            NodeId(id),
            Arc::new(meta.clone()),
            Arc::new(GossipHandle::new_for_testing(HashMap::new())),
        )
        .with_replica_handler(Arc::new(ReplicaWriteHandler::new(
            storage.clone(),
            Arc::new(IdempotencyTracker::new()),
            1,
        )))
        .start(RpcServerConfig {
            bind_addr: meta.addr.grpc_addr,
            ..Default::default()
        })
        .await
        .unwrap();
        addrs.push(meta.addr.clone());
        members.insert(
            NodeId(id),
            NodeState {
                meta,
                status: NodeStatus::Alive,
                last_seen: Instant::now(),
            },
        );
        servers.push(server);
        storages.push(storage);
        capacities.push(source);
        guards.push(guard);
    }
    let config = ClusterConfig {
        epoch: 1,
        pools: vec![PoolConfig {
            pool_id: PoolId(1),
            name: "test".into(),
            nodes: addrs,
            replication_factor: Some(3),
            write_quorum: Some(2),
            read_quorum: Some(2),
            storage_class: s4_core::types::StorageClass::Standard,
        }],
        ..Default::default()
    };
    let client = Arc::new(NodeClient::new(
        Arc::new(GossipHandle::new_for_testing(members)),
        NodeClientConfig {
            max_retries: 0,
            ..Default::default()
        },
    ));
    let router = Arc::new(
        PlacementRouter::from_pool_node_ids(
            &config,
            NodeId(99),
            BucketPlacement::from_entries([("bucket".into(), PoolId(1))]),
            &HashMap::from([(PoolId(1), vec![NodeId(1), NodeId(2), NodeId(3)])]),
        )
        .unwrap(),
    );
    let hints = Arc::new(HintedHandoffManager::new(
        HintedHandoffConfig::new(root.path().join("hints")),
        client.clone(),
    ));
    state.write_coordinator = Some(Arc::new(QuorumWriteCoordinator::new(
        NodeId(99),
        storages[0].clone(),
        client,
        router,
        Arc::new(HybridClock::new(NodeId(99))),
        hints,
        &config,
        WriteTimeouts::default(),
    )));
    let app = create_router(state);
    capacities[2].0.store(2 * 1024 * 1024, Ordering::SeqCst);
    guards[2].refresh().await.unwrap();
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/bucket/confirmed")
                .body(Body::from("confirmed"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    for storage in &storages[..2] {
        assert_eq!(
            storage.get_object("bucket", "confirmed").await.unwrap().0,
            b"confirmed"
        );
    }
    capacities[1].0.store(2 * 1024 * 1024, Ordering::SeqCst);
    guards[1].refresh().await.unwrap();
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/bucket/partial")
                .body(Body::from("partial"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::INSUFFICIENT_STORAGE);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("<Code>InsufficientStorage</Code>"));
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/bucket/confirmed")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    // Reclaim also needs physical bytes. Zero available bytes must become a per-key error.
    for index in 1..=2 {
        capacities[index].0.store(0, Ordering::SeqCst);
        guards[index].refresh().await.unwrap();
    }
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/bucket?delete")
                .body(Body::from(
                    "<Delete><Object><Key>refused-delete</Key></Object></Delete>",
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("<Code>InsufficientStorage</Code>"),
        "{}",
        String::from_utf8_lossy(&body)
    );
    // A healthy coordinator must retain poisoning from its remote receivers:
    // no immediate transport retries, no false 507, and a real retry hint.
    for i in 0..3 {
        capacities[i].0.store(48 * 1024 * 1024, Ordering::SeqCst);
        guards[i].refresh().await.unwrap();
    }
    storages[1].index_write_state().mark_poisoned();
    storages[2].index_write_state().mark_poisoned();
    for method in ["PUT", "DELETE"] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri("/bucket/poisoned-receivers")
                    .body(Body::from("bytes"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{method}"
        );
        assert_eq!(response.headers()["retry-after"], "1");
    }
    for server in servers {
        server.shutdown().await.unwrap();
    }
}
