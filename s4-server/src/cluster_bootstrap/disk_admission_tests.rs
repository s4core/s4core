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

//! Real native multipart hints, including a coordinator's own full replica.
use super::*;
use s4_cluster::{hints::HintEntry, rebalance::MultipartTransfer, MultipartReplicaStorage};
use s4_core::storage::{
    capacity::{CapacityError, CapacitySource, DiskCapacity},
    disk_guard::{DiskGuard, DiskGuardConfig},
};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        OnceLock,
    },
};
struct Source(AtomicU64);
impl CapacitySource for Source {
    fn measure(&self) -> Result<DiskCapacity, CapacityError> {
        Ok(DiskCapacity {
            total_bytes: 16 * 1024 * 1024,
            available_bytes: self.0.load(Ordering::SeqCst),
        })
    }
}
#[tokio::test]
async fn multipart_hints_keep_missing_parts_through_two_full_passes_for_local_and_remote_replicas()
{
    let dir = tempfile::tempdir().unwrap();
    let mut sources = Vec::new();
    let mut guards = Vec::new();
    let mut adapters = Vec::new();
    let mut metas = Vec::new();
    for id in 1..=2u128 {
        let source = Arc::new(Source(AtomicU64::new(12 * 1024 * 1024)));
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.7, 0.0, 1024 * 1024, Duration::from_secs(1)).unwrap(),
                source.clone(),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        let engine = BitcaskStorageEngine::new(
            dir.path().join(format!("node-{id}/volumes")),
            dir.path().join(format!("node-{id}/metadata")),
            1024 * 1024,
            4096,
            true,
        )
        .await
        .unwrap()
        .with_write_admission(guard.clone());
        let adapter = Arc::new(SharedStorageAdapter::new(Arc::new(RwLock::new(engine))));
        adapter
            .create_multipart_session("upload", "bucket", "key", "text/plain", &HashMap::new())
            .await
            .unwrap();
        adapter
            .upload_multipart_part_streaming(
                "upload",
                1,
                Box::new(std::io::Cursor::new(b"old".to_vec())),
                3,
            )
            .await
            .unwrap();
        sources.push(source);
        guards.push(guard);
        adapters.push(adapter);
        metas.push(NodeMeta {
            node_id: NodeId(id),
            node_name: format!("multipart-{id}"),
            pool_id: PoolId(1),
            topology_epoch: 1,
            protocol_version: PROTOCOL_VERSION,
            capacity: Default::default(),
            started_at: 0,
            s4_version: "test".into(),
            edition: s4_cluster::Edition::Community,
            addr: s4_cluster::NodeAddr {
                grpc_addr: format!("127.0.0.1:{}", 29240 + id).parse().unwrap(),
                http_addr: "127.0.0.1:0".parse().unwrap(),
                gossip_addr: "127.0.0.1:0".parse().unwrap(),
            },
        });
    }
    let config = s4_cluster::ClusterConfig {
        epoch: 1,
        pools: vec![s4_cluster::PoolConfig {
            pool_id: PoolId(1),
            name: "multipart".into(),
            nodes: metas.iter().map(|meta| meta.addr.clone()).collect(),
            replication_factor: Some(2),
            write_quorum: Some(2),
            read_quorum: Some(2),
            storage_class: s4_core::types::StorageClass::Standard,
        }],
        ..Default::default()
    };
    let mut clients = Vec::new();
    let mut gossips = Vec::new();
    let mut routers = Vec::new();
    let mut transfers = Vec::new();
    let mut reads = Vec::new();
    let mut writes = Vec::new();
    for (index, adapter) in adapters.iter().enumerate() {
        let local = NodeId(index as u128 + 1);
        // No self entry: repairing the local target must use the other holder.
        let gossip = Arc::new(GossipHandle::new_for_testing(
            metas
                .iter()
                .filter(|meta| meta.node_id != local)
                .map(|meta| {
                    (
                        meta.node_id,
                        s4_cluster::gossip::NodeState {
                            meta: meta.clone(),
                            status: s4_cluster::NodeStatus::Alive,
                            last_seen: std::time::Instant::now(),
                        },
                    )
                })
                .collect(),
        ));
        let client = Arc::new(NodeClient::new(
            gossip.clone(),
            NodeClientConfig {
                max_retries: 0,
                ..Default::default()
            },
        ));
        let router = Arc::new(
            PlacementRouter::from_pool_node_ids(
                &config,
                local,
                BucketPlacement::from_entries([("bucket".into(), PoolId(1))]),
                &HashMap::from([(PoolId(1), vec![NodeId(1), NodeId(2)])]),
            )
            .unwrap(),
        );
        transfers.push(Arc::new(MultipartTransfer::new(
            adapter.clone(),
            client.clone(),
            router.clone(),
            local,
            1,
        )));
        reads.push(Arc::new(ReplicaReadHandler::new(adapter.clone(), 1)));
        writes.push(Arc::new(ReplicaWriteHandler::new(
            adapter.clone(),
            Arc::new(IdempotencyTracker::new()),
            1,
        )));
        clients.push(client);
        gossips.push(gossip);
        routers.push(router);
    }
    let mut servers = Vec::new();
    for (index, meta) in metas.iter().enumerate() {
        let slot: s4_cluster::rpc::server::MultipartTransferSlot = Arc::new(OnceLock::new());
        slot.set(transfers[index].clone()).ok().unwrap();
        servers.push(
            NodeRpcServer::new(meta.node_id, Arc::new(meta.clone()), gossips[index].clone())
                .with_read_handler(reads[index].clone())
                .with_replica_handler(writes[index].clone())
                .with_multipart_handler(Arc::new(ReplicaMultipartHandler::new(
                    adapters[index].clone(),
                    Arc::new(IdempotencyTracker::new()),
                    1,
                )))
                .with_multipart_transfer(slot)
                .start(RpcServerConfig {
                    bind_addr: meta.addr.grpc_addr,
                    ..Default::default()
                })
                .await
                .unwrap(),
        );
    }
    let hints = Arc::new(
        HintedHandoffManager::new(
            HintedHandoffConfig::new(dir.path().join("hints")),
            clients[0].clone(),
        )
        .with_disk_guard(guards[0].clone()),
    );
    let read = Arc::new(QuorumReadCoordinator::new(
        NodeId(1),
        adapters[0].clone(),
        clients[0].clone(),
        routers[0].clone(),
        Arc::new(HybridClock::new(NodeId(1))),
        Arc::new(ReadRepairService::start_with_capacity(
            clients[0].clone(),
            16,
        )),
        &config,
        ReadTimeouts::default(),
    ));
    let delivery = HintDelivery::new(read, clients[0].clone(), gossips[0].clone(), NodeId(1), 1)
        .with_local_replica(s4_cluster::repair::reconcile::LocalReplica {
            read: reads[0].clone(),
            write: writes[0].clone(),
        })
        .with_multipart_transfer(transfers[0].clone());
    for (target, source, body) in [
        (0, 1, b"new-remote".as_slice()),
        (1, 0, b"new-local".as_slice()),
    ] {
        let before = adapters[target].read_multipart_part("upload", 1).await.unwrap().1;
        sources[target].0.store(512 * 1024, Ordering::SeqCst);
        guards[target].refresh().await.unwrap();
        adapters[source]
            .upload_multipart_part_streaming(
                "upload",
                1,
                Box::new(std::io::Cursor::new(body.to_vec())),
                body.len() as u64,
            )
            .await
            .unwrap();
        let target_node = NodeId(target as u128 + 1);
        hints
            .store(
                target_node,
                HintEntry::multipart(
                    "bucket",
                    "key",
                    "upload",
                    HlcTimestamp::from_record(10, 0, 1),
                ),
            )
            .await;
        for _ in 0..2 {
            hints.deliver(&delivery).await;
            assert!(hints.targets_with_hints().await.contains(&target_node));
            assert_eq!(
                adapters[target].read_multipart_part("upload", 1).await.unwrap().1,
                before
            );
        }
        sources[target].0.store(12 * 1024 * 1024, Ordering::SeqCst);
        guards[target].refresh().await.unwrap();
        hints.deliver(&delivery).await;
        assert!(!hints.targets_with_hints().await.contains(&target_node));
        assert_eq!(
            adapters[target].read_multipart_part("upload", 1).await.unwrap().1,
            body
        );
    }
    for server in servers {
        server.shutdown().await.unwrap();
    }
}
