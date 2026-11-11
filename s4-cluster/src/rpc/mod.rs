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

//! Inter-node gRPC communication for S4 cluster.
//!
//! This module provides:
//! - **Server**: gRPC service running on each node (default port 9100)
//! - **Client**: Connection pool with retry logic for calling peer nodes
//! - **TLS**: Optional mutual TLS for inter-node traffic
//!
//! # Architecture
//!
//! The coordinator node (whichever node received the S3 HTTP request) fans out
//! to replica nodes via these RPCs. Every node runs both a server (to receive
//! replica requests) and holds a client pool (to send requests to peers).
//!
//! Data plane operations (WriteBlob, ReadBlob, DeleteBlob) will be wired to the
//! storage engine in Phase 4+. In Phase 2, the infrastructure is established
//! with Health endpoint fully operational.

pub mod client;
pub mod server;
pub mod tls;

/// Generated protobuf types and gRPC service definitions.
pub mod proto {
    #![allow(missing_docs, clippy::large_enum_variant, clippy::result_large_err)]
    tonic::include_proto!("s4.cluster");
}

pub use client::{probe_node_identity, NodeClient, NodeClientConfig};
pub use server::{NodeRpcServer, PoolMoveResponder, PoolMoveSlot, RpcServerConfig};
pub use tls::TlsConfig;

/// Default gRPC port for inter-node communication.
pub const DEFAULT_GRPC_PORT: u16 = 9100;

/// Default maximum message size for non-streaming RPCs (16 MB).
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 16 * 1024 * 1024;

/// Threshold above which streaming RPCs should be used instead of unary (8 MB).
pub const STREAMING_THRESHOLD: usize = 8 * 1024 * 1024;

/// Default chunk size for streaming transfers (256 KB).
pub const DEFAULT_CHUNK_SIZE: usize = 256 * 1024;

/// Metadata key of a refusal a replica gives with a status rather than an
/// answer, so that the caller can tell it from a lost connection.
pub const REFUSAL_METADATA: &str = "x-s4-refusal";
/// [`REFUSAL_METADATA`] of a node whose metadata index is poisoned.
pub const REFUSAL_INDEX_POISONED: &str = "index-poisoned";

/// UNAVAILABLE with the machine-readable reason of a poisoned index.
pub fn index_poisoned_status(message: String) -> tonic::Status {
    let mut status = tonic::Status::unavailable(message);
    status.metadata_mut().insert(
        REFUSAL_METADATA,
        tonic::metadata::MetadataValue::from_static(REFUSAL_INDEX_POISONED),
    );
    status
}

/// Whether a status is a peer's refusal because its index is poisoned: it
/// is answered at once and not retried; the peer stays connected.
pub fn is_index_poisoned_status(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Unavailable
        && status
            .metadata()
            .get(REFUSAL_METADATA)
            .is_some_and(|value| value.as_bytes() == REFUSAL_INDEX_POISONED.as_bytes())
}

#[cfg(test)]
mod disk_wire_compatibility {
    use super::proto;
    use prost::Message;
    // Independent pre-NoRoom schema, not a Default of the new generated type.
    #[derive(Clone, PartialEq, Message)]
    struct OldWriteReply {
        #[prost(bool, tag = "1")]
        success: bool,
        #[prost(string, tag = "2")]
        error: String,
        #[prost(uint64, tag = "3")]
        local_sequence: u64,
        #[prost(bool, tag = "4")]
        epoch_mismatch: bool,
        #[prost(message, optional, tag = "5")]
        superseded_by: Option<proto::HybridTimestamp>,
        #[prost(bool, tag = "6")]
        stage_fenced: bool,
        #[prost(bool, tag = "7")]
        lease_fenced: bool,
    }
    #[derive(Clone, PartialEq, Message)]
    struct OldHintReply {
        #[prost(bool, tag = "1")]
        accepted: bool,
        #[prost(string, tag = "2")]
        error: String,
    }
    #[test]
    fn disk_admission_protobuf_old_schema_and_new_field_interoperate_without_protocol_bump() {
        let old = OldWriteReply {
            success: false,
            error: "legacy refusal".into(),
            ..Default::default()
        };
        let upgraded = proto::WriteBlobResponse::decode(old.encode_to_vec().as_slice()).unwrap();
        assert!(!upgraded.no_room);
        let new = proto::WriteBlobResponse {
            no_room: true,
            error: "space".into(),
            ..Default::default()
        };
        let legacy = OldWriteReply::decode(new.encode_to_vec().as_slice()).unwrap();
        assert!(
            !legacy.success
                && !legacy.stage_fenced
                && !legacy.lease_fenced
                && !legacy.epoch_mismatch
                && legacy.superseded_by.is_none()
        );
        let hint = proto::HintResponse {
            no_room: true,
            error: "space".into(),
            ..Default::default()
        };
        assert!(!OldHintReply::decode(hint.encode_to_vec().as_slice()).unwrap().accepted);
        let old = OldHintReply {
            accepted: false,
            error: "old".into(),
        };
        assert!(!proto::HintResponse::decode(old.encode_to_vec().as_slice()).unwrap().no_room);
        assert_eq!(crate::protocol::PROTOCOL_VERSION, 9);
    }
}
