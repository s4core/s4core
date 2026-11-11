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

//! Error types for the cluster subsystem.

use thiserror::Error;

/// Errors that can occur in the cluster subsystem.
#[derive(Error, Debug)]
pub enum ClusterError {
    /// This replica has insufficient physical space; it remains reachable.
    #[error("replica has no room: {0}")]
    NoRoom(String),
    /// This node's metadata index refuses every write until it restarts.
    /// Not a lack of room (never `507`), a fencing, data loss or a lost
    /// connection: the write is retried elsewhere or later, a hint waits.
    #[error("{0}")]
    IndexPoisoned(String),
    /// I/O error (file operations, network).
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Codec serialization/deserialization error.
    #[error("codec error: {0}")]
    Codec(String),

    /// Gossip protocol error.
    #[error("gossip protocol error: {0}")]
    Gossip(String),

    /// Cluster configuration is invalid.
    #[error("configuration error: {0}")]
    Config(String),

    /// Node identity error (generation or persistence).
    #[error("node identity error: {0}")]
    Identity(String),

    /// gRPC inter-node communication error.
    #[error("RPC error: {0}")]
    Rpc(String),

    /// The peer explicitly does not implement this RPC (not a network failure).
    #[error("RPC is not implemented by peer: {0}")]
    RpcUnimplemented(String),

    /// The replica explicitly refused admission; replaying it as repair is forbidden.
    #[error("replica fenced mutation: {0}")]
    ReplicaFenced(String),

    /// TLS configuration error.
    #[error("TLS error: {0}")]
    Tls(String),

    /// Operation exceeds the current license limits (CE or EE tier).
    #[error("license limit: {0}")]
    LicenseLimit(String),

    /// Requested feature requires an Enterprise license.
    #[error("enterprise feature required: {0}")]
    EnterpriseRequired(String),

    /// Data placement error (routing, hash ring, bucket assignment).
    #[error("placement error: {0}")]
    Placement(String),

    /// EC pool has no erasure set left that can take a new object.
    ///
    /// Distinct from `Placement`: the cluster is healthy and routing works,
    /// the pool is simply out of space. The operator action differs — add a
    /// set or free space, rather than repair the cluster.
    #[error("insufficient storage capacity: {0}")]
    InsufficientCapacity(String),

    /// Quorum write did not reach the required number of replicas.
    #[error("quorum not met: needed {needed}, got {achieved}")]
    QuorumNotMet {
        /// Number of ACKs required for quorum.
        needed: u8,
        /// Number of ACKs actually received.
        achieved: u8,
    },

    /// A quorum operation timed out waiting for replica responses.
    #[error("write timeout after {0:?}")]
    WriteTimeout(std::time::Duration),

    /// Topology epoch mismatch between coordinator and replica.
    #[error("epoch mismatch: coordinator={coordinator}, replica={replica}")]
    EpochMismatch {
        /// Coordinator's epoch.
        coordinator: u64,
        /// Replica's epoch.
        replica: u64,
    },

    /// The coordinator used a pool placement generation below this replica's floor.
    #[error("placement generation fenced: coordinator={coordinator}, minimum={minimum}")]
    PlacementGenerationFenced {
        /// Generation supplied by the coordinator (zero for a legacy sender).
        coordinator: u64,
        /// Minimum generation admitted by this replica.
        minimum: u64,
    },

    /// A quorum read operation timed out waiting for replica responses.
    #[error("read timeout after {0:?}")]
    ReadTimeout(std::time::Duration),

    /// The cluster cannot answer right now, and nothing is broken.
    ///
    /// Kept apart from [`ClusterError::Storage`] because the two mean opposite
    /// things to a caller: a storage error is a fault to investigate, while
    /// this is a healthy cluster that is missing too many replicas to answer
    /// safely. HTTP says the same with 503 rather than 500, and answering 500
    /// here would send an operator looking for a bug that is not there.
    #[error("{0}")]
    Unavailable(String),

    /// Every replica that answered holds the object as an erasure-coded
    /// namespace entry, with no bytes of its own: the object was moved into
    /// an erasure set, and its bytes are read through the EC runtime. A
    /// caller that took the object for a hot replicated one a moment before
    /// reads it there.
    #[error(
        "{bucket}/{key} is erasure coded on all {replicas} replica(s) that answered; its bytes \
         must be read through the EC runtime"
    )]
    ErasureCodedOnly {
        /// Bucket name.
        bucket: String,
        /// Object key.
        key: String,
        /// Replicas that answered.
        replicas: usize,
    },

    /// Object not found on any replica.
    #[error("object not found: {bucket}/{key}")]
    ObjectNotFound {
        /// Bucket name.
        bucket: String,
        /// Object key.
        key: String,
    },

    /// Multipart upload session was not found on enough replicas.
    #[error("multipart upload not found: {upload_id}")]
    MultipartUploadNotFound {
        /// Upload ID.
        upload_id: String,
    },

    /// Multipart manifest references parts that are missing or mismatched.
    #[error("invalid multipart part for upload {upload_id}: {message}")]
    InvalidMultipartPart {
        /// Upload ID.
        upload_id: String,
        /// Human-readable validation failure.
        message: String,
    },

    /// A non-final multipart part is smaller than the S3 minimum.
    #[error("multipart part too small: part {part_number}, size {size}")]
    MultipartPartTooSmall {
        /// Part number.
        part_number: u32,
        /// Part size in bytes.
        size: u64,
    },

    /// Local storage engine error during replica write.
    #[error("storage error: {0}")]
    Storage(String),
}

impl ClusterError {
    /// Whether a node refused because its metadata index is poisoned.
    pub fn is_index_poisoned(&self) -> bool {
        matches!(self, Self::IndexPoisoned(_))
    }

    /// Preserve admission refusals across the storage/cluster boundary.
    pub fn from_storage(error: s4_core::StorageError) -> Self {
        if error.is_index_poisoned() {
            return Self::IndexPoisoned(s4_core::StorageError::IndexPoisoned.to_string());
        }
        match error {
            error @ s4_core::StorageError::InsufficientSpace { .. } => {
                metrics::counter!("s4_disk_write_refused_total", "path" => "replica").increment(1);
                Self::NoRoom(error.to_string())
            }
            other => Self::Storage(other.to_string()),
        }
    }
}
