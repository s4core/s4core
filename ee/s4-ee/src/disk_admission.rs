// Copyright 2026 S4Core Team
//
// Licensed under the Elastic License 2.0;
// you may not use this file except in compliance with the Elastic License 2.0.

//! Physical EC shards contain user data even though their namespace is internal.
use s4_core::storage::{
    disk_guard::WriteKind,
    write_admission::{DataWriteClassifier, NamespaceWriteClassifier},
};

/// Edition-owned interpretation of the physical EC shard namespace.
pub struct EcWriteClassifier;
impl DataWriteClassifier for EcWriteClassifier {
    fn classify(&self, bucket: &str, key: &str) -> WriteKind {
        if bucket == s4_core::types::SYSTEM_BUCKET && key.starts_with("__s4_ec_v1/shards/") {
            WriteKind::ClientData
        } else {
            NamespaceWriteClassifier.classify(bucket, key)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use s4_core::storage::{
        capacity::{CapacityError, CapacitySource, DiskCapacity},
        disk_guard::{DiskGuard, DiskGuardConfig},
        BitcaskStorageEngine,
    };
    use s4_core::{StorageEngine, StorageError};
    use std::{collections::HashMap, sync::Arc, time::Duration};
    #[test]
    fn shards_preserve_reserve_while_control_metadata_may_use_it() {
        assert_eq!(
            EcWriteClassifier.classify("__system__", "__s4_ec_v1/shards/set/chunk"),
            WriteKind::ClientData
        );
        assert_eq!(
            EcWriteClassifier.classify("__system__", "__s4_ec_v1/manifests/set"),
            WriteKind::Internal
        );
        assert_eq!(
            EcWriteClassifier.classify("bucket", "key"),
            WriteKind::ClientData
        );
    }

    #[tokio::test]
    async fn disk_admission_protects_real_hidden_shard_writes_while_metadata_uses_internal_budget()
    {
        struct Full;
        impl CapacitySource for Full {
            fn measure(&self) -> Result<DiskCapacity, CapacityError> {
                Ok(DiskCapacity {
                    total_bytes: 16 * 1024 * 1024,
                    available_bytes: 512 * 1024,
                })
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.7, 0.0, 1024 * 1024, Duration::from_secs(1)).unwrap(),
                Arc::new(Full),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        let engine = BitcaskStorageEngine::new(
            dir.path().join("volumes"),
            dir.path().join("metadata"),
            1024 * 1024,
            4096,
            true,
        )
        .await
        .unwrap()
        .with_data_write_classifier(Arc::new(EcWriteClassifier))
        .with_write_admission(guard);
        assert!(matches!(
            engine
                .put_object(
                    "__system__",
                    "__s4_ec_v1/shards/set/chunk",
                    b"user data",
                    "application/octet-stream",
                    &HashMap::new()
                )
                .await,
            Err(StorageError::InsufficientSpace { .. })
        ));
        engine
            .put_object(
                "__system__",
                "__s4_ec_v1/manifests/set",
                b"control metadata",
                "application/octet-stream",
                &HashMap::new(),
            )
            .await
            .unwrap();
        assert!(engine.head_object("__system__", "__s4_ec_v1/shards/set/chunk").await.is_err());
    }
}
