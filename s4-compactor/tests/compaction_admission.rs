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

//! Compaction within a disk budget, its order of durable steps, and its
//! publication racing client writes (plan FREE-SPACE-WARN.md, FSW-04-1).

use s4_compactor::{CompactionConfig, CompactionStats, CrashPoint, VolumeCompactor};
use s4_core::storage::capacity::{CapacityError, CapacitySource, DiskCapacity};
use s4_core::storage::disk_guard::{DiskGuard, DiskGuardConfig};
use s4_core::storage::BitcaskStorageEngine;
use s4_core::{StorageEngine, StorageError};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

const BUCKET: &str = "compaction-budget";

/// A filesystem whose free bytes the test sets.
struct Disk {
    total: u64,
    free: AtomicU64,
}
impl CapacitySource for Disk {
    fn measure(&self) -> Result<DiskCapacity, CapacityError> {
        Ok(DiskCapacity {
            total_bytes: self.total,
            available_bytes: self.free.load(Ordering::SeqCst),
        })
    }
}

/// A guard with a reserve of 100 000 bytes: compaction keeps 50 000 free.
async fn guard(free: u64) -> (Arc<DiskGuard>, Arc<Disk>) {
    let disk = Arc::new(Disk {
        total: 10_000_000,
        free: AtomicU64::new(free),
    });
    let guard = Arc::new(
        DiskGuard::new(
            DiskGuardConfig::new(0.7, 0.0, 100_000, Duration::from_secs(1)).unwrap(),
            disk.clone(),
        )
        .unwrap(),
    );
    guard.refresh().await.unwrap();
    (guard, disk)
}

async fn open(dir: &Path) -> BitcaskStorageEngine {
    BitcaskStorageEngine::new(dir.join("volumes"), dir.join("metadata_db"), 4096, 0, true)
        .await
        .unwrap()
}

fn content(tag: &str, i: usize) -> Vec<u8> {
    format!("{tag}-{i:04}-{}", "y".repeat(180)).into_bytes()
}

async fn put(engine: &BitcaskStorageEngine, key: &str, data: &[u8]) {
    engine
        .put_object(
            BUCKET,
            key,
            data,
            "application/octet-stream",
            &HashMap::new(),
        )
        .await
        .unwrap();
}

fn volumes(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join("volumes"))
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|name| name.starts_with("volume_"))
        .collect();
    names.sort();
    names
}

fn compactor(
    engine: &BitcaskStorageEngine,
    guard: Option<Arc<DiskGuard>>,
    crash_point: Option<CrashPoint>,
) -> VolumeCompactor {
    let config = CompactionConfig {
        seal_settle: Duration::ZERO,
        crash_point,
        ..CompactionConfig::on_demand(0.0, false, 24 * 3600)
    };
    VolumeCompactor::new(
        engine.volumes_dir().to_path_buf(),
        engine.index_db().clone(),
        engine.deduplicator().clone(),
        engine.volume_writer().clone(),
        config,
    )
    .with_journal(engine.journal_handle())
    .with_disk_guard(guard)
}

/// An engine with an early group of objects in volumes sealed by a restart
/// (all of them then deleted: those volumes are wholly dead), and a later
/// group in the volumes after it, half deleted (partly live).
async fn early_dead_late_half_live(
    dir: &Path,
) -> (BitcaskStorageEngine, BTreeMap<String, Vec<u8>>) {
    let engine = open(dir).await;
    for i in 0..12 {
        put(&engine, &format!("early/{i:04}"), &content("early", i)).await;
    }
    drop(engine);
    let engine = open(dir).await;
    let mut live = BTreeMap::new();
    for i in 0..24 {
        let key = format!("late/{i:04}");
        put(&engine, &key, &content("late", i)).await;
        live.insert(key, content("late", i));
    }
    drop(engine);
    // Every volume is sealed now; the next writes go to a new one.
    let engine = open(dir).await;
    for i in 0..12 {
        engine.delete_object(BUCKET, &format!("early/{i:04}")).await.unwrap();
    }
    for i in (0..24).step_by(2) {
        let key = format!("late/{i:04}");
        engine.delete_object(BUCKET, &key).await.unwrap();
        live.remove(&key);
    }
    (engine, live)
}

async fn verify(engine: &BitcaskStorageEngine, live: &BTreeMap<String, Vec<u8>>) {
    for (key, data) in live {
        let (read, _) = engine.get_object(BUCKET, key).await.unwrap();
        assert_eq!(&read, data, "{key}");
    }
    for i in 0..12 {
        assert!(engine.get_object(BUCKET, &format!("early/{i:04}")).await.is_err());
    }
}

#[tokio::test]
async fn a_partly_live_volume_without_room_is_skipped_and_a_dead_one_is_freed() {
    let dir = TempDir::new().unwrap();
    let (engine, live) = early_dead_late_half_live(dir.path()).await;
    let before = volumes(dir.path());
    // 60 000 free: 10 000 above the half reserve compaction keeps, less than
    // any copy and its new file need.
    let (guard, _) = guard(60_000).await;
    let stats: CompactionStats = compactor(&engine, Some(guard.clone()), None).run().await.unwrap();

    assert!(stats.volumes_skipped_no_room > 0, "{stats:?}");
    let skip = stats.no_room.expect("an example of a skip");
    assert_eq!(skip.kept, 50_000);
    assert!(skip.required > skip.available.saturating_sub(skip.kept));
    assert!(stats.no_room_summary().unwrap().contains("half the disk reserve"));
    assert!(
        stats.volumes_compacted > 0,
        "the wholly dead volumes are freed: {stats:?}"
    );
    assert!(!stats.complete);
    assert_eq!(stats.total_live_blobs, 0, "nothing was copied");
    assert!(volumes(dir.path()).len() < before.len());
    // A refused volume took nothing from the budget.
    assert_eq!(guard.snapshot().reserved_bytes, 0);
    // An incomplete run keeps the journal.
    assert!(!engine.journal().is_empty().unwrap());
    verify(&engine, &live).await;
}

#[tokio::test]
async fn with_room_every_candidate_is_compacted_and_the_journal_cleared() {
    let dir = TempDir::new().unwrap();
    let (engine, live) = early_dead_late_half_live(dir.path()).await;
    let (guard, _) = guard(5_000_000).await;
    let stats = compactor(&engine, Some(guard), None).run().await.unwrap();
    assert_eq!(stats.volumes_skipped_no_room, 0, "{stats:?}");
    assert!(stats.total_live_blobs > 0);
    assert!(stats.complete, "{stats:?}");
    assert!(engine.journal().is_empty().unwrap());
    verify(&engine, &live).await;
    drop(engine);
    // Records name the copies themselves, not only through the relocation table.
    let engine = open(dir.path()).await;
    verify(&engine, &live).await;
}

#[tokio::test]
async fn an_unmeasured_disk_defers_copies_rather_than_guessing() {
    struct Offline;
    impl CapacitySource for Offline {
        fn measure(&self) -> Result<DiskCapacity, CapacityError> {
            Err(CapacityError::Measurement("offline".into()))
        }
    }
    let dir = TempDir::new().unwrap();
    let (engine, live) = early_dead_late_half_live(dir.path()).await;
    let guard = Arc::new(
        DiskGuard::new(
            DiskGuardConfig::new(0.7, 0.0, 100_000, Duration::from_secs(1)).unwrap(),
            Arc::new(Offline),
        )
        .unwrap(),
    );
    let stats = compactor(&engine, Some(guard), None).run().await.unwrap();
    assert!(stats.volumes_deferred_unmeasured > 0, "{stats:?}");
    assert_eq!(stats.total_live_blobs, 0);
    assert!(!stats.complete);
    verify(&engine, &live).await;
}

#[tokio::test]
async fn a_poisoned_index_stops_the_run_before_it_changes_anything() {
    let dir = TempDir::new().unwrap();
    let (engine, live) = early_dead_late_half_live(dir.path()).await;
    let before = volumes(dir.path());
    engine.index_write_state().mark_poisoned();
    let result = compactor(&engine, None, None).run().await;
    assert!(
        matches!(result, Err(StorageError::IndexPoisoned)),
        "{result:?}"
    );
    assert_eq!(volumes(dir.path()), before);
    verify(&engine, &live).await;
}

#[tokio::test]
async fn a_dry_run_changes_nothing_not_even_orphaned_entries() {
    let dir = TempDir::new().unwrap();
    let (engine, live) = early_dead_late_half_live(dir.path()).await;
    let orphan = [9u8; 32];
    engine.deduplicator().register_content(orphan, 1, 0).unwrap();
    let before = volumes(dir.path());
    let config = CompactionConfig {
        seal_settle: Duration::ZERO,
        ..CompactionConfig::on_demand(0.0, true, 24 * 3600)
    };
    let stats = VolumeCompactor::new(
        engine.volumes_dir().to_path_buf(),
        engine.index_db().clone(),
        engine.deduplicator().clone(),
        engine.volume_writer().clone(),
        config,
    )
    .run()
    .await
    .unwrap();
    assert_eq!(stats.volumes_compacted, 0);
    assert_eq!(volumes(dir.path()), before);
    assert!(engine.deduplicator().get_entry(&orphan).unwrap().is_some());
    assert!(!engine.journal().is_empty().unwrap());
    compactor(&engine, None, None).run().await.unwrap();
    assert!(engine.deduplicator().get_entry(&orphan).unwrap().is_none());
    verify(&engine, &live).await;
}

#[tokio::test]
async fn a_crash_at_any_step_keeps_every_acknowledged_object() {
    for point in [
        CrashPoint::Copied,
        CrashPoint::Synced,
        CrashPoint::Published,
        CrashPoint::Renamed,
    ] {
        let dir = TempDir::new().unwrap();
        let (engine, live) = early_dead_late_half_live(dir.path()).await;
        let stats = compactor(&engine, None, Some(point)).run().await.unwrap();
        assert!(stats.errors > 0, "{point:?} stopped a volume: {stats:?}");
        drop(engine);
        // What a restart finds on disk.
        let engine = open(dir.path()).await;
        verify(&engine, &live).await;
        let stats = compactor(&engine, None, None).run().await.unwrap();
        assert!(stats.complete, "{point:?}: {stats:?}");
        verify(&engine, &live).await;
        assert!(
            !volumes(dir.path()).iter().any(|name| name.ends_with(".compacted")),
            "{point:?}: a leftover is removed"
        );
        drop(engine);
        let engine = open(dir.path()).await;
        verify(&engine, &live).await;
    }
}

#[tokio::test]
async fn a_partly_unreadable_volume_is_kept_whole() {
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    for i in 0..12 {
        put(&engine, &format!("k/{i:04}"), &content("k", i)).await;
    }
    drop(engine);
    // Corrupt the header of the third blob of volume 0.
    let path: PathBuf = dir.path().join("volumes").join("volume_000000.dat");
    let mut bytes = std::fs::read(&path).unwrap();
    let blob = bytes.len() / 12;
    for byte in &mut bytes[2 * blob..2 * blob + 16] {
        *byte = 0xff;
    }
    std::fs::write(&path, &bytes).unwrap();
    let engine = open(dir.path()).await;
    engine.delete_object(BUCKET, "k/0000").await.unwrap();
    let stats = compactor(&engine, None, None).run().await.unwrap();
    assert!(path.exists(), "the source is kept: {stats:?}");
    assert!(!stats.complete);
    let (read, _) = engine.get_object(BUCKET, "k/0001").await.unwrap();
    assert_eq!(read, content("k", 1));
}

/// Writers overwrite, deduplicate against blobs in sealed volumes and
/// delete, readers read, while compaction keeps moving the sealed volumes.
/// Every acknowledged state is what the engine holds at the end, also
/// after a restart, when no relocation table translates stale records.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publication_races_client_writes_without_losing_or_resurrecting_anything() {
    let dir = TempDir::new().unwrap();
    let engine = Arc::new(open(dir.path()).await);
    // A pool of contents, so that new writes keep hitting existing blobs.
    let pool: Vec<Vec<u8>> = (0..6).map(|i| content("pool", i)).collect();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..3usize {
        let engine = engine.clone();
        let pool = pool.clone();
        let stop = stop.clone();
        writers.push(tokio::spawn(async move {
            let mut last: BTreeMap<String, Option<Vec<u8>>> = BTreeMap::new();
            let mut step = 0usize;
            while !stop.load(Ordering::SeqCst) {
                let key = format!("w{w}/{:03}", step % 17);
                if step % 5 == 4 {
                    engine.delete_object(BUCKET, &key).await.unwrap();
                    last.insert(key.clone(), None);
                } else {
                    let data = if step.is_multiple_of(2) {
                        pool[(step + w) % pool.len()].clone()
                    } else {
                        content(&format!("w{w}"), step)
                    };
                    put(&engine, &key, &data).await;
                    last.insert(key.clone(), Some(data));
                }
                // The writer's own last state reads back at once.
                match (&last[&key], engine.get_object(BUCKET, &key).await) {
                    (Some(data), Ok((read, _))) => assert_eq!(&read, data, "{key}"),
                    (None, Err(_)) => {}
                    (expected, read) => panic!("{key}: expected {expected:?}, read {read:?}"),
                }
                step += 1;
            }
            last
        }));
    }
    let compactions = {
        let engine = engine.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            let mut runs = 0u32;
            let mut moved = 0u64;
            while !stop.load(Ordering::SeqCst) {
                let stats = compactor(&engine, None, None).run().await.unwrap();
                moved += stats.total_live_blobs;
                runs += 1;
            }
            (runs, moved)
        })
    };
    tokio::time::sleep(Duration::from_secs(4)).await;
    stop.store(true, Ordering::SeqCst);
    let mut expected = BTreeMap::new();
    for writer in writers {
        expected.extend(writer.await.unwrap());
    }
    let (runs, moved) = compactions.await.unwrap();
    assert!(
        runs > 1 && moved > 0,
        "compaction ran ({runs}) and moved blobs ({moved})"
    );

    let check = |engine: Arc<BitcaskStorageEngine>, expected: BTreeMap<String, Option<Vec<u8>>>| async move {
        for (key, data) in expected {
            match (data, engine.get_object(BUCKET, &key).await) {
                (Some(data), Ok((read, _))) => assert_eq!(read, data, "{key}"),
                (None, Err(_)) => {}
                (data, read) => panic!("{key}: expected {data:?}, read {read:?}"),
            }
        }
    };
    check(engine.clone(), expected.clone()).await;
    compactor(&engine, None, None).run().await.unwrap();
    check(engine.clone(), expected.clone()).await;
    drop(engine);
    let engine = Arc::new(open(dir.path()).await);
    check(engine, expected).await;
}

#[tokio::test]
async fn an_open_multipart_stream_keeps_lazy_segments_readable_through_delete_and_compaction() {
    use tokio::io::AsyncReadExt;
    let dir = TempDir::new().unwrap();
    let engine = open(dir.path()).await;
    let metadata = HashMap::new();
    engine
        .create_multipart_session("lazy", BUCKET, "composite", "text/plain", &metadata)
        .await
        .unwrap();
    let bodies = [vec![7u8; 2048], vec![9u8; 2048]];
    let mut parts = Vec::new();
    for (n, body) in bodies.iter().enumerate() {
        parts.push(
            engine
                .upload_part_streaming(
                    "lazy",
                    n as u32 + 1,
                    Box::new(std::io::Cursor::new(body.clone())),
                    body.len() as u64,
                )
                .await
                .unwrap()
                .record,
        );
    }
    engine.mark_session_completing("lazy").await.unwrap();
    engine
        .complete_multipart_native(
            BUCKET,
            "composite",
            "lazy",
            &parts,
            "etag-2",
            "text/plain",
            &metadata,
        )
        .await
        .unwrap();
    let mut stream = engine
        .open_object_stream(BUCKET, "composite", Default::default())
        .await
        .unwrap();
    // No segment descriptor has been opened yet. Its object is deleted while
    // this already-started GET must still deliver the acknowledged snapshot.
    engine.delete_object(BUCKET, "composite").await.unwrap();
    let before = volumes(dir.path());
    let stats = compactor(&engine, None, None).run().await.unwrap();
    assert!(!stats.complete, "active readers defer unlink: {stats:?}");
    assert!(
        stats.volumes_skipped > 0,
        "reader deferral is visible: {stats:?}"
    );
    assert!(!volumes(dir.path()).is_empty());
    let mut read = Vec::new();
    stream.body.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, bodies.concat());
    drop(stream);
    let stats = compactor(&engine, None, None).run().await.unwrap();
    assert!(
        stats.complete,
        "closing the reader permits reclamation: {stats:?}"
    );
    assert!(volumes(dir.path()).len() < before.len());
}
