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

//! Volume compaction — reclaims dead space from append-only volume files.
//!
//! Volumes are immutable once sealed: the writer goes on in a new volume after
//! every start, and compaction seals the active one before it reclaims it. A
//! sealed volume is reclaimed whole, never rewritten in place:
//!
//! 1. Its live blobs are copied to the active volume within a budget admitted
//!    before the first copy ([`DiskGuard::admit_compaction`]): the copies,
//!    their journal growth and new files, leaving half the reserve free. A
//!    volume the budget does not cover is skipped, not started.
//! 2. The copies are synced to disk.
//! 3. Under the index's relocation barrier the volume is retired: from then on
//!    a commit that names one of its locations names the copy instead, and a
//!    read opens the copy.
//! 4. The references to the volume are re-read and, under the barrier again,
//!    moved to the copies in one atomic, durable batch.
//! 5. Only when no reference to the volume is left is it removed, the
//!    directory synced after the rename and after the removal.
//!
//! A failure or a cancellation before step 5 keeps the source volume; copies
//! already written are dead data the next run reclaims. A poisoned index stops
//! the run at once.

use s4_core::error::StorageError;
use s4_core::storage::disk_guard::DiskGuard;
use s4_core::storage::{
    sync_directory, BatchAction, BatchOp, CompactionBudget, Deduplicator, IndexDb, JournalEntry,
    JournalEventType, KeyspaceId, MetadataJournal, VolumeReader, VolumeWriter,
};
use s4_core::types::{BlobHeader, BlobId, BlobRefEntry, CompositeManifest, IndexRecord};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

/// Room allowed for each volume file a copy may create, beyond its bytes:
/// file-system block rounding and the file's own metadata.
const FILE_ALLOWANCE: u64 = CompactionBudget::FILE_CREATION_BYTES;

/// Operations per commit when compaction removes the entries nothing names.
const PURGE_BATCH: usize = 10_000;

/// Configuration for the compaction process.
#[derive(Debug, Clone)]
pub struct CompactionConfig {
    /// Minimum fragmentation ratio (0.0–1.0) to trigger compaction.
    /// Default: 0.3 (30% dead space).
    pub fragmentation_threshold: f64,
    /// Minimum dead bytes in a volume to consider it for compaction.
    /// Default: 10MB. Prevents compacting nearly-empty volumes.
    pub min_dead_bytes: u64,
    /// Maximum age (seconds) for multipart upload sessions before the
    /// compactor considers them expired and purges their metadata.
    /// Default: 86400 (24 hours).  Must match or exceed the server's
    /// `S4_MULTIPART_UPLOAD_TTL_HOURS` setting.
    pub multipart_session_ttl_secs: u64,
    /// Maximum number of volumes to compact in a single run.
    /// Default: 10. Prevents long-running compaction.
    /// Set to 0 for unlimited.
    pub max_volumes_per_run: usize,
    /// Whether to compact (clear) the metadata journal after each run.
    /// Default: true (safe for single-node). Set to false in federation
    /// mode where journal compaction is managed by the replication layer.
    pub compact_journal: bool,
    /// Maximum volume size (bytes) for new compacted volumes.
    pub max_volume_size: u64,
    /// Whether to perform a dry run (report only, don't compact).
    pub dry_run: bool,
    /// How long after sealing the active volume compaction waits before it
    /// reads which of its blobs are live: a write that put its blob there
    /// just before the seal commits its record meanwhile.
    pub seal_settle: Duration,
    /// Testing only: stop a volume's compaction at this point, as a crash
    /// would, to check what a restart finds on disk.
    #[doc(hidden)]
    pub crash_point: Option<CrashPoint>,
}

/// Where a test stops a volume's compaction ([`CompactionConfig::crash_point`]).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
    /// The copies are written, not yet synced.
    Copied,
    /// The copies are synced; nothing names them.
    Synced,
    /// The references name the copies; the source is still in place.
    Published,
    /// The source is renamed to `.compacted`, not yet removed.
    Renamed,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            fragmentation_threshold: 0.3,
            min_dead_bytes: 10 * 1024 * 1024,      // 10MB
            multipart_session_ttl_secs: 24 * 3600, // 24 hours
            max_volumes_per_run: 10,
            compact_journal: true,
            max_volume_size: 1024 * 1024 * 1024, // 1GB
            dry_run: false,
            seal_settle: Duration::from_secs(5),
            crash_point: None,
        }
    }
}

impl CompactionConfig {
    /// Resolves multipart session TTL from environment variables.
    ///
    /// Priority: `S4_COMPACTION_MULTIPART_TTL_SECS` (seconds, for testing)
    /// → `S4_MULTIPART_UPLOAD_TTL_HOURS` (hours) → default 24 hours.
    pub fn multipart_ttl_from_env() -> u64 {
        std::env::var("S4_COMPACTION_MULTIPART_TTL_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or_else(|| {
                std::env::var("S4_MULTIPART_UPLOAD_TTL_HOURS")
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(24)
                    * 3600
            })
    }

    /// Returns a config suitable for on-demand compaction via admin API.
    /// No volume limit, no minimum dead bytes, low threshold.
    pub fn on_demand(threshold: f64, dry_run: bool, multipart_session_ttl_secs: u64) -> Self {
        Self {
            fragmentation_threshold: threshold,
            min_dead_bytes: 0,
            max_volumes_per_run: 0, // unlimited
            multipart_session_ttl_secs,
            dry_run,
            ..Default::default()
        }
    }
}

/// Result of compacting a single volume.
#[derive(Debug, Clone)]
pub struct CompactionResult {
    /// Volume ID that was compacted.
    pub source_volume_id: u32,
    /// Number of live blobs copied.
    pub live_blobs_copied: u64,
    /// Number of dead blobs skipped.
    pub dead_blobs_skipped: u64,
    /// Bytes reclaimed (dead space freed).
    pub bytes_reclaimed: u64,
    /// New volume ID where live blobs were written.
    pub target_volume_id: Option<u32>,
}

/// A volume skipped because its copies would not leave half the reserve free.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoRoomSkip {
    /// The volume skipped.
    pub volume_id: u32,
    /// Physical growth its compaction needs: copies, journal, new files.
    pub required: u64,
    /// Free bytes after outstanding allocations at the decision.
    pub available: u64,
    /// Bytes compaction must leave free: half the reserve.
    pub kept: u64,
}

/// Aggregate statistics for a compaction run.
#[derive(Debug, Clone, Default)]
pub struct CompactionStats {
    /// Total volumes scanned.
    pub volumes_scanned: u64,
    /// Volumes that were compacted.
    pub volumes_compacted: u64,
    /// Volumes skipped (below threshold).
    pub volumes_skipped: u64,
    /// Volumes skipped because their compaction would not leave half the
    /// reserve free; the first of them, as an example, in `no_room`.
    pub volumes_skipped_no_room: u64,
    /// The first volume skipped for room in this run.
    pub no_room: Option<NoRoomSkip>,
    /// Volumes deferred because the disk could not be measured.
    pub volumes_deferred_unmeasured: u64,
    /// Total live blobs copied.
    pub total_live_blobs: u64,
    /// Total dead blobs removed.
    pub total_dead_blobs: u64,
    /// Total bytes reclaimed.
    pub total_bytes_reclaimed: u64,
    /// Errors encountered (non-fatal).
    pub errors: u64,
    /// Whether every candidate volume was reclaimed: no skip, deferral,
    /// error or run limit. Only such a run clears the metadata journal.
    pub complete: bool,
}

impl CompactionStats {
    /// The one WARN line a run with volumes skipped for room deserves.
    pub fn no_room_summary(&self) -> Option<String> {
        let skip = self.no_room?;
        Some(format!(
            "Compaction skipped {} volume(s) for room: volume {} needs {} bytes beyond the {} \
             bytes it must leave free (half the disk reserve), {} bytes are available",
            self.volumes_skipped_no_room, skip.volume_id, skip.required, skip.kept, skip.available
        ))
    }
}

/// Per-volume fragmentation analysis.
#[derive(Debug, Clone)]
pub struct VolumeAnalysis {
    /// Volume ID.
    pub volume_id: u32,
    /// Total bytes used by blobs (live + dead).
    pub total_bytes: u64,
    /// Bytes used by live blobs.
    pub live_bytes: u64,
    /// Bytes used by dead blobs.
    pub dead_bytes: u64,
    /// Number of live blobs.
    pub live_count: u64,
    /// Number of dead blobs.
    pub dead_count: u64,
    /// Fragmentation ratio (dead_bytes / total_bytes).
    pub fragmentation: f64,
    /// Whether the scan read every blob up to the end of the file. A volume
    /// read only in part is never compacted: what follows may be live.
    pub read_to_end: bool,
}

/// One live blob of a volume: where it is, how large, and who names it.
struct LiveBlob {
    offset: u64,
    bytes: u64,
}

/// The references to one volume found outside the barrier.
#[derive(Default)]
struct References {
    records: Vec<(KeyspaceId, String, IndexRecord)>,
    dedup: Vec<[u8; 32]>,
    blob_refs: Vec<BlobId>,
    /// A record or live entry names an offset that was not copied.
    unmoved: Option<String>,
}

/// Why a volume was not reclaimed this run.
enum Outcome {
    Reclaimed(CompactionResult),
    NoRoom(NoRoomSkip),
    Unmeasured,
    Readers,
    Kept(String),
}

/// The volume compactor.
///
/// Holds references to the storage components needed for compaction.
/// Designed to be called from a background worker or CLI tool.
pub struct VolumeCompactor {
    volumes_dir: PathBuf,
    index_db: Arc<IndexDb>,
    deduplicator: Deduplicator,
    volume_writer: Arc<RwLock<VolumeWriter>>,
    config: CompactionConfig,
    journal: Option<Arc<MetadataJournal>>,
    disk_guard: Option<Arc<DiskGuard>>,
}

fn crash(at: CrashPoint) -> StorageError {
    StorageError::InvalidOperation {
        operation: "compaction".into(),
        reason: format!("stopped at {at:?}"),
    }
}

impl VolumeCompactor {
    fn stop_at(&self, point: CrashPoint) -> Result<(), StorageError> {
        match self.config.crash_point {
            Some(at) if at == point => Err(crash(at)),
            _ => Ok(()),
        }
    }

    /// Creates a new compactor.
    pub fn new(
        volumes_dir: PathBuf,
        index_db: Arc<IndexDb>,
        deduplicator: Deduplicator,
        volume_writer: Arc<RwLock<VolumeWriter>>,
        config: CompactionConfig,
    ) -> Self {
        Self {
            volumes_dir,
            index_db,
            deduplicator,
            volume_writer,
            config,
            journal: None,
            disk_guard: None,
        }
    }

    /// The same compactor, journaling every record it moves in `journal` —
    /// the storage engine's own, so the entries take its sequence. A record
    /// moved is a mutation of the index like any other: without its entry a
    /// recovery from the journal would put back the record's old location,
    /// in a volume the compaction deleted.
    pub fn with_journal(mut self, journal: Arc<MetadataJournal>) -> Self {
        self.journal = Some(journal);
        self
    }

    /// The same compactor, admitting its growth through the node's disk
    /// guard: each volume's copies must leave half the reserve free. Without
    /// one (an engine without admission) nothing is refused for room.
    pub fn with_disk_guard(mut self, guard: Option<Arc<DiskGuard>>) -> Self {
        self.disk_guard = guard;
        self
    }

    fn volume_path(&self, volume_id: u32) -> PathBuf {
        self.volumes_dir.join(format!("volume_{volume_id:06}.dat"))
    }

    /// Runs a full compaction cycle.
    ///
    /// 1. Discovers all volume files
    /// 2. Analyzes fragmentation for each
    /// 3. Compacts volumes above the threshold
    ///
    /// Fast-path: if both dedup and blob_ref indices are empty (no live data
    /// exists anywhere), sealed volumes are removed outright.
    ///
    /// # Errors
    ///
    /// [`StorageError::IndexPoisoned`] stops the run wherever it is found:
    /// nothing more is written, the journal is not cleared.
    pub async fn run(&self) -> Result<CompactionStats, StorageError> {
        let mut stats = CompactionStats {
            complete: true,
            ..Default::default()
        };
        let state = self.index_db.write_state().clone();
        state.check()?;
        if !self.config.dry_run {
            self.remove_leftovers().await;
        }

        // Step 1: Discover volume files
        let volume_ids = self.discover_volumes().await?;
        info!("Compactor: discovered {} volume files", volume_ids.len());

        // Step 1b: Purge orphaned dedup/blob_ref entries before building indices.
        // A dry run changes nothing, this included.
        if !self.config.dry_run {
            match self.purge_orphaned_refs().await {
                Ok((dedup_purged, blob_ref_purged)) => {
                    if dedup_purged > 0 || blob_ref_purged > 0 {
                        info!(
                            "Compactor: orphan purge complete — {} dedup + {} blob_ref entries removed",
                            dedup_purged, blob_ref_purged
                        );
                    }
                }
                Err(e) if e.is_index_poisoned() => return Err(e),
                Err(e) => {
                    warn!("Compactor: orphan purge failed (non-fatal): {}", e);
                    stats.complete = false;
                }
            }
        }

        let (mut dedup_index, mut blob_ref_index) = self.liveness().await?;

        // Step 3: the volume being written is not sealed. Seal it when it is
        // worth reclaiming; volumes below the writer's are sealed for good.
        let mut current_volume_id = self.volume_writer.read().await.current_volume_id();
        if !self.config.dry_run && volume_ids.contains(&current_volume_id) {
            let analysis =
                self.analyze_volume(current_volume_id, &dedup_index, &blob_ref_index).await?;
            if self.worth_compacting(&analysis) {
                if let Some(sealed) = self.volume_writer.write().await.seal().await? {
                    info!("Compactor: sealed active volume {sealed} to reclaim it");
                    tokio::time::sleep(self.config.seal_settle).await;
                    (dedup_index, blob_ref_index) = self.liveness().await?;
                }
                current_volume_id = self.volume_writer.read().await.current_volume_id();
            }
        }
        let sealed: Vec<u32> =
            volume_ids.iter().copied().filter(|id| *id < current_volume_id).collect();

        // Fast-path: if BOTH indices are empty, no live data exists anywhere.
        if dedup_index.is_empty() && blob_ref_index.is_empty() {
            return self.purge_all_dead_volumes(&sealed, stats).await;
        }

        // Step 4: Analyze and compact
        let mut compacted = 0usize;
        let max_per_run = self.config.max_volumes_per_run;
        for &vol_id in &sealed {
            state.check()?;
            stats.volumes_scanned += 1;
            if self.index_db.relocations().has_readers_for(vol_id) {
                stats.volumes_skipped += 1;
                stats.complete = false;
                continue;
            }

            let analysis = match self.analyze_volume(vol_id, &dedup_index, &blob_ref_index).await {
                Ok(analysis) => analysis,
                Err(e) => {
                    warn!("Compactor: failed to analyze volume {}: {}", vol_id, e);
                    stats.errors += 1;
                    stats.complete = false;
                    continue;
                }
            };
            let unreadable =
                analysis.total_bytes == 0 && analysis.live_count == 0 && analysis.dead_count == 0;
            let should_compact = if unreadable {
                let file_size = tokio::fs::metadata(self.volume_path(vol_id))
                    .await
                    .map(|m| m.len())
                    .unwrap_or(0);
                // Unreadable from offset 0: only safe to remove if no live
                // index entry references this volume — otherwise bit-rot or
                // corruption could cause us to destroy live data.
                let has_live_refs = dedup_index.keys().any(|(vid, _)| *vid == vol_id)
                    || blob_ref_index.keys().any(|(vid, _)| *vid == vol_id);
                if file_size == 0 {
                    false
                } else if has_live_refs {
                    warn!(
                        "Compactor: volume {} has {} bytes on disk, 0 readable blobs, \
                         but live index entries reference it — NOT deleting \
                         (possible bit-rot / corruption, needs manual inspection)",
                        vol_id, file_size
                    );
                    stats.complete = false;
                    false
                } else {
                    warn!(
                        "Compactor: volume {} has {} bytes on disk but 0 readable blobs \
                         and no live index references — treating as dead",
                        vol_id, file_size
                    );
                    true
                }
            } else if !analysis.read_to_end {
                warn!(
                    "Compactor: volume {} could not be read to its end; it is kept \
                     (possible bit-rot / corruption, needs manual inspection)",
                    vol_id
                );
                stats.errors += 1;
                stats.complete = false;
                false
            } else {
                self.worth_compacting(&analysis)
            };

            if !should_compact {
                debug!(
                    "Compactor: skipping volume {} (frag: {:.1}%, dead: {} bytes, live: {} blobs)",
                    vol_id,
                    analysis.fragmentation * 100.0,
                    analysis.dead_bytes,
                    analysis.live_count,
                );
                stats.volumes_skipped += 1;
                continue;
            }
            if self.config.dry_run {
                info!(
                    "Compactor [DRY-RUN]: would compact volume {} \
                     (frag: {:.1}%, dead: {} bytes, live: {} blobs)",
                    vol_id,
                    analysis.fragmentation * 100.0,
                    analysis.dead_bytes,
                    analysis.live_count,
                );
                stats.volumes_skipped += 1;
                continue;
            }

            let outcome = if unreadable || analysis.live_count == 0 {
                self.retire_dead_volume(vol_id).await
            } else {
                self.compact_volume(vol_id, &dedup_index, &blob_ref_index).await
            };
            match outcome {
                Ok(Outcome::Reclaimed(result)) => {
                    info!(
                        "Compactor: compacted volume {} -> {}: \
                         {} live blobs copied, {} dead skipped, \
                         {} bytes reclaimed",
                        vol_id,
                        result.target_volume_id.unwrap_or(0),
                        result.live_blobs_copied,
                        result.dead_blobs_skipped,
                        result.bytes_reclaimed,
                    );
                    stats.total_live_blobs += result.live_blobs_copied;
                    stats.total_dead_blobs += result.dead_blobs_skipped;
                    stats.total_bytes_reclaimed += result.bytes_reclaimed;
                    stats.volumes_compacted += 1;
                    compacted += 1;
                }
                Ok(Outcome::NoRoom(skip)) => {
                    debug!(
                        volume_id = vol_id,
                        required = skip.required,
                        available = skip.available,
                        kept = skip.kept,
                        "Compactor: volume skipped for room"
                    );
                    stats.volumes_skipped_no_room += 1;
                    stats.no_room.get_or_insert(skip);
                    stats.complete = false;
                }
                Ok(Outcome::Unmeasured) => {
                    stats.volumes_deferred_unmeasured += 1;
                    stats.complete = false;
                }
                Ok(Outcome::Readers) => {
                    stats.volumes_skipped += 1;
                    stats.complete = false;
                }
                Ok(Outcome::Kept(reason)) => {
                    warn!("Compactor: volume {} kept: {}", vol_id, reason);
                    stats.errors += 1;
                    stats.complete = false;
                }
                Err(StorageError::InsufficientSpace {
                    requested,
                    available,
                    reserve,
                }) => {
                    stats.volumes_skipped_no_room += 1;
                    stats.no_room.get_or_insert(NoRoomSkip {
                        volume_id: vol_id,
                        required: requested,
                        available,
                        kept: reserve,
                    });
                    stats.complete = false;
                }
                Err(e) if e.is_index_poisoned() => return Err(e),
                Err(e) => {
                    warn!("Compactor: failed to compact volume {}: {}", vol_id, e);
                    stats.errors += 1;
                    stats.complete = false;
                }
            }

            if max_per_run > 0 && compacted >= max_per_run {
                info!("Compactor: reached max volumes per run ({})", max_per_run);
                stats.complete = false;
                break;
            }
        }

        self.finish(stats).await
    }

    /// Clear the journal after a complete run and flush the index.
    ///
    /// SAFETY: only clear the journal when every candidate volume was
    /// reclaimed in this run. A volume skipped — for room, an unreadable
    /// tail, the run limit — still holds dead data on disk; clearing the
    /// journal then means a restart could trigger volume-only recovery (if
    /// fjall internally compacts away object tombstones, making the objects
    /// keyspace appear empty), resurrecting objects that were already deleted.
    async fn finish(&self, mut stats: CompactionStats) -> Result<CompactionStats, StorageError> {
        if self.config.dry_run {
            stats.complete = false;
            return Ok(stats);
        }
        if self.config.compact_journal && stats.complete {
            match self.index_db.compact_journal_all() {
                Ok(removed) => {
                    if removed > 0 {
                        info!(
                            "Compactor: compacted metadata journal — {} entries removed",
                            removed
                        );
                    }
                }
                Err(e) if e.is_index_poisoned() => return Err(e),
                Err(e) => {
                    warn!("Compactor: journal compaction failed (non-fatal): {}", e);
                }
            }
        }

        // Flush fjall WAL to disk after all bulk deletes: deleted entries
        // (sessions, parts, blob_refs, journal) are persisted and the WAL
        // does not grow unbounded.
        match self.index_db.persist() {
            Ok(()) => {}
            Err(e) if e.is_index_poisoned() => return Err(e),
            Err(e) => warn!("Compactor: WAL flush failed (non-fatal): {}", e),
        }
        Ok(stats)
    }

    fn worth_compacting(&self, analysis: &VolumeAnalysis) -> bool {
        analysis.read_to_end
            && analysis.dead_count > 0
            && analysis.fragmentation >= self.config.fragmentation_threshold
            && analysis.dead_bytes >= self.config.min_dead_bytes
    }

    /// The liveness indices: every location a dedup entry or live blob ref
    /// names, and every blob a live record reaches.
    async fn liveness(
        &self,
    ) -> Result<
        (
            HashMap<(u32, u64), [u8; 32]>,
            HashMap<(u32, u64), Vec<BlobId>>,
        ),
        StorageError,
    > {
        // Step 2: Build dedup location index (volume_id, offset) -> content_hash
        let mut dedup_index = self.build_dedup_index()?;
        info!(
            "Compactor: built dedup index with {} entries",
            dedup_index.len()
        );
        // Step 2b: Build blob_ref location index (volume_id, offset) -> Vec<BlobId>
        let mut blob_ref_index = self.build_blob_ref_index()?;
        info!(
            "Compactor: built blob_ref index with {} entries",
            blob_ref_index.len()
        );
        // Step 2c: Keep every blob a live record reaches, whatever the counts
        // say. Without it the run stops: deciding liveness by counts alone is
        // how a count that drifted low would cost a live object its bytes.
        self.keep_reachable_blobs(&mut dedup_index, &mut blob_ref_index).await?;
        Ok((dedup_index, blob_ref_index))
    }

    /// Remove `*.dat.compacted` files a crash left between the rename and the
    /// removal of a reclaimed volume: they were renamed only after every
    /// reference to them had moved, durably.
    async fn remove_leftovers(&self) {
        let Ok(mut entries) = tokio::fs::read_dir(&self.volumes_dir).await else {
            return;
        };
        let mut removed = false;
        while let Ok(Some(entry)) = entries.next_entry().await {
            let name = entry.file_name();
            if name.to_string_lossy().ends_with(".dat.compacted")
                && tokio::fs::remove_file(entry.path()).await.is_ok()
            {
                info!("Compactor: removed leftover {}", name.to_string_lossy());
                removed = true;
            }
        }
        if removed {
            let _ = sync_directory(&self.volumes_dir).await;
        }
    }

    /// Fast-path: remove every sealed volume when both dedup and blob_ref
    /// indices are empty (no live data exists anywhere in the system).
    async fn purge_all_dead_volumes(
        &self,
        sealed: &[u32],
        mut stats: CompactionStats,
    ) -> Result<CompactionStats, StorageError> {
        info!(
            "Compactor: dedup and blob_ref indices are both empty — \
             purging all sealed volumes"
        );

        for &vol_id in sealed {
            self.index_db.write_state().check()?;
            stats.volumes_scanned += 1;

            let file_size = tokio::fs::metadata(self.volume_path(vol_id))
                .await
                .map(|m| m.len())
                .unwrap_or(0);
            if file_size == 0 {
                stats.volumes_skipped += 1;
                continue;
            }

            if self.config.dry_run {
                info!(
                    "Compactor [DRY-RUN]: would purge dead volume {} ({} bytes)",
                    vol_id, file_size
                );
                stats.volumes_skipped += 1;
                continue;
            }

            match self.retire_dead_volume(vol_id).await {
                Ok(Outcome::Reclaimed(result)) => {
                    info!(
                        "Compactor: purged dead volume {} ({} bytes)",
                        vol_id, result.bytes_reclaimed
                    );
                    stats.total_bytes_reclaimed += result.bytes_reclaimed;
                    stats.volumes_compacted += 1;
                }
                Ok(Outcome::Kept(reason)) => {
                    warn!("Compactor: volume {} kept: {}", vol_id, reason);
                    stats.errors += 1;
                    stats.complete = false;
                }
                Ok(Outcome::Readers) => {
                    stats.volumes_skipped += 1;
                    stats.complete = false;
                }
                Ok(_) => stats.complete = false,
                Err(e) if e.is_index_poisoned() => return Err(e),
                Err(e) => {
                    warn!("Compactor: failed to purge volume {}: {}", vol_id, e);
                    stats.errors += 1;
                    stats.complete = false;
                }
            }
        }
        self.finish(stats).await
    }

    /// Reclaim a volume with no live blob: nothing is copied, and the
    /// volume is removed once it is retired and no reference to it is left.
    async fn retire_dead_volume(&self, volume_id: u32) -> Result<Outcome, StorageError> {
        let file_size = tokio::fs::metadata(self.volume_path(volume_id))
            .await
            .map_err(StorageError::Io)?
            .len();
        {
            let barrier = self.index_db.relocation_barrier().await;
            barrier.retire(volume_id, HashMap::new());
        }
        let none = HashMap::new();
        let references = self.references_to(volume_id, &none).await?;
        if let Some(reason) = references.unmoved {
            self.index_db.relocation_barrier().await.restore(volume_id);
            return Ok(Outcome::Kept(reason));
        }
        if !references.dedup.is_empty() || !references.blob_refs.is_empty() {
            // Entries with no count left, pointing at bytes about to go.
            let barrier = self.index_db.relocation_barrier().await;
            let ops = self.relocation_ops(volume_id, &none, &references).await?;
            let mut budget = match self.admit(volume_id, 0, &ops).await? {
                Ok(budget) => budget,
                Err(outcome) => {
                    barrier.restore(volume_id);
                    return Ok(outcome);
                }
            };
            if let Err(e) = barrier.commit(ops, &mut budget).await {
                barrier.restore(volume_id);
                return Err(e);
            }
        }
        if !self.remove_volume(volume_id).await? {
            return Ok(Outcome::Readers);
        }
        Ok(Outcome::Reclaimed(CompactionResult {
            source_volume_id: volume_id,
            live_blobs_copied: 0,
            dead_blobs_skipped: 0,
            bytes_reclaimed: file_size,
            target_volume_id: None,
        }))
    }

    /// Admit a volume's compaction: its copies (`copied` physical bytes) and
    /// the journal growth of `ops`, after a fresh measurement. The inner
    /// `Err` says why the volume waits: no room, or no measurement.
    async fn admit(
        &self,
        volume_id: u32,
        copied: u64,
        ops: &[BatchOp],
    ) -> Result<Result<CompactionBudget, Outcome>, StorageError> {
        let state = self.index_db.write_state().clone();
        let metadata = self.index_db.wal_upper_bound(ops)?;
        let files = if copied == 0 {
            0
        } else {
            copied / self.volume_writer.read().await.max_volume_size().max(1) + 2
        };
        let volume = copied
            .checked_add(copied.div_ceil(10))
            .and_then(|bytes| bytes.checked_add(FILE_ALLOWANCE.checked_mul(files)?))
            .ok_or_else(|| StorageError::InvalidData("compaction budget overflows u64".into()))?;
        if let Some(guard) = &self.disk_guard {
            let measured = guard.refresh().await;
            if measured.is_err() || guard.snapshot().capacity.is_none() {
                warn!(
                    volume_id,
                    "Compactor: disk could not be measured; the volume waits for the next run"
                );
                return Ok(Err(Outcome::Unmeasured));
            }
        }
        match CompactionBudget::admit(self.disk_guard.as_ref(), state, volume, metadata) {
            Ok(budget) => Ok(Ok(budget)),
            Err(StorageError::InsufficientSpace {
                requested,
                available,
                reserve,
            }) => Ok(Err(Outcome::NoRoom(NoRoomSkip {
                volume_id,
                required: requested,
                available,
                kept: reserve,
            }))),
            Err(e) => Err(e),
        }
    }

    /// Every reference to `volume_id` the index holds now: records, dedup
    /// entries and blob refs. A record or live entry at an offset `moved`
    /// does not cover is reported in `unmoved`.
    async fn references_to(
        &self,
        volume_id: u32,
        moved: &HashMap<u64, (u32, u64)>,
    ) -> Result<References, StorageError> {
        let mut references = References::default();
        for (ks_id, key, record) in self.index_db.scan_objects_by_volume(volume_id).await? {
            if record.is_delete_marker || record.is_erasure_coded() {
                continue;
            }
            if !moved.contains_key(&record.offset) {
                references.unmoved.get_or_insert(format!(
                    "record {key} names offset {} which was not copied",
                    record.offset
                ));
            }
            references.records.push((ks_id, key, record));
        }
        for (hash, entry) in self.deduplicator.iter_entries()? {
            if entry.volume_id != volume_id {
                continue;
            }
            if !moved.contains_key(&entry.offset) && entry.ref_count > 0 {
                references.unmoved.get_or_insert(format!(
                    "a dedup entry with {} references names offset {} which was not copied",
                    entry.ref_count, entry.offset
                ));
            }
            references.dedup.push(hash);
        }
        for guard in self.index_db.blob_refs_keyspace().iter() {
            let (key, value) = guard.into_inner().map_err(StorageError::from)?;
            if key.len() != 32 {
                continue;
            }
            let entry: BlobRefEntry = bincode::deserialize(&value)
                .map_err(|e| StorageError::Serialization(e.to_string()))?;
            if entry.location.volume_id != volume_id {
                continue;
            }
            if !moved.contains_key(&entry.location.offset) && entry.is_live() {
                references.unmoved.get_or_insert(format!(
                    "a live blob ref names offset {} which was not copied",
                    entry.location.offset
                ));
            }
            let mut id = [0u8; 32];
            id.copy_from_slice(&key);
            references.blob_refs.push(BlobId::from_content_hash(id));
        }
        Ok(references)
    }

    /// Remove a volume no reference names any more: renamed first (a crash
    /// between leaves a `.compacted` file the next run removes), the
    /// directory synced after the rename and after the removal.
    async fn remove_volume(&self, volume_id: u32) -> Result<bool, StorageError> {
        self.index_db.write_state().check()?;
        if self.index_db.relocations().has_readers_for(volume_id) {
            return Ok(false);
        }
        let volume_path = self.volume_path(volume_id);
        let compacted_path = volume_path.with_extension("dat.compacted");
        tokio::fs::rename(&volume_path, &compacted_path)
            .await
            .map_err(StorageError::Io)?;
        sync_directory(&self.volumes_dir).await?;
        self.stop_at(CrashPoint::Renamed)?;
        tokio::fs::remove_file(&compacted_path).await.map_err(StorageError::Io)?;
        sync_directory(&self.volumes_dir).await?;
        info!("Compactor: deleted old volume {}", volume_id);
        if let Some(guard) = &self.disk_guard {
            // The room comes back by measurement, not by arithmetic.
            let _ = guard.refresh().await;
        }
        Ok(true)
    }

    /// The live blobs of a sealed volume, in file order, and its dead bytes.
    async fn live_blobs(
        &self,
        volume_id: u32,
        dedup_index: &HashMap<(u32, u64), [u8; 32]>,
        blob_ref_index: &HashMap<(u32, u64), Vec<BlobId>>,
    ) -> Result<(Vec<LiveBlob>, u64, u64), StorageError> {
        let reader = VolumeReader::new(&self.volumes_dir);
        let file_size = tokio::fs::metadata(self.volume_path(volume_id))
            .await
            .map_err(StorageError::Io)?
            .len();
        let (mut live, mut dead_count, mut dead_bytes) = (Vec::new(), 0u64, 0u64);
        let mut offset = 0u64;
        while offset < file_size {
            let (header, _key, _data) = reader.read_blob(volume_id, offset).await?;
            let blob_total = blob_total(&header)?;
            let loc = (volume_id, offset);
            if dedup_index.contains_key(&loc) || blob_ref_index.contains_key(&loc) {
                live.push(LiveBlob {
                    offset,
                    bytes: blob_total,
                });
            } else {
                dead_count += 1;
                dead_bytes += blob_total;
            }
            offset += blob_total;
        }
        Ok((live, dead_count, dead_bytes))
    }

    /// Placeholder relocation ops of the size the real ones will have: the
    /// journal growth of the publication is admitted before the first copy.
    fn planned_ops(
        &self,
        records: &[(KeyspaceId, String, IndexRecord)],
        dedup: usize,
        blob_refs: usize,
    ) -> Result<Vec<BatchOp>, StorageError> {
        let mut ops = Vec::new();
        for (ks_id, rec_key, record) in records {
            let mut moved = record.clone();
            moved.file_id = u32::MAX - 2;
            moved.offset = u64::MAX;
            let value = bincode::serialize(&moved)
                .map_err(|e| StorageError::Serialization(e.to_string()))?;
            ops.push(BatchOp {
                keyspace: *ks_id,
                action: BatchAction::Put(rec_key.clone().into_bytes(), value),
            });
            if let Some(journal) = &self.journal {
                // Sized like the entry publication journals, without taking
                // a sequence number from the journal.
                let (bucket, key, version_id) = journal_key_of(*ks_id, rec_key, &moved);
                let entry = JournalEntry {
                    sequence: u64::MAX,
                    timestamp: u64::MAX,
                    placement_group: journal.placement_group(),
                    event: JournalEventType::ObjectPut {
                        bucket,
                        key,
                        version_id,
                        record: moved,
                    },
                };
                ops.push(BatchOp {
                    keyspace: KeyspaceId::Journal,
                    action: BatchAction::Put(
                        u64::MAX.to_be_bytes().to_vec(),
                        bincode::serialize(&entry)
                            .map_err(|e| StorageError::Serialization(e.to_string()))?,
                    ),
                });
            }
        }
        for _ in 0..dedup {
            ops.push(self.deduplicator.make_update_location_op(&[0; 32], u32::MAX, u64::MAX));
        }
        for _ in 0..blob_refs {
            ops.push(BatchOp {
                keyspace: KeyspaceId::BlobRefs,
                action: BatchAction::RelocateBlobRef {
                    blob_id: vec![0; 32],
                    volume_id: u32::MAX,
                    offset: u64::MAX,
                },
            });
        }
        Ok(ops)
    }

    /// Compacts a single sealed volume: copies its live blobs within an
    /// admitted budget, syncs them, retires the volume, moves its references
    /// in one batch under the relocation barrier, then removes it.
    async fn compact_volume(
        &self,
        volume_id: u32,
        dedup_index: &HashMap<(u32, u64), [u8; 32]>,
        blob_ref_index: &HashMap<(u32, u64), Vec<BlobId>>,
    ) -> Result<Outcome, StorageError> {
        let (live, dead_blobs_skipped, bytes_reclaimed) =
            self.live_blobs(volume_id, dedup_index, blob_ref_index).await?;
        let copied =
            live.iter().try_fold(0u64, |sum, blob| sum.checked_add(blob.bytes)).ok_or_else(
                || StorageError::InvalidData("compaction live size overflows u64".into()),
            )?;
        let before = self.references_to(volume_id, &HashMap::new()).await?;
        let planned =
            self.planned_ops(&before.records, before.dedup.len(), before.blob_refs.len())?;
        // Room for the references a concurrent write adds before publication.
        let mut budget = match self.admit(volume_id, copied, &planned).await? {
            Ok(budget) => budget,
            Err(outcome) => return Ok(outcome),
        };

        // Copy every live blob, then sync: nothing names a copy before it is
        // on disk.
        let reader = VolumeReader::new(&self.volumes_dir);
        let mut moved: HashMap<u64, (u32, u64)> = HashMap::with_capacity(live.len());
        let mut target_volume_id = None;
        for blob in &live {
            self.index_db.write_state().check()?;
            let (header, key, data) = reader.read_blob(volume_id, blob.offset).await?;
            let (new_volume, new_offset) = {
                let mut writer = self.volume_writer.write().await;
                writer.write_blob_budgeted(&header, &key, &data, &mut budget).await?
            };
            target_volume_id = Some(new_volume);
            moved.insert(blob.offset, (new_volume, new_offset));
        }
        self.stop_at(CrashPoint::Copied)?;
        self.volume_writer.write().await.sync().await?;
        sync_directory(&self.volumes_dir).await?;
        self.stop_at(CrashPoint::Synced)?;

        // Retire: from now on a commit that names the volume names the copy,
        // and a read opens the copy.
        self.index_db.relocation_barrier().await.retire(volume_id, moved.clone());
        let references = self.references_to(volume_id, &moved).await?;
        if let Some(reason) = references.unmoved {
            self.index_db.relocation_barrier().await.restore(volume_id);
            return Ok(Outcome::Kept(reason));
        }

        // Publish: under the barrier no other commit runs, so each reference
        // is moved only if it still names the old place.
        {
            let barrier = self.index_db.relocation_barrier().await;
            let published = match self.relocation_ops(volume_id, &moved, &references).await {
                Ok(ops) if ops.is_empty() => Ok(()),
                Ok(ops) => barrier.commit(ops, &mut budget).await,
                Err(e) => Err(e),
            };
            if let Err(e) = published {
                // The references still name the source, which stays.
                barrier.restore(volume_id);
                return Err(e);
            }
        }

        self.stop_at(CrashPoint::Published)?;
        // No reference can name the volume any more: a later one is
        // translated. One that remains means a bug; the source is kept.
        let left = self.references_to(volume_id, &moved).await?;
        if !left.records.is_empty() || !left.dedup.is_empty() || !left.blob_refs.is_empty() {
            return Ok(Outcome::Kept(format!(
                "{} records, {} dedup entries and {} blob refs still name it after publication",
                left.records.len(),
                left.dedup.len(),
                left.blob_refs.len()
            )));
        }
        if !self.remove_volume(volume_id).await? {
            return Ok(Outcome::Readers);
        }

        Ok(Outcome::Reclaimed(CompactionResult {
            source_volume_id: volume_id,
            live_blobs_copied: live.len() as u64,
            dead_blobs_skipped,
            bytes_reclaimed,
            target_volume_id,
        }))
    }

    /// The batch moving each reference found to the copy of its blob, read
    /// again here — under the barrier — so that only references still naming
    /// the old place move: an overwrite or delete since is kept.
    async fn relocation_ops(
        &self,
        volume_id: u32,
        moved: &HashMap<u64, (u32, u64)>,
        references: &References,
    ) -> Result<Vec<BatchOp>, StorageError> {
        let mut ops = Vec::new();
        for (ks_id, rec_key, _) in &references.records {
            let Some(mut record) = self.index_db.get_in(*ks_id, rec_key).await? else {
                continue;
            };
            if record.file_id != volume_id || record.is_delete_marker {
                continue;
            }
            let Some(&(new_volume, new_offset)) = moved.get(&record.offset) else {
                continue;
            };
            record.file_id = new_volume;
            record.offset = new_offset;
            let value = bincode::serialize(&record)
                .map_err(|e| StorageError::Serialization(e.to_string()))?;
            ops.push(BatchOp {
                keyspace: *ks_id,
                action: BatchAction::Put(rec_key.clone().into_bytes(), value),
            });
            if let Some(journal) = &self.journal {
                let (bucket, key, version_id) = journal_key_of(*ks_id, rec_key, &record);
                ops.push(journal.make_journal_entry_op(JournalEventType::ObjectPut {
                    bucket,
                    key,
                    version_id,
                    record,
                })?);
            }
        }
        for hash in &references.dedup {
            let Some(entry) = self.deduplicator.get_entry(hash)? else {
                continue;
            };
            if entry.volume_id != volume_id {
                continue;
            }
            match moved.get(&entry.offset) {
                Some(&(new_volume, new_offset)) => ops
                    .push(self.deduplicator.make_update_location_op(hash, new_volume, new_offset)),
                None => ops.push(self.deduplicator.make_remove_op(hash)),
            }
        }
        let blob_refs = self.index_db.blob_refs_keyspace();
        for blob_id in &references.blob_refs {
            let Some(value) = blob_refs.get(blob_id.as_bytes()).map_err(StorageError::from)? else {
                continue;
            };
            let entry: BlobRefEntry = bincode::deserialize(&value)
                .map_err(|e| StorageError::Serialization(e.to_string()))?;
            if entry.location.volume_id != volume_id {
                continue;
            }
            // Moved inside the batch, so a count a concurrent batch changes
            // meanwhile is kept; an entry with no count left goes with the volume.
            ops.push(BatchOp {
                keyspace: KeyspaceId::BlobRefs,
                action: match moved.get(&entry.location.offset) {
                    Some(&(new_volume, new_offset)) => BatchAction::RelocateBlobRef {
                        blob_id: blob_id.as_bytes().to_vec(),
                        volume_id: new_volume,
                        offset: new_offset,
                    },
                    None => BatchAction::Delete(blob_id.as_bytes().to_vec()),
                },
            });
        }
        Ok(ops)
    }

    /// Adds to the liveness indices every blob a live record of the index
    /// reaches and they lack: a plain object's blob, a composite object's
    /// manifest and segments, an open upload's parts.
    ///
    /// The counts (dedup entries, blob refs) say which blobs are live, and a
    /// write keeps them in step with the records. This is the check against
    /// the records themselves, so that a count that drifted low — a release
    /// done twice, an update lost — costs space at worst, never data. Each
    /// blob kept this way is counted, and the drift is logged.
    ///
    /// # Errors
    ///
    /// A live segment or part whose blob has no reference entry cannot be
    /// located, so nothing can tell which volume holds it: the run stops
    /// rather than risk deleting it.
    async fn keep_reachable_blobs(
        &self,
        dedup_index: &mut HashMap<(u32, u64), [u8; 32]>,
        blob_ref_index: &mut HashMap<(u32, u64), Vec<BlobId>>,
    ) -> Result<usize, StorageError> {
        let refs = self.index_db.scan_live_data_refs().await?;
        let mut kept = 0usize;
        let mut keep_blob = |location: (u32, u64),
                             dedup_index: &mut HashMap<(u32, u64), [u8; 32]>,
                             blob_ref_index: &HashMap<(u32, u64), Vec<BlobId>>,
                             hash: [u8; 32]| {
            if !dedup_index.contains_key(&location) && !blob_ref_index.contains_key(&location) {
                dedup_index.insert(location, hash);
                kept += 1;
            }
        };
        for (&location, &hash) in &refs.blobs {
            keep_blob(location, dedup_index, blob_ref_index, hash);
        }

        let ks = self.index_db.blob_refs_keyspace();
        let located = |blob_id: &BlobId| -> Result<(u32, u64), StorageError> {
            let bytes = ks
                .get(blob_id.as_bytes())
                .map_err(|e| StorageError::Database(e.to_string()))?
                .ok_or_else(|| StorageError::BlobRefNotFound {
                    blob_id: blob_id.to_string(),
                })?;
            let entry: BlobRefEntry = bincode::deserialize(&bytes)
                .map_err(|e| StorageError::Serialization(e.to_string()))?;
            Ok((entry.location.volume_id, entry.location.offset))
        };
        let mut referenced: Vec<(BlobId, (u32, u64))> = Vec::new();
        let reader = VolumeReader::new(&self.volumes_dir);
        for (&manifest_id, &location) in &refs.manifests {
            referenced.push((manifest_id, location));
            let (_header, _key, data) = reader.read_blob(location.0, location.1).await?;
            let manifest: CompositeManifest = bincode::deserialize(&data)
                .map_err(|e| StorageError::Serialization(e.to_string()))?;
            for segment in &manifest.segments {
                referenced.push((segment.blob_id, located(&segment.blob_id)?));
            }
        }
        let sessions = self.index_db.multipart_sessions_keyspace();
        for guard in self.index_db.multipart_parts_keyspace().iter() {
            let (_, value) =
                guard.into_inner().map_err(|e| StorageError::Database(e.to_string()))?;
            let Ok(part) = bincode::deserialize::<s4_core::types::MultipartPartRecord>(&value)
            else {
                continue;
            };
            if sessions
                .contains_key(part.upload_id.as_bytes())
                .map_err(|e| StorageError::Database(e.to_string()))?
            {
                referenced.push((part.blob_id, located(&part.blob_id)?));
            }
        }
        for (blob_id, location) in referenced {
            if !dedup_index.contains_key(&location) {
                let ids = blob_ref_index.entry(location).or_default();
                if ids.is_empty() {
                    kept += 1;
                }
                if !ids.contains(&blob_id) {
                    ids.push(blob_id);
                }
            }
        }

        if kept > 0 {
            warn!(
                "Compactor: {} live blob(s) had no live reference count; kept because a live \
                 record reaches them (reference count drift)",
                kept
            );
        }
        Ok(kept)
    }

    /// Purges orphaned dedup and blob_ref entries that are not referenced
    /// by any live object in the index.
    ///
    /// This handles the case where objects were deleted but their dedup/blob_ref
    /// entries survived (e.g., due to ref_count bugs or incomplete deletes).
    /// Without this cleanup, orphaned entries make the compactor treat dead
    /// blobs as live, preventing volume reclamation.
    ///
    /// # Algorithm
    ///
    /// 1. Scan all objects + IAM records to collect live content hashes and
    ///    manifest blob IDs.
    /// 2. For each live composite manifest, read its segment blob IDs from
    ///    the volume to build the complete set of live blob IDs.
    /// 3. Delete dedup entries whose content hash is not in the live set.
    /// 4. Scan multipart parts to find blob IDs of active in-progress uploads.
    /// 5. Delete blob_ref entries whose blob ID is not referenced by any
    ///    committed object or active multipart part.
    async fn purge_orphaned_refs(&self) -> Result<(usize, usize), StorageError> {
        // Establish a scan generation after all previous commits finish. Copy
        // and metadata scans remain outside the barrier. If any commit starts
        // meanwhile, defer this purge rather than delete a newly live reference.
        let generation = {
            let _barrier = self.index_db.relocation_barrier().await;
            self.index_db.write_state().mutation_generation()
        };
        let mut all_ops = Vec::new();
        // Step 1: Collect all live content hashes and manifest blob IDs
        // from the objects + IAM keyspaces.
        let (live_content_hashes, live_manifest_ids) =
            self.index_db.scan_all_content_refs().await?;

        info!(
            "Compactor: live refs scan: {} content hashes, {} composite manifests",
            live_content_hashes.len(),
            live_manifest_ids.len()
        );

        // Step 2: Resolve composite manifests to find all live blob IDs
        // (manifest blob itself + each segment blob).
        let mut live_blob_ids: HashSet<BlobId> = live_manifest_ids.clone();

        let reader = VolumeReader::new(&self.volumes_dir);
        let blob_refs_ks = self.index_db.blob_refs_keyspace();

        // A live manifest whose segments cannot be read leaves them unknown:
        // purging blob refs then could take a live segment's.
        let mut segments_unknown = false;
        for manifest_id in &live_manifest_ids {
            // Look up the manifest's physical location from blob_refs
            match blob_refs_ks.get(manifest_id.as_bytes()) {
                Ok(Some(value)) => {
                    let entry: BlobRefEntry = bincode::deserialize(&value)
                        .map_err(|e| StorageError::Serialization(e.to_string()))?;

                    // Read the manifest blob from the volume
                    match reader.read_blob(entry.location.volume_id, entry.location.offset).await {
                        Ok((_header, _key, data)) => {
                            match bincode::deserialize::<CompositeManifest>(&data) {
                                Ok(manifest) => {
                                    for seg in &manifest.segments {
                                        live_blob_ids.insert(seg.blob_id);
                                    }
                                }
                                Err(e) => {
                                    warn!(
                                        "Compactor: failed to deserialize manifest {}: {}",
                                        manifest_id, e
                                    );
                                    segments_unknown = true;
                                }
                            }
                        }
                        Err(e) => {
                            warn!(
                                "Compactor: failed to read manifest blob {}: {}",
                                manifest_id, e
                            );
                            segments_unknown = true;
                        }
                    }
                }
                Ok(None) => {
                    warn!(
                        "Compactor: manifest blob {} not found in blob_refs",
                        manifest_id
                    );
                    segments_unknown = true;
                }
                Err(e) => {
                    warn!(
                        "Compactor: failed to look up manifest blob {}: {}",
                        manifest_id, e
                    );
                    segments_unknown = true;
                }
            }
        }

        // Step 3: Purge orphaned dedup entries
        let dedup_entries = self.deduplicator.iter_entries()?;
        let mut dedup_purged = 0usize;

        let mut purge = Vec::new();
        for (content_hash, _entry) in &dedup_entries {
            if !live_content_hashes.contains(content_hash) {
                purge.push(self.deduplicator.make_remove_op(content_hash));
                dedup_purged += 1;
            }
        }
        all_ops.extend(purge);

        if dedup_purged > 0 {
            info!(
                "Compactor: purged {} orphaned dedup entries (of {} total)",
                dedup_purged,
                dedup_entries.len()
            );
        }

        // Step 4: Collect blob IDs referenced by active multipart parts
        // that have a corresponding live session.  Parts whose session has
        // been cleaned up (or never existed) are themselves orphans.
        let multipart_sessions_ks = self.index_db.multipart_sessions_keyspace();
        let multipart_parts_ks = self.index_db.multipart_parts_keyspace();

        // 4a. Collect live session IDs, expiring sessions older than TTL.
        let now_nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let ttl_nanos = self.config.multipart_session_ttl_secs * 1_000_000_000;

        let mut live_session_ids: HashSet<String> = HashSet::new();
        let mut expired_session_keys: Vec<Vec<u8>> = Vec::new();

        for guard in multipart_sessions_ks.iter() {
            let (key_bytes, value_bytes) =
                guard.into_inner().map_err(|e| StorageError::Database(e.to_string()))?;

            if let Ok(session) =
                bincode::deserialize::<s4_core::types::MultipartUploadSession>(&value_bytes)
            {
                // Use the most recent timestamp: a session in `Completing`
                // state has `updated_at` refreshed by mark_session_completing,
                // so we won't expire a session that is actively being completed.
                let last_activity = session.updated_at.max(session.created_at);
                let age_nanos = now_nanos.saturating_sub(last_activity);
                if age_nanos > ttl_nanos {
                    // Session expired — no activity for longer than TTL.
                    expired_session_keys.push(key_bytes.to_vec());
                } else if let Ok(session_id) = std::str::from_utf8(&key_bytes) {
                    live_session_ids.insert(session_id.to_string());
                }
            } else if let Ok(session_id) = std::str::from_utf8(&key_bytes) {
                // Can't deserialize — treat as live to be safe.
                live_session_ids.insert(session_id.to_string());
            }
        }

        // Delete expired session records from fjall.
        if !expired_session_keys.is_empty() {
            let count = expired_session_keys.len();
            all_ops.extend(expired_session_keys.iter().map(|key| BatchOp {
                keyspace: KeyspaceId::MultipartSessions,
                action: BatchAction::Delete(key.clone()),
            }));
            info!(
                "Compactor: purged {} expired multipart sessions (TTL: {}s)",
                count, self.config.multipart_session_ttl_secs
            );
        }

        // 4b. Collect blob IDs from parts that belong to a live session.
        let mut active_staged_blob_ids: HashSet<BlobId> = HashSet::new();
        let mut orphaned_part_keys: Vec<Vec<u8>> = Vec::new();

        for guard in multipart_parts_ks.iter() {
            let (key_bytes, value_bytes) =
                guard.into_inner().map_err(|e| StorageError::Database(e.to_string()))?;

            if let Ok(part) =
                bincode::deserialize::<s4_core::types::MultipartPartRecord>(&value_bytes)
            {
                if live_session_ids.contains(&part.upload_id) {
                    active_staged_blob_ids.insert(part.blob_id);
                } else {
                    // Part's session is gone — this is an orphaned part.
                    orphaned_part_keys.push(key_bytes.to_vec());
                }
            }
        }

        // 4c. Delete orphaned multipart part records.
        if !orphaned_part_keys.is_empty() {
            let count = orphaned_part_keys.len();
            all_ops.extend(orphaned_part_keys.iter().map(|key| BatchOp {
                keyspace: KeyspaceId::MultipartParts,
                action: BatchAction::Delete(key.clone()),
            }));
            info!(
                "Compactor: purged {} orphaned multipart part records (no live session)",
                count
            );
        }

        info!(
            "Compactor: {} live sessions, {} blob IDs in active multipart parts",
            live_session_ids.len(),
            active_staged_blob_ids.len()
        );

        // Step 5: Purge orphaned blob_ref entries.
        // A blob_ref is orphaned if:
        //   - NOT referenced by any committed object (not in live_blob_ids), AND
        //   - NOT referenced by any active multipart part (not in active_staged_blob_ids)
        let mut blob_ref_purged = 0usize;
        let mut blob_ref_keys_to_delete: Vec<Vec<u8>> = Vec::new();

        if segments_unknown {
            warn!(
                "Compactor: some live manifests could not be read; no blob_ref entry is purged \
                 in this run"
            );
            self.commit_purge(all_ops, generation).await?;
            return Ok((dedup_purged, 0));
        }

        for guard in blob_refs_ks.iter() {
            let (key_bytes, _value_bytes) =
                guard.into_inner().map_err(|e| StorageError::Database(e.to_string()))?;

            if key_bytes.len() != 32 {
                continue;
            }
            let mut blob_id_bytes = [0u8; 32];
            blob_id_bytes.copy_from_slice(&key_bytes);
            let blob_id = BlobId::from_content_hash(blob_id_bytes);

            if !live_blob_ids.contains(&blob_id) && !active_staged_blob_ids.contains(&blob_id) {
                blob_ref_keys_to_delete.push(key_bytes.to_vec());
            }
        }

        blob_ref_purged += blob_ref_keys_to_delete.len();
        all_ops.extend(blob_ref_keys_to_delete.into_iter().map(|key| BatchOp {
            keyspace: KeyspaceId::BlobRefs,
            action: BatchAction::Delete(key),
        }));
        self.commit_purge(all_ops, generation).await?;

        if blob_ref_purged > 0 {
            info!(
                "Compactor: purged {} orphaned blob_ref entries",
                blob_ref_purged
            );
        }

        Ok((dedup_purged, blob_ref_purged))
    }

    /// Commit the removal of entries nothing names, a batch at a time, each
    /// batch's journal growth admitted like compaction's own (half the
    /// reserve kept). A refusal stops the purge; the run goes on without it.
    async fn commit_purge(&self, ops: Vec<BatchOp>, generation: u64) -> Result<(), StorageError> {
        if ops.is_empty() {
            return Ok(());
        }
        let barrier = self.index_db.relocation_barrier().await;
        if self.index_db.write_state().mutation_generation() != generation {
            return Err(StorageError::InvalidOperation {
                operation: "orphan purge".into(),
                reason: "concurrent metadata changes; retry on the next cycle".into(),
            });
        }
        let mut ops = ops.into_iter().peekable();
        while ops.peek().is_some() {
            let chunk: Vec<BatchOp> = ops.by_ref().take(PURGE_BATCH).collect();
            let mut budget = CompactionBudget::admit(
                self.disk_guard.as_ref(),
                self.index_db.write_state().clone(),
                0,
                self.index_db.wal_upper_bound(&chunk)?,
            )?;
            barrier.commit(chunk, &mut budget).await?;
        }
        Ok(())
    }

    /// Discovers all volume files in the volumes directory.
    async fn discover_volumes(&self) -> Result<Vec<u32>, StorageError> {
        let mut volume_ids = Vec::new();
        let mut entries = tokio::fs::read_dir(&self.volumes_dir).await.map_err(StorageError::Io)?;

        while let Some(entry) = entries.next_entry().await.map_err(StorageError::Io)? {
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if let Some(id_str) =
                name_str.strip_prefix("volume_").and_then(|s| s.strip_suffix(".dat"))
            {
                if let Ok(id) = id_str.parse::<u32>() {
                    volume_ids.push(id);
                }
            }
        }

        volume_ids.sort();
        Ok(volume_ids)
    }

    /// Builds an in-memory index of (volume_id, offset) -> content_hash
    /// from the dedup keyspace for fast blob liveness checks.
    fn build_dedup_index(&self) -> Result<HashMap<(u32, u64), [u8; 32]>, StorageError> {
        let entries = self.deduplicator.iter_entries()?;
        let mut index = HashMap::with_capacity(entries.len());
        for (hash, entry) in entries {
            index.insert((entry.volume_id, entry.offset), hash);
        }
        Ok(index)
    }

    /// Builds an in-memory index of (volume_id, offset) -> Vec<BlobId>
    /// from the BlobRefs keyspace. This captures blobs that may not have
    /// DedupEntry records (e.g., composite manifest blobs).
    fn build_blob_ref_index(&self) -> Result<HashMap<(u32, u64), Vec<BlobId>>, StorageError> {
        let ks = self.index_db.blob_refs_keyspace();
        let mut index: HashMap<(u32, u64), Vec<BlobId>> = HashMap::new();

        for guard in ks.iter() {
            let (key_bytes, value_bytes) =
                guard.into_inner().map_err(|e| StorageError::Database(e.to_string()))?;

            if key_bytes.len() != 32 {
                continue;
            }
            let mut blob_id_bytes = [0u8; 32];
            blob_id_bytes.copy_from_slice(&key_bytes);
            let blob_id = BlobId::from_content_hash(blob_id_bytes);

            let entry: BlobRefEntry = bincode::deserialize(&value_bytes)
                .map_err(|e| StorageError::Serialization(e.to_string()))?;

            if entry.is_live() {
                let loc = (entry.location.volume_id, entry.location.offset);
                index.entry(loc).or_default().push(blob_id);
            }
        }

        Ok(index)
    }

    /// Analyzes a single volume for fragmentation.
    async fn analyze_volume(
        &self,
        volume_id: u32,
        dedup_index: &HashMap<(u32, u64), [u8; 32]>,
        blob_ref_index: &HashMap<(u32, u64), Vec<BlobId>>,
    ) -> Result<VolumeAnalysis, StorageError> {
        let reader = VolumeReader::new(&self.volumes_dir);
        let file_size = tokio::fs::metadata(self.volume_path(volume_id))
            .await
            .map_err(StorageError::Io)?
            .len();

        let mut offset = 0u64;
        let mut live_bytes = 0u64;
        let mut dead_bytes = 0u64;
        let mut live_count = 0u64;
        let mut dead_count = 0u64;
        let mut read_to_end = true;

        while offset < file_size {
            match reader.read_blob(volume_id, offset).await {
                Ok((header, _key, _data)) => {
                    let blob_total = blob_total(&header)?;
                    let loc = (volume_id, offset);
                    if dedup_index.contains_key(&loc) || blob_ref_index.contains_key(&loc) {
                        live_bytes += blob_total;
                        live_count += 1;
                    } else {
                        dead_bytes += blob_total;
                        dead_count += 1;
                    }

                    offset += blob_total;
                }
                Err(e) => {
                    warn!(
                        volume_id,
                        offset, "Failed to read blob during analysis, stopping scan: {e}"
                    );
                    read_to_end = false;
                    break;
                }
            }
        }

        let total_bytes = live_bytes + dead_bytes;
        let fragmentation = if total_bytes > 0 {
            dead_bytes as f64 / total_bytes as f64
        } else {
            0.0
        };

        Ok(VolumeAnalysis {
            volume_id,
            total_bytes,
            live_bytes,
            dead_bytes,
            live_count,
            dead_count,
            fragmentation,
            read_to_end,
        })
    }
}

/// Header, key and payload of a blob as stored.
fn blob_total(header: &BlobHeader) -> Result<u64, StorageError> {
    let header_size = header
        .serialized_size()
        .map_err(|e| StorageError::Serialization(e.to_string()))? as u64;
    header_size
        .checked_add(u64::from(header.key_len))
        .and_then(|bytes| bytes.checked_add(header.blob_len))
        .ok_or_else(|| StorageError::InvalidData("physical blob size overflows u64".into()))
}

/// The bucket, key and version a record of `keyspace` stored under
/// `stripped_key` is journaled with, as the storage engine journals a write
/// of it: the keyspace's prefix put back, the version split off the key.
fn journal_key_of(
    keyspace: KeyspaceId,
    stripped_key: &str,
    record: &s4_core::types::IndexRecord,
) -> (String, String, Option<String>) {
    let full_key = match keyspace {
        KeyspaceId::Buckets => format!("__system__/__s4_bucket_marker_{stripped_key}"),
        KeyspaceId::Iam => format!("__system__/__s4_iam_{stripped_key}"),
        _ => stripped_key.to_string(),
    };
    let (bucket, key) = full_key.split_once('/').unwrap_or((full_key.as_str(), ""));
    if let Some(version) = &record.version_id {
        if let Some(unversioned) = key.strip_suffix(&format!("#{version}")) {
            return (
                bucket.to_string(),
                unversioned.to_string(),
                Some(version.clone()),
            );
        }
    }
    (bucket.to_string(), key.to_string(), None)
}
