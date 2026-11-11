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

//! Disk monitoring owned by the application; one publisher for single/cluster.

use crate::config::{Config, ServerMode};
use crate::edition::EcPlacementSettings;
use s4_core::storage::capacity::{
    ensure_same_filesystem, CapacitySource, DiskCapacity, FilesystemCapacity,
};
use s4_core::storage::disk_guard::{
    ratio_ceil, ratio_floor, CapacityValidator, DiskConfigError, DiskGuard, DiskGuardConfig,
    DiskGuardError, DiskObserver, DiskSnapshot, DiskSpaceState, DiskTransition,
};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Deployment-specific bounds, checked with every successful capacity sample.
#[derive(Debug, Clone, Copy, Default)]
pub struct DiskLimits {
    /// Required free share for a cluster move; absent on single nodes.
    pub rebalance_min_free_ratio: Option<f64>,
    /// Active EC pool's own parsed full threshold; absent elsewhere.
    pub ec_full_threshold: Option<f64>,
}
impl CapacityValidator for DiskLimits {
    fn validate(
        &self,
        config: &DiskGuardConfig,
        capacity: DiskCapacity,
    ) -> Result<(), DiskConfigError> {
        if !config.reserve_enabled() {
            return Ok(());
        }
        let reserve = config.effective_reserve(capacity.total_bytes);
        let conflict = if self.rebalance_min_free_ratio.is_some_and(|value| {
            !value.is_finite()
                || !(0.0..1.0).contains(&value)
                || ratio_ceil(value, capacity.total_bytes) <= reserve
        }) {
            Some("S4_REBALANCE_MIN_FREE_RATIO")
        } else if self.ec_full_threshold.is_some_and(|value| {
            !value.is_finite()
                || value <= 0.0
                || value > 1.0
                || ratio_floor(value, capacity.total_bytes) >= capacity.total_bytes - reserve
        }) {
            Some("S4_EC_SET_FULL_THRESHOLD")
        } else {
            None
        };
        if let Some(name) = conflict {
            return Err(DiskConfigError { name, reason:format!(
                "conflicts with S4_DISK_RESERVE_RATIO/S4_DISK_RESERVE_BYTES: total={}, effective reserve={reserve}",capacity.total_bytes) });
        }
        Ok(())
    }
}

/// A poisoned index is reported again at most this often.
const POISONED_LOG_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Published {
    revision: u64,
    sample: Option<(Instant, f64)>,
    error_logged_at: Option<Instant>,
    poisoned_logged_at: Option<Instant>,
}

/// Logs under the normal s4_server filter, and records only Node-scoped gauges.
///
/// The disk state it publishes is the effective one: `poisoned` once the
/// index refuses writes, whatever the physical samples say after that. Both
/// publications go through one lock, so a sample published late never
/// overwrites a newer poisoning.
#[derive(Default)]
pub struct DiskReporter {
    published: Mutex<Published>,
    index: std::sync::OnceLock<Arc<s4_core::storage::IndexWriteState>>,
}
impl DiskReporter {
    /// Publish the saved state after recorder installation without replaying a
    /// transition. Every series of the refusal counter exists from then on.
    pub fn publish(&self, snapshot: &DiskSnapshot) {
        for path in ["client", "replica", "hint", "compaction"] {
            metrics::counter!("s4_disk_write_refused_total", "path" => path).increment(0);
        }
        for path in ["read_repair", "anti_entropy", "rebalance", "ec_repair"] {
            metrics::counter!("s4_disk_work_deferred_total", "path" => path).increment(0);
        }
        self.updated(snapshot, None);
    }

    fn poisoned(&self) -> bool {
        self.index.get().is_some_and(|index| index.is_poisoned())
    }

    fn publish_state(&self, physical: DiskSpaceState) {
        let poisoned = self.poisoned();
        for state in ["ok", "warn", "full", "poisoned"] {
            let current = if poisoned {
                state == "poisoned"
            } else {
                state == physical.to_string()
            };
            metrics::gauge!("s4_node_disk_state", "state" => state).set(if current {
                1.0
            } else {
                0.0
            });
        }
        metrics::gauge!("s4_storage_index_poisoned").set(if poisoned { 1.0 } else { 0.0 });
    }

    /// Publish a poisoned index: the first time at once, then at most once a
    /// minute while it lasts. Requests refused meanwhile add no line of their own.
    fn report_poisoned(&self, physical: DiskSpaceState) {
        let mut published = self.published.lock().unwrap_or_else(|e| e.into_inner());
        self.publish_state(physical);
        let now = Instant::now();
        if published
            .poisoned_logged_at
            .is_none_or(|last| now.duration_since(last) >= POISONED_LOG_INTERVAL)
        {
            tracing::error!(
                "StorageError::IndexPoisoned: {}",
                s4_core::StorageError::IndexPoisoned
            );
            published.poisoned_logged_at = Some(now);
        }
    }
}
impl DiskObserver for DiskReporter {
    fn updated(&self, snapshot: &DiskSnapshot, transition: Option<DiskTransition>) {
        let mut published = self.published.lock().unwrap_or_else(|e| e.into_inner());
        if snapshot.revision < published.revision {
            return;
        }
        published.revision = snapshot.revision;
        self.publish_state(snapshot.state);
        metrics::gauge!("s4_node_disk_total_bytes")
            .set(snapshot.capacity.map_or(0, |c| c.total_bytes) as f64);
        metrics::gauge!("s4_node_disk_used_bytes")
            .set(snapshot.capacity.map_or(0, |c| c.total_bytes - c.available_bytes) as f64);
        metrics::gauge!("s4_node_disk_reserve_bytes")
            .set(snapshot.reserve_bytes.unwrap_or(0) as f64);
        metrics::gauge!("s4_node_disk_measurement_success").set(
            if snapshot.last_attempt_succeeded {
                1.0
            } else {
                0.0
            },
        );
        if let Some(time) = snapshot.measured_at {
            if published.sample.is_none_or(|(previous, _)| previous != time) {
                let unix =
                    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64();
                published.sample = Some((
                    time,
                    unix - snapshot.sample_age.unwrap_or_default().as_secs_f64(),
                ));
            }
        }
        metrics::gauge!("s4_node_disk_sample_timestamp_seconds")
            .set(published.sample.map_or(0.0, |(_, unix)| unix));
        if let Some(change) = transition {
            match (change.from, change.to) {
                (_, DiskSpaceState::Full) => {
                    tracing::error!(from=%change.from,to=%change.to,"Disk state changed")
                }
                (DiskSpaceState::Ok, DiskSpaceState::Warn) => {
                    tracing::warn!(from=%change.from,to=%change.to,"Disk state changed")
                }
                _ => tracing::info!(from=%change.from,to=%change.to,"Disk state changed"),
            }
        }
        if let Some(error) = &snapshot.error {
            let now = Instant::now();
            if published
                .error_logged_at
                .is_none_or(|last| now.duration_since(last) >= Duration::from_secs(60))
            {
                tracing::warn!(%error,"Disk capacity measurement failed; retaining the last successful sample");
                published.error_logged_at = Some(now);
            }
        } else {
            published.error_logged_at = None;
        }
    }
}

/// Background monitor with abort-on-drop ownership, including startup errors.
pub struct DiskMonitor {
    guard: Arc<DiskGuard>,
    reporter: Arc<DiskReporter>,
    task: JoinHandle<()>,
    index_task: Mutex<Option<JoinHandle<()>>>,
    // Serializes the blocking probe with destruction. No task captures a
    // strong index reference while idle or while waiting to be polled.
    index_probe_stopped: Arc<Mutex<bool>>,
    failed: watch::Receiver<Option<String>>,
}
impl DiskMonitor {
    /// Initialize storage directories and the shared monitor before opening the
    /// engine. Gateway has no local data admission policy.
    pub async fn for_storage(
        config: &Config,
        ec: &EcPlacementSettings,
    ) -> anyhow::Result<Option<Self>> {
        config.disk.validate()?;
        if config.cluster.mode == ServerMode::Gateway {
            return Ok(None);
        }
        let mut paths = vec![
            config.storage.data_path.clone(),
            config.storage.metadata_path.clone(),
            config.storage.data_path.join("multipart_tmp"),
        ];
        if config.cluster.is_cluster() {
            paths.push(config.storage.data_path.join("hints"));
        }
        if ec.full_threshold().is_some() {
            paths.push(
                config
                    .storage
                    .data_path
                    .parent()
                    .unwrap_or(&config.storage.data_path)
                    .join("ec_metadata_db"),
            );
        }
        for path in &paths {
            tokio::fs::create_dir_all(path).await?;
        }
        tokio::task::spawn_blocking(move || ensure_same_filesystem(&paths)).await??;
        let limits = DiskLimits {
            rebalance_min_free_ratio: config
                .cluster
                .is_cluster()
                .then_some(config.cluster.rebalance_min_free_ratio),
            ec_full_threshold: ec.full_threshold(),
        };
        Self::start(
            config.disk,
            Arc::new(FilesystemCapacity::new(&config.storage.data_path)),
            limits,
        )
        .await
        .map(Some)
    }
    /// Start on an injectable source. Failure to measure is reported as unknown;
    /// invalid effective thresholds refuse startup and later stop the supervisor.
    pub async fn start(
        config: DiskGuardConfig,
        source: Arc<dyn CapacitySource>,
        limits: DiskLimits,
    ) -> anyhow::Result<Self> {
        let reporter = Arc::new(DiskReporter::default());
        let guard = Arc::new(
            DiskGuard::new(config, source)?
                .with_validator(Arc::new(limits))
                .with_observer(reporter.clone()),
        );
        if !config.reserve_enabled() {
            tracing::warn!("Disk reserve is disabled");
        }

        if let Err(DiskGuardError::Configuration(error)) = guard.refresh().await {
            return Err(error.into());
        }
        let (failed_tx, failed) = watch::channel(None);
        let task = tokio::spawn({
            let guard = guard.clone();
            async move {
                let mut interval = tokio::time::interval_at(
                    tokio::time::Instant::now() + config.check_interval(),
                    config.check_interval(),
                );
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! { _=interval.tick()=>{}, _=guard.refresh_requested()=>{} }
                    if let Err(DiskGuardError::Configuration(error)) = guard.refresh().await {
                        let _ = failed_tx.send(Some(error.to_string()));
                        break;
                    }
                }
            }
        });
        Ok(Self {
            guard,
            reporter,
            task,
            index_task: Mutex::new(None),
            index_probe_stopped: Arc::new(Mutex::new(false)),
            failed,
        })
    }

    /// Watch the opened index: report it poisoned as soon as a writer latches
    /// it, and ask fjall every check interval — a failed background flush
    /// or a write outside the index's own methods poisons it without a latch.
    pub fn watch_index(&self, index: Arc<s4_core::storage::IndexDb>) {
        let state = index.write_state().clone();
        let _ = self.reporter.index.set(state.clone());
        self.publish();
        let reporter = self.reporter.clone();
        let guard = self.guard.clone();
        let index = Arc::downgrade(&index);
        let probe_stopped = self.index_probe_stopped.clone();
        let period = guard_interval(&guard).max(Duration::from_secs(1));
        let task = tokio::spawn(async move {
            let mut changes = state.subscribe();
            let mut interval = tokio::time::interval(period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    changed = changes.changed() => {
                        if changed.is_err() {
                            // The index is gone; keep probing nothing.
                            interval.tick().await;
                        }
                    }
                    _ = interval.tick() => {}
                }
                let index = index.clone();
                let probe_stopped = probe_stopped.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    let stopped = probe_stopped.lock().unwrap_or_else(|e| e.into_inner());
                    if !*stopped {
                        if let Some(index) = index.upgrade() {
                            index.probe_write_state_blocking();
                        }
                    }
                })
                .await;
                if state.is_poisoned() {
                    reporter.report_poisoned(guard.snapshot().state);
                }
            }
        });
        if let Some(previous) =
            self.index_task.lock().unwrap_or_else(|e| e.into_inner()).replace(task)
        {
            previous.abort();
        }
    }
    /// The one instance attached to engine, HTTP state and cluster capacity.
    pub fn guard(&self) -> &Arc<DiskGuard> {
        &self.guard
    }
    /// Recorder installation does not repeat the first transition log.
    pub fn publish(&self) {
        self.reporter.publish(&self.guard.snapshot());
    }
    /// Await a fatal configuration error or an unexpected stopped monitor.
    pub async fn failure(&self) -> String {
        let mut failed = self.failed.clone();
        loop {
            if let Some(error) = failed.borrow().clone() {
                return error;
            }
            if failed.changed().await.is_err() {
                return "disk monitor stopped unexpectedly".into();
            }
        }
    }
    /// Stop and join before application shutdown completes.
    pub async fn stop(&mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
        let index_task = self.index_task.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(task) = index_task {
            task.abort();
            let _ = task.await;
        }
        let probe = self.index_probe_stopped.clone();
        let _ = tokio::task::spawn_blocking(move || {
            *probe.lock().unwrap_or_else(|e| e.into_inner()) = true;
        })
        .await;
    }
}
impl Drop for DiskMonitor {
    fn drop(&mut self) {
        self.task.abort();
        if let Some(task) = self.index_task.lock().unwrap_or_else(|e| e.into_inner()).take() {
            task.abort();
        }
        // The worker drops its upgraded index before releasing this mutex.
        // Queued workers see stopped=true and never upgrade it afterwards.
        *self.index_probe_stopped.lock().unwrap_or_else(|e| e.into_inner()) = true;
    }
}

fn guard_interval(guard: &DiskGuard) -> Duration {
    guard.snapshot().config.check_interval()
}

/// Let the application clean up services if a later resize exposes incompatible
/// configuration. The server future is cancelled before cleanup, closing its listener.
pub async fn supervise(
    monitor: Option<&DiskMonitor>,
    server: impl Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let Some(monitor) = monitor else {
        return server.await;
    };
    tokio::select! { result=server=>result, error=monitor.failure()=>Err(anyhow::anyhow!(error)) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use s4_core::storage::capacity::CapacityError;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    struct Source {
        total: AtomicU64,
        free: AtomicU64,
        fail: AtomicBool,
        calls: AtomicUsize,
    }
    impl Source {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                total: AtomicU64::new(1000),
                free: AtomicU64::new(900),
                fail: AtomicBool::new(false),
                calls: AtomicUsize::new(0),
            })
        }
    }
    impl CapacitySource for Source {
        fn measure(&self) -> Result<DiskCapacity, CapacityError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                return Err(CapacityError::Measurement("offline".into()));
            }
            Ok(DiskCapacity {
                total_bytes: self.total.load(Ordering::SeqCst),
                available_bytes: self.free.load(Ordering::SeqCst),
            })
        }
    }
    fn config() -> DiskGuardConfig {
        DiskGuardConfig::new(0.7, 0.0, 100, Duration::from_secs(1)).unwrap()
    }
    #[derive(Clone)]
    struct Capture(Arc<Mutex<Vec<String>>>);
    impl tracing::Subscriber for Capture {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn register_callsite(
            &self,
            _: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            tracing::subscriber::Interest::always()
        }
        fn max_level_hint(&self) -> Option<tracing::metadata::LevelFilter> {
            Some(tracing::metadata::LevelFilter::TRACE)
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(Vec<String>);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push(format!("{field}={value:?}"));
                }
            }
            let mut fields = Fields(Vec::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(format!(
                "{} {}: {}",
                event.metadata().level(),
                event.metadata().target(),
                fields.0.join(" ")
            ));
        }
    }
    #[test]
    fn first_disk_publication_exports_every_node_series_from_the_catalog() {
        use s4_cluster::cluster_metrics::{MetricScope, METRIC_CATALOG};
        let recorder = s4_api::prometheus::builder().unwrap().build_recorder();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        let guard = DiskGuard::new(config(), Source::new()).unwrap();
        DiskReporter::default().publish(&guard.snapshot());
        let text = recorder.handle().render();
        for entry in METRIC_CATALOG.iter().filter(|entry| {
            entry.scope == MetricScope::Node
                && !matches!(entry.name, "s4_build_info" | "s4_iam_records_by_key_id")
        }) {
            let mut series = vec![Vec::<String>::new()];
            for label in entry.labels {
                series = series
                    .into_iter()
                    .flat_map(|labels| {
                        label
                            .values
                            .expect("Node series must declare their startup label values")
                            .iter()
                            .map(move |value| {
                                let mut labels = labels.clone();
                                labels.push(format!("{}=\"{value}\"", label.name));
                                labels
                            })
                    })
                    .collect();
            }
            for labels in series {
                let suffix = if labels.is_empty() {
                    String::new()
                } else {
                    format!("{{{}}}", labels.join(","))
                };
                let prefix = format!("{}{suffix} ", entry.name);
                assert!(
                    text.lines().any(|line| line.starts_with(&prefix)),
                    "missing {prefix}:\n{text}"
                );
            }
        }
    }

    #[tokio::test]
    async fn ordered_transitions_use_the_server_target_and_metrics_survive_cluster_registration() {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let dispatcher = tracing::Dispatch::new(Capture(captured.clone()));
        let recorder = s4_api::prometheus::builder().unwrap().build_recorder();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        let source = Source::new();
        let reporter = Arc::new(DiskReporter::default());
        struct Observed {
            reporter: Arc<DiskReporter>,
            dispatcher: tracing::Dispatch,
        }
        impl DiskObserver for Observed {
            fn updated(&self, snapshot: &DiskSnapshot, transition: Option<DiskTransition>) {
                tracing::dispatcher::with_default(&self.dispatcher, || {
                    // Parallel tests install scoped subscribers too. Re-evaluate
                    // callsites inside this dispatcher before checking its events.
                    tracing::callsite::rebuild_interest_cache();
                    self.reporter.updated(snapshot, transition)
                });
            }
        }
        let guard =
            DiskGuard::new(config(), source.clone())
                .unwrap()
                .with_observer(Arc::new(Observed {
                    reporter: reporter.clone(),
                    dispatcher,
                }));
        for free in [900, 300, 300, 99, 150, 900] {
            source.free.store(free, Ordering::SeqCst);
            guard.refresh().await.unwrap();
        }
        reporter.publish(&guard.snapshot());
        s4_cluster::register_cluster_metrics("pool", &[], 1);
        let text = recorder.handle().render();
        assert!(text.contains("s4_node_disk_total_bytes 1000"), "{text}");
        assert!(
            text.contains("s4_node_disk_state{state=\"ok\"} 1"),
            "{text}"
        );
        for state in ["warn", "full", "poisoned"] {
            assert!(text.contains(&format!("s4_node_disk_state{{state=\"{state}\"}} 0")));
        }
        let before = text
            .lines()
            .find(|line| line.starts_with("s4_node_disk_sample_timestamp_seconds "))
            .unwrap()
            .to_string();
        source.fail.store(true, Ordering::SeqCst);
        assert!(guard.refresh().await.is_err());
        assert!(guard.refresh().await.is_err());
        assert!(reporter.published.lock().unwrap().error_logged_at.is_some());
        let text = recorder.handle().render();
        assert!(text.contains("s4_node_disk_measurement_success 0"));
        assert!(text.lines().any(|line| line == before));
        let logs = captured.lock().unwrap().join("\n");
        let transitions: Vec<_> =
            logs.lines().filter(|line| line.contains("Disk state changed")).collect();
        assert_eq!(transitions.len(), 3, "{logs}");
        for (line, level, to) in [
            (transitions[0], "WARN", "warn"),
            (transitions[1], "ERROR", "full"),
            (transitions[2], "INFO", "ok"),
        ] {
            assert!(
                line.contains(level)
                    && line.contains("s4_server::disk_monitor")
                    && line.contains(&format!("to={to}")),
                "{line}"
            );
        }
        assert_eq!(
            logs.matches("Disk capacity measurement failed").count(),
            1,
            "{logs}"
        );
    }
    /// A poisoned index outranks the measured state in the metrics, is
    /// reported once at ERROR with the error's own text, then at most once a
    /// minute, and a sample published afterwards does not hide it.
    #[tokio::test]
    async fn a_poisoned_index_is_published_once_and_outranks_later_samples() {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let _logs = tracing::subscriber::set_default(Capture(captured.clone()));
        tracing::callsite::rebuild_interest_cache();
        let recorder = s4_api::prometheus::builder().unwrap().build_recorder();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        let source = Source::new();
        let monitor = DiskMonitor::start(
            DiskGuardConfig::new(0.7, 0.0, 100, Duration::from_millis(20)).unwrap(),
            source.clone(),
            DiskLimits::default(),
        )
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(s4_core::storage::IndexDb::new(dir.path()).unwrap());
        monitor.watch_index(index.clone());
        let text = recorder.handle().render();
        assert!(text.contains("s4_storage_index_poisoned 0"), "{text}");
        assert!(
            text.contains("s4_disk_write_refused_total{path=\"compaction\"} 0"),
            "{text}"
        );

        index.write_state().mark_poisoned();
        for _ in 0..50 {
            if recorder.handle().render().contains("s4_storage_index_poisoned 1") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Several probe intervals and fresh samples later:
        tokio::time::sleep(Duration::from_millis(150)).await;
        monitor.guard().refresh().await.unwrap();
        let text = recorder.handle().render();
        assert!(text.contains("s4_storage_index_poisoned 1"), "{text}");
        assert!(
            text.contains("s4_node_disk_state{state=\"poisoned\"} 1"),
            "{text}"
        );
        for state in ["ok", "warn", "full"] {
            assert!(
                text.contains(&format!("s4_node_disk_state{{state=\"{state}\"}} 0")),
                "{text}"
            );
        }
        let logs = captured.lock().unwrap().join("\n");
        let poisoned: Vec<_> = logs
            .lines()
            .filter(|line| line.contains(&s4_core::StorageError::IndexPoisoned.to_string()))
            .collect();
        assert_eq!(poisoned.len(), 1, "{logs}");
        assert!(
            poisoned[0].starts_with("ERROR s4_server::disk_monitor"),
            "{logs}"
        );

        // A minute later it is reported again, once.
        monitor.reporter.published.lock().unwrap().poisoned_logged_at =
            Some(Instant::now() - POISONED_LOG_INTERVAL);
        monitor.reporter.report_poisoned(DiskSpaceState::Ok);
        monitor.reporter.report_poisoned(DiskSpaceState::Ok);
        let logs = captured.lock().unwrap().join("\n");
        assert_eq!(
            logs.matches(&s4_core::StorageError::IndexPoisoned.to_string()).count(),
            2,
            "{logs}"
        );
    }
    async fn revision(guard: &DiskGuard, wanted: u64) {
        for _ in 0..10000 {
            if guard.snapshot().revision >= wanted {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("revision {wanted} not reached");
    }
    #[tokio::test(start_paused = true)]
    async fn periodic_and_forced_refresh_stop_with_the_owner() {
        let source = Source::new();
        let mut monitor = DiskMonitor::start(config(), source.clone(), DiskLimits::default())
            .await
            .unwrap();
        let guard = monitor.guard().clone();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(999)).await;
        tokio::task::yield_now().await;
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        revision(&guard, 2).await;
        guard.record_written(s4_core::storage::disk_guard::REFRESH_WRITE_BYTES);
        revision(&guard, 3).await;
        monitor.stop().await;
        let calls = source.calls.load(Ordering::SeqCst);
        tokio::time::advance(Duration::from_secs(100)).await;
        tokio::task::yield_now().await;
        assert_eq!(source.calls.load(Ordering::SeqCst), calls);
    }
    #[tokio::test(start_paused = true)]
    async fn a_resize_failure_reaches_the_application_supervisor() {
        let source = Source::new();
        let mut monitor = DiskMonitor::start(config(), source.clone(), DiskLimits::default())
            .await
            .unwrap();
        source.total.store(100, Ordering::SeqCst);
        source.free.store(90, Ordering::SeqCst);
        monitor
            .guard()
            .record_written(s4_core::storage::disk_guard::REFRESH_WRITE_BYTES);
        let error = supervise(Some(&monitor), std::future::pending()).await.unwrap_err();
        assert!(error.to_string().contains("S4_DISK_WARN_RATIO"));
        assert_eq!(monitor.guard().snapshot().state, DiskSpaceState::Ok);
        monitor.stop().await;
    }
    #[tokio::test(start_paused = true)]
    async fn dropping_an_owner_on_a_startup_error_does_not_detach_the_task() {
        let source = Source::new();
        let monitor = DiskMonitor::start(config(), source.clone(), DiskLimits::default())
            .await
            .unwrap();
        tokio::task::yield_now().await;
        drop(monitor);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(100)).await;
        tokio::task::yield_now().await;
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn startup_accepts_a_full_disk_but_rejects_incompatible_effective_thresholds() {
        let source = Source::new();
        source.free.store(0, Ordering::SeqCst);
        let mut monitor = DiskMonitor::start(config(), source.clone(), DiskLimits::default())
            .await
            .unwrap();
        assert_eq!(monitor.guard().snapshot().state, DiskSpaceState::Full);
        monitor.stop().await;

        source.total.store(96 * 1024 * 1024, Ordering::SeqCst);
        let error = DiskMonitor::start(DiskGuardConfig::default(), source, DiskLimits::default())
            .await
            .err()
            .expect("default byte reserve conflicts with warning on a tiny disk");
        assert!(error.to_string().contains("S4_DISK_WARN_RATIO"));
        assert!(error.to_string().contains("total=100663296"));
        assert!(error.to_string().contains("effective reserve=50331648"));
    }

    #[tokio::test]
    async fn unknown_measurement_is_not_startup_full_or_incompatible_configuration() {
        let source = Source::new();
        source.fail.store(true, Ordering::SeqCst);
        let mut monitor = DiskMonitor::start(config(), source.clone(), DiskLimits::default())
            .await
            .unwrap();
        assert!(monitor.guard().snapshot().capacity.is_none());
        assert_eq!(monitor.guard().snapshot().state, DiskSpaceState::Ok);
        source.fail.store(false, Ordering::SeqCst);
        source.free.store(99, Ordering::SeqCst);
        monitor.guard().refresh().await.unwrap();
        assert_eq!(monitor.guard().snapshot().state, DiskSpaceState::Full);
        monitor.stop().await;
    }
    #[test]
    fn deployment_bounds_use_effective_bytes_and_do_not_apply_when_reserve_is_off() {
        let capacity = DiskCapacity {
            total_bytes: 96 * 1024 * 1024,
            available_bytes: 0,
        };
        let c = DiskGuardConfig::new(0.7, 0.05, 12 * 1024 * 1024, Duration::from_secs(1)).unwrap();
        let good = DiskLimits {
            rebalance_min_free_ratio: Some(0.2),
            ec_full_threshold: Some(0.8),
        };
        good.validate(&c, capacity).unwrap();
        for limits in [
            DiskLimits {
                rebalance_min_free_ratio: Some(0.125),
                ..good
            },
            DiskLimits {
                ec_full_threshold: Some(0.875),
                ..good
            },
        ] {
            let error = limits.validate(&c, capacity).unwrap_err();
            assert!(error.reason.contains("effective reserve=12582912"));
        }
        let disabled = DiskGuardConfig::new(0.85, 0.0, 0, Duration::from_secs(1)).unwrap();
        DiskLimits {
            rebalance_min_free_ratio: Some(0.0),
            ec_full_threshold: Some(1.0),
        }
        .validate(&disabled, capacity)
        .unwrap();
    }
}
