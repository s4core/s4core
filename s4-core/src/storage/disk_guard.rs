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

//! One measured disk state and a conservative, concurrent physical-byte budget.
//!
//! A completed or dropped permit stays charged until a successful measurement
//! started after completion. A measurement never clears a live permit. This
//! can count already-written bytes twice; it cannot promise space twice.

use super::capacity::{CapacityError, CapacitySource, DiskCapacity};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::{Mutex as AsyncMutex, Notify};

/// Physical bytes written between additional measurement requests.
pub const REFRESH_WRITE_BYTES: u64 = 64 * 1024 * 1024;

/// Configuration errors name the operator's setting, rather than silently
/// substituting a default or presenting a bad configuration as a full disk.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
#[error("{name}: {reason}")]
pub struct DiskConfigError {
    /// Conflicting setting or placement assumption.
    pub name: &'static str,
    /// Bounded diagnostic without credentials.
    pub reason: String,
}

/// Environment-independent disk policy. Validate before opening storage.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct DiskGuardConfig {
    warn_ratio: f64,
    reserve_ratio: f64,
    reserve_bytes: u64,
    check_interval: Duration,
}

impl Default for DiskGuardConfig {
    fn default() -> Self {
        Self {
            warn_ratio: 0.85,
            reserve_ratio: 0.05,
            reserve_bytes: 2 * 1024 * 1024 * 1024,
            check_interval: Duration::from_millis(1000),
        }
    }
}

impl DiskGuardConfig {
    /// Construct a checked policy; `reserve_bytes` is an integer byte count.
    pub fn new(
        warn_ratio: f64,
        reserve_ratio: f64,
        reserve_bytes: u64,
        check_interval: Duration,
    ) -> Result<Self, DiskConfigError> {
        let config = Self {
            warn_ratio,
            reserve_ratio,
            reserve_bytes,
            check_interval,
        };
        config.validate()?;
        Ok(config)
    }
    /// Validate syntax-independent ranges, including deserialized configuration.
    pub fn validate(&self) -> Result<(), DiskConfigError> {
        let bad = |name, reason: &str| DiskConfigError {
            name,
            reason: reason.into(),
        };
        if !self.warn_ratio.is_finite()
            || !(0.02..1.0).contains(&self.warn_ratio)
            || self.warn_ratio == 0.02
        {
            return Err(bad(
                "S4_DISK_WARN_RATIO",
                "must be finite and strictly between 0.02 and 1",
            ));
        }
        if !self.reserve_ratio.is_finite() || !(0.0..1.0).contains(&self.reserve_ratio) {
            return Err(bad("S4_DISK_RESERVE_RATIO", "must be finite and in [0, 1)"));
        }
        if self.check_interval.is_zero()
            || Instant::now().checked_add(self.check_interval).is_none()
        {
            return Err(bad(
                "S4_DISK_CHECK_INTERVAL_MS",
                "must be positive and fit the monotonic timer",
            ));
        }
        if self.reserve_enabled() && self.warn_ratio >= 1.0 - self.reserve_ratio.min(0.5) {
            return Err(bad(
                "S4_DISK_WARN_RATIO",
                "must precede the S4_DISK_RESERVE_RATIO boundary",
            ));
        }
        Ok(())
    }
    /// Warn at this occupied share.
    pub fn warn_ratio(&self) -> f64 {
        self.warn_ratio
    }
    /// Configured free share, before the small-filesystem cap.
    pub fn reserve_ratio(&self) -> f64 {
        self.reserve_ratio
    }
    /// Configured minimum reserve, before the small-filesystem cap.
    pub fn reserve_bytes(&self) -> u64 {
        self.reserve_bytes
    }
    /// Period between physical measurements.
    pub fn check_interval(&self) -> Duration {
        self.check_interval
    }
    /// Both reserve settings must be zero to disable admission by space.
    pub fn reserve_enabled(&self) -> bool {
        self.reserve_ratio != 0.0 || self.reserve_bytes != 0
    }
    /// Effective reserve: ceil of the decimal share, bounded by half the disk.
    pub fn effective_reserve(&self, total: u64) -> u64 {
        ratio_ceil(self.reserve_ratio, total).max(self.reserve_bytes).min(total / 2)
    }
    /// Check the real boundary once a filesystem size is known, and on resize.
    pub fn validate_capacity(&self, capacity: DiskCapacity) -> Result<(), DiskConfigError> {
        if self.reserve_enabled() {
            let reserve = self.effective_reserve(capacity.total_bytes);
            if ratio_floor(self.warn_ratio, capacity.total_bytes) >= capacity.total_bytes - reserve
            {
                return Err(DiskConfigError { name: "S4_DISK_WARN_RATIO", reason: format!(
                    "conflicts with S4_DISK_RESERVE_RATIO/S4_DISK_RESERVE_BYTES: total={}, effective reserve={reserve}", capacity.total_bytes) });
            }
        }
        Ok(())
    }
}

// Ratios have at most 17 significant decimal digits. Multiplying those by a
// u64 fits u128. Computing ceil from the canonical decimal avoids f64 rounding
// a very large byte count down, or turning 0.05 * 1000 into 51 bytes.
/// Ceil of a validated decimal share times a byte count, without f64 byte rounding.
pub fn ratio_ceil(ratio: f64, total: u64) -> u64 {
    let (whole, remainder) = ratio_parts(ratio, total);
    whole.saturating_add(u64::from(remainder))
}

/// Floor of a validated decimal share times a byte count, for exact strict boundaries.
pub fn ratio_floor(ratio: f64, total: u64) -> u64 {
    ratio_parts(ratio, total).0
}

fn ratio_parts(ratio: f64, total: u64) -> (u64, bool) {
    adjusted_ratio_parts(ratio, total, 0)
}

// Subtract hundredths in decimal arithmetic too: 0.70 - 0.02 must be 0.68,
// rather than an f64 value that shifts a large filesystem's byte boundary.
fn adjusted_ratio_parts(ratio: f64, total: u64, subtract_hundredths: u8) -> (u64, bool) {
    if ratio == 0.0 || total == 0 {
        return (0, false);
    }
    let text = ratio.to_string();
    let fraction = text.strip_prefix("0.").unwrap_or("");
    let numerator = match fraction.trim_start_matches('0').parse::<u64>() {
        Ok(value) => u128::from(value),
        Err(_) => return (total, false), // Conservative on invalid caller input.
    };
    let digits = u32::try_from(fraction.len()).unwrap_or(u32::MAX);
    let denominator = match 10u128.checked_pow(digits.max(2)) {
        Some(value) => value,
        None => return (0, true), // The nonzero product is below 1 byte.
    };
    let numerator = (numerator * 10u128.pow(2u32.saturating_sub(digits)))
        .saturating_sub(u128::from(subtract_hundredths) * (denominator / 100))
        * u128::from(total);
    (
        u64::try_from(numerator / denominator).unwrap_or(total),
        !numerator.is_multiple_of(denominator),
    )
}

/// State from physical capacity, independent of a particular request's size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiskSpaceState {
    /// Below the warning threshold.
    Ok,
    /// Warning boundary crossed (or held by hysteresis).
    Warn,
    /// Reserve crossed (or held by hysteresis).
    Full,
}
impl fmt::Display for DiskSpaceState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ok => "ok",
            Self::Warn => "warn",
            Self::Full => "full",
        })
    }
}

/// One actual state transition; repeated samples do not produce transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskTransition {
    /// Previous state.
    pub from: DiskSpaceState,
    /// New state.
    pub to: DiskSpaceState,
}

/// Saved measurement, with explicit unknown and stale information.
#[derive(Debug, Clone)]
pub struct DiskSnapshot {
    /// Ordered measurement-attempt generation, including unsuccessful attempts.
    pub revision: u64,
    /// Last successful measurement; never invented zeros after an error.
    pub capacity: Option<DiskCapacity>,
    /// State retained across unsuccessful measurements.
    pub state: DiskSpaceState,
    /// Effective reserve, unknown before the first successful sample.
    pub reserve_bytes: Option<u64>,
    /// Start of the last successful measurement, not a later publication time.
    pub measured_at: Option<Instant>,
    /// Age read with this snapshot, using the guard's monotonic clock.
    pub sample_age: Option<Duration>,
    /// Whether the last attempt succeeded.
    pub last_attempt_succeeded: bool,
    /// Last measurement/configuration error, if any.
    pub error: Option<String>,
    /// Live and retired permits still charged to this sample.
    pub reserved_bytes: u128,
    /// Configuration used for this sample and admission.
    pub config: DiskGuardConfig,
}
impl DiskSnapshot {
    /// A failed attempt or a sample older than two intervals is stale.
    pub fn stale(&self) -> bool {
        !self.last_attempt_succeeded
            || self
                .sample_age
                .is_none_or(|age| age > self.config.check_interval.saturating_mul(2))
    }
}

/// Extra checks whose bounds belong to a deployment (for example EC/placement).
pub trait CapacityValidator: Send + Sync + 'static {
    /// Refuse an incompatible configuration before publishing the new capacity.
    fn validate(
        &self,
        config: &DiskGuardConfig,
        capacity: DiskCapacity,
    ) -> Result<(), DiskConfigError>;
}

/// Ordered publication port; implementations must be quick and must not call
/// refresh recursively. No state mutex is held while this callback runs.
pub trait DiskObserver: Send + Sync + 'static {
    /// One publication per attempt, with a transition only on a real change.
    fn updated(&self, snapshot: &DiskSnapshot, transition: Option<DiskTransition>);
}

/// Monotonic time port, allowing boundary/age tests without sleeping.
pub trait DiskClock: Send + Sync + 'static {
    /// Current monotonic instant.
    fn now(&self) -> Instant;
}
struct SystemClock;
impl DiskClock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// A physical measurement failed, or its size exposed invalid configuration.
#[derive(Debug, Clone, Error)]
pub enum DiskGuardError {
    /// A retryable unknown/stale measurement, not insufficient space.
    #[error(transparent)]
    Capacity(#[from] CapacityError),
    /// A fatal configuration error for the application's supervisor.
    #[error(transparent)]
    Configuration(#[from] DiskConfigError),
}

/// Purpose of a physical allocation (never the object's logical length).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteKind {
    /// New client data must leave the reserve intact.
    ClientData,
    /// Reclaiming operations can consume the reserve, but cannot invent space.
    Reclaim,
    /// Internal metadata/hints, subject to their callers' additional limits.
    Internal,
    /// Compaction's temporary growth: it reclaims space, but its copies must
    /// leave at least half the reserve free (`ceil(R / 2)`) for the journal,
    /// tombstones and the other reclaiming writes it would otherwise starve.
    Compaction,
}

/// Admission failure; request-size refusal does not change disk state.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum AdmissionError {
    /// The supervisor is stopping the node after an incompatible resize.
    #[error(transparent)]
    Configuration(#[from] DiskConfigError),
    /// The requested physical growth would exceed the unreserved budget.
    #[error("insufficient disk space for {kind:?}: requested {requested}, available {available}, reserve {reserve}")]
    InsufficientSpace {
        /// Allocation class.
        kind: WriteKind,
        /// Additional physical bytes requested.
        requested: u64,
        /// Available after earlier permits.
        available: u64,
        /// Reserve this kind must leave intact.
        reserve: u64,
    },
    /// Stop conservatively rather than wrapping accounting identifiers or bytes.
    #[error("disk admission accounting exhausted")]
    AccountingExhausted,
}

struct Budget {
    snapshot: DiskSnapshot,
    active: HashMap<u64, u64>,
    retired: BTreeMap<u64, u128>,
    next_permit: u64,
    epoch: u64,
    completed_epoch: u64,
    written_since_refresh: u64,
    refresh_pending: bool,
    last_refresh: Result<(), DiskGuardError>,
}

/// Shared disk state and atomic byte reservations. Attaching a guard alone
/// does not protect writes: callers must acquire and grow permits before I/O.
pub struct DiskGuard {
    config: DiskGuardConfig,
    source: Arc<dyn CapacitySource>,
    clock: Arc<dyn DiskClock>,
    observer: Option<Arc<dyn DiskObserver>>,
    validator: Option<Arc<dyn CapacityValidator>>,
    budget: Mutex<Budget>,
    refresh_gate: Arc<AsyncMutex<()>>,
    requested: Notify,
    state_changes: tokio::sync::watch::Sender<u64>,
}

impl DiskGuard {
    /// Construct an unknown guard; call refresh before starting services.
    pub fn new(
        config: DiskGuardConfig,
        source: Arc<dyn CapacitySource>,
    ) -> Result<Self, DiskConfigError> {
        config.validate()?;
        Ok(Self {
            config,
            source,
            clock: Arc::new(SystemClock),
            observer: None,
            validator: None,
            budget: Mutex::new(Budget {
                snapshot: DiskSnapshot {
                    revision: 0,
                    capacity: None,
                    state: DiskSpaceState::Ok,
                    reserve_bytes: None,
                    measured_at: None,
                    sample_age: None,
                    last_attempt_succeeded: false,
                    error: None,
                    reserved_bytes: 0,
                    config,
                },
                active: HashMap::new(),
                retired: BTreeMap::new(),
                next_permit: 0,
                epoch: 0,
                completed_epoch: 0,
                written_since_refresh: 0,
                refresh_pending: false,
                last_refresh: Ok(()),
            }),
            refresh_gate: Arc::new(AsyncMutex::new(())),
            requested: Notify::new(),
            state_changes: tokio::sync::watch::channel(0).0,
        })
    }
    /// Set a monotonic clock before sharing the guard.
    pub fn with_clock(mut self, clock: Arc<dyn DiskClock>) -> Self {
        self.clock = clock;
        self
    }
    /// Set the publication port before sharing or refreshing the guard.
    pub fn with_observer(mut self, observer: Arc<dyn DiskObserver>) -> Self {
        self.observer = Some(observer);
        self
    }
    /// Set size-dependent deployment checks before the first refresh.
    pub fn with_validator(mut self, validator: Arc<dyn CapacityValidator>) -> Self {
        self.validator = Some(validator);
        self
    }
    fn lock(&self) -> MutexGuard<'_, Budget> {
        self.budget.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Read state without filesystem I/O or a storage-engine lock.
    pub fn snapshot(&self) -> DiskSnapshot {
        let mut snapshot = self.lock().snapshot.clone();
        snapshot.sample_age = snapshot
            .measured_at
            .map(|time| self.clock.now().saturating_duration_since(time));
        snapshot
    }
    /// Coalesce concurrent requests into one physical measurement. Completed
    /// reservations are reclaimed only by a successful sample begun later.
    pub async fn refresh(&self) -> Result<DiskSnapshot, DiskGuardError> {
        let flight = match self.refresh_gate.clone().try_lock_owned() {
            Ok(guard) => guard,
            Err(_) => {
                let wait = self.refresh_gate.clone().lock_owned().await;
                let completed = {
                    let budget = self.lock();
                    (budget.completed_epoch == budget.epoch).then(|| budget.last_refresh.clone())
                };
                if let Some(result) = completed {
                    result?;
                    return Ok(self.snapshot());
                }
                // The earlier caller was cancelled while its blocking sample
                // ran. Its worker kept the gate; retry only after it finished.
                wait
            }
        };
        let (epoch, started) = {
            let mut budget = self.lock();
            budget.epoch = budget
                .epoch
                .checked_add(1)
                .ok_or_else(|| CapacityError::Invalid("measurement generation exhausted".into()))?;
            budget.written_since_refresh = 0;
            budget.refresh_pending = false;
            (budget.epoch, self.clock.now())
        };
        let source = self.source.clone();
        // The blocking worker owns the single-flight gate. Cancellation of
        // this future cannot start another physical measurement beside it.
        let (_flight, measured) = match tokio::task::spawn_blocking(move || {
            let result = source.measure();
            (flight, result)
        })
        .await
        {
            Ok(result) => result,
            Err(error) => (
                self.refresh_gate.clone().lock_owned().await,
                Err(CapacityError::Measurement(error.to_string())),
            ),
        };
        let result = measured
            .and_then(DiskCapacity::validate)
            .map_err(DiskGuardError::from)
            .and_then(|capacity| {
                self.config.validate_capacity(capacity)?;
                if let Some(validator) = &self.validator {
                    validator.validate(&self.config, capacity)?;
                }
                Ok(capacity)
            });
        let (transition, pending) = {
            let mut budget = self.lock();
            budget.last_refresh = result.as_ref().map(|_| ()).map_err(Clone::clone);
            budget.completed_epoch = epoch;
            budget.snapshot.revision = epoch;
            let mut transition = None;
            match &result {
                Ok(capacity) => {
                    let old = budget.snapshot.state;
                    let reserve = self.config.effective_reserve(capacity.total_bytes);
                    let next = state_after(old, *capacity, reserve, self.config);
                    if old != next {
                        transition = Some(DiskTransition {
                            from: old,
                            to: next,
                        });
                    }
                    budget.snapshot.capacity = Some(*capacity);
                    budget.snapshot.reserve_bytes = Some(reserve);
                    budget.snapshot.state = next;
                    budget.snapshot.measured_at = Some(started);
                    budget.snapshot.last_attempt_succeeded = true;
                    budget.snapshot.error = None;
                    let still_owed = budget.retired.split_off(&epoch);
                    let covered: u128 = budget.retired.values().copied().sum();
                    budget.retired = still_owed;
                    budget.snapshot.reserved_bytes -= covered;
                }
                Err(error) => {
                    budget.snapshot.last_attempt_succeeded = false;
                    budget.snapshot.error = Some(error.to_string());
                }
            }
            (transition, budget.refresh_pending)
        };
        let snapshot = self.snapshot();
        if let Some(observer) = &self.observer {
            observer.updated(&snapshot, transition);
        }
        if transition.is_some() {
            self.state_changes.send_replace(snapshot.revision);
        }
        if pending {
            self.requested.notify_one();
        }
        result.map(|_| snapshot)
    }
    /// Independent subscriptions for state announcements. They never consume
    /// the monitor's physical-measurement notification.
    pub fn subscribe_state_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.state_changes.subscribe()
    }

    /// Wait for the additional measurement request; notifications coalesce.
    pub async fn refresh_requested(&self) {
        self.requested.notified().await;
    }
    /// Notify after physical writing. This threshold schedules measurements; it
    /// never authorizes an overshoot of the reserve by 64 MiB.
    pub fn record_written(&self, bytes: u64) {
        let mut budget = self.lock();
        budget.written_since_refresh = budget.written_since_refresh.saturating_add(bytes);
        if budget.written_since_refresh >= REFRESH_WRITE_BYTES {
            budget.refresh_pending = true;
            self.requested.notify_one();
        }
    }
    /// Atomically reserve expected physical growth, including blob headers and
    /// keys. Do not subtract presumed deduplication. Unknown capacity and an
    /// explicitly disabled reserve do not deny admission for lack of space.
    pub fn admit(
        self: &Arc<Self>,
        kind: WriteKind,
        bytes: u64,
    ) -> Result<WritePermit, AdmissionError> {
        let mut budget = self.lock();
        self.check(&budget, kind, bytes)?;
        let id = budget.next_permit.checked_add(1).ok_or(AdmissionError::AccountingExhausted)?;
        let reserved = budget
            .snapshot
            .reserved_bytes
            .checked_add(u128::from(bytes))
            .ok_or(AdmissionError::AccountingExhausted)?;
        budget.next_permit = id;
        budget.active.insert(id, bytes);
        budget.snapshot.reserved_bytes = reserved;
        Ok(WritePermit {
            guard: self.clone(),
            id: Some(id),
            kind,
        })
    }
    /// Admit compaction's growth for one volume — its copies, journal growth
    /// and new files — leaving at least half the reserve free:
    /// `available − reserved ≥ bytes + ceil(R / 2)`. A permit split from it or
    /// grown keeps that rule; DELETE and other reclaiming writes keep theirs.
    pub fn admit_compaction(self: &Arc<Self>, bytes: u64) -> Result<WritePermit, AdmissionError> {
        self.admit(WriteKind::Compaction, bytes)
    }
    fn check(&self, budget: &Budget, kind: WriteKind, bytes: u64) -> Result<(), AdmissionError> {
        if let Err(DiskGuardError::Configuration(error)) = &budget.last_refresh {
            return Err(AdmissionError::Configuration(error.clone()));
        }
        if self.config.reserve_enabled() {
            if let Some(capacity) = budget.snapshot.capacity {
                let available = u128::from(capacity.available_bytes)
                    .saturating_sub(budget.snapshot.reserved_bytes);
                let reserve = match kind {
                    WriteKind::ClientData => budget.snapshot.reserve_bytes.unwrap_or(0),
                    WriteKind::Compaction => budget.snapshot.reserve_bytes.unwrap_or(0).div_ceil(2),
                    WriteKind::Reclaim | WriteKind::Internal => 0,
                };
                if (kind == WriteKind::ClientData && budget.snapshot.state == DiskSpaceState::Full)
                    || u128::from(bytes) + u128::from(reserve) > available
                {
                    return Err(AdmissionError::InsufficientSpace {
                        kind,
                        requested: bytes,
                        available: u64::try_from(available).unwrap_or(0),
                        reserve,
                    });
                }
            }
        }
        Ok(())
    }
    fn retire(&self, id: u64, rollback: bool) {
        let mut budget = self.lock();
        if let Some(bytes) = budget.active.remove(&id) {
            if rollback {
                budget.snapshot.reserved_bytes -= u128::from(bytes);
            } else {
                let epoch = budget.epoch;
                *budget.retired.entry(epoch).or_default() += u128::from(bytes);
            }
        }
    }
}

fn state_after(
    old: DiskSpaceState,
    capacity: DiskCapacity,
    reserve: u64,
    config: DiskGuardConfig,
) -> DiskSpaceState {
    let free = capacity.available_bytes;
    if config.reserve_enabled()
        && (free < reserve
            || (old == DiskSpaceState::Full && u128::from(free) * 2 <= u128::from(reserve) * 3))
    {
        return DiskSpaceState::Full;
    }
    let used = capacity.total_bytes - free;
    if used >= ratio_ceil(config.warn_ratio, capacity.total_bytes)
        || (old != DiskSpaceState::Ok && {
            let (whole, remainder) =
                adjusted_ratio_parts(config.warn_ratio, capacity.total_bytes, 2);
            used >= whole.saturating_add(u64::from(remainder))
        })
    {
        DiskSpaceState::Warn
    } else {
        DiskSpaceState::Ok
    }
}

/// Exclusive claim on physical bytes. Dropping without a confirmed rollback
/// retains the charge: a cancelled future may already have written bytes.
pub struct WritePermit {
    guard: Arc<DiskGuard>,
    id: Option<u64>,
    kind: WriteKind,
}
impl WritePermit {
    /// Transfer part of this claim without another admission check or changing
    /// the total charge. Each owner can then follow its own I/O lifetime.
    pub fn split(&mut self, bytes: u64) -> Result<Self, AdmissionError> {
        let mut budget = self.guard.lock();
        let id = self.id.ok_or(AdmissionError::AccountingExhausted)?;
        let old = budget.active.get(&id).copied().ok_or(AdmissionError::AccountingExhausted)?;
        let remaining = old.checked_sub(bytes).ok_or(AdmissionError::AccountingExhausted)?;
        let next = budget.next_permit.checked_add(1).ok_or(AdmissionError::AccountingExhausted)?;
        budget.active.insert(id, remaining);
        budget.active.insert(next, bytes);
        budget.next_permit = next;
        Ok(Self {
            guard: self.guard.clone(),
            id: Some(next),
            kind: self.kind,
        })
    }
    /// The current physical-byte claim, including growth of an unknown stream.
    pub fn bytes(&self) -> u64 {
        self.id.and_then(|id| self.guard.lock().active.get(&id).copied()).unwrap_or(0)
    }
    /// Count bytes actually handed to successful file writes, independently of
    /// the conservative estimate. Completion must not count that estimate again.
    pub fn record_written(&self, bytes: u64) {
        self.guard.record_written(bytes);
    }
    /// Grow before writing the next portion of an unknown-length stream.
    pub fn grow(&mut self, additional: u64) -> Result<(), AdmissionError> {
        let mut budget = self.guard.lock();
        self.guard.check(&budget, self.kind, additional)?;
        let id = self.id.ok_or(AdmissionError::AccountingExhausted)?;
        let old = budget.active.get(&id).copied().ok_or(AdmissionError::AccountingExhausted)?;
        let bytes = old.checked_add(additional).ok_or(AdmissionError::AccountingExhausted)?;
        let reserved = budget
            .snapshot
            .reserved_bytes
            .checked_add(u128::from(additional))
            .ok_or(AdmissionError::AccountingExhausted)?;
        budget.active.insert(id, bytes);
        budget.snapshot.reserved_bytes = reserved;
        Ok(())
    }
    /// Finish after the write; bytes remain charged until a newer measurement.
    pub fn complete(mut self) {
        if let Some(id) = self.id.take() {
            self.guard.retire(id, false);
        }
    }
    /// Release only after the caller has confirmed a complete physical rollback.
    /// A logical DELETE is not a rollback of append-only data.
    pub fn rolled_back(mut self) {
        if let Some(id) = self.id.take() {
            self.guard.retire(id, true);
        }
    }
}
impl Drop for WritePermit {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.guard.retire(id, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    struct Fake {
        total: AtomicU64,
        free: AtomicU64,
        calls: AtomicUsize,
        failed: std::sync::atomic::AtomicBool,
    }
    impl Fake {
        fn new(total: u64, free: u64) -> Arc<Self> {
            Arc::new(Self {
                total: AtomicU64::new(total),
                free: AtomicU64::new(free),
                calls: AtomicUsize::new(0),
                failed: std::sync::atomic::AtomicBool::new(false),
            })
        }
        fn free(&self, free: u64) {
            self.free.store(free, Ordering::SeqCst);
        }
    }
    impl CapacitySource for Fake {
        fn measure(&self) -> Result<DiskCapacity, CapacityError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.failed.load(Ordering::SeqCst) {
                return Err(CapacityError::Measurement("unreachable".into()));
            }
            Ok(DiskCapacity {
                total_bytes: self.total.load(Ordering::SeqCst),
                available_bytes: self.free.load(Ordering::SeqCst),
            })
        }
    }
    fn config() -> DiskGuardConfig {
        DiskGuardConfig::new(0.70, 0.0, 100, Duration::from_secs(1)).unwrap()
    }
    fn guard(source: Arc<dyn CapacitySource>) -> Arc<DiskGuard> {
        Arc::new(DiskGuard::new(config(), source).unwrap())
    }

    #[tokio::test]
    async fn state_notifications_reach_every_subscriber_without_consuming_refresh_requests() {
        let source = Fake::new(1000, 900);
        let guard = guard(source.clone());
        guard.refresh().await.unwrap();
        let mut gossip = guard.subscribe_state_changes();
        let mut observer = guard.subscribe_state_changes();
        source.free(99);
        guard.refresh().await.unwrap();
        assert!(gossip.has_changed().unwrap());
        assert!(observer.has_changed().unwrap());
        assert_eq!(*gossip.borrow_and_update(), *observer.borrow_and_update());
        guard.refresh().await.unwrap();
        assert!(!gossip.has_changed().unwrap());
        source.free(900);
        guard.refresh().await.unwrap();
        assert!(gossip.has_changed().unwrap());
        assert!(observer.has_changed().unwrap());
    }

    #[test]
    fn reserve_is_rounded_up_before_the_half_disk_cap() {
        let c = DiskGuardConfig::new(0.3, 0.05, 0, Duration::from_secs(1)).unwrap();
        assert_eq!(c.effective_reserve(1000), 50);
        assert_eq!(c.effective_reserve(1001), 51);
        assert_eq!(c.effective_reserve(19), 1);
        let c = DiskGuardConfig::new(0.3, 0.25, u64::MAX, Duration::from_secs(1)).unwrap();
        assert_eq!(c.effective_reserve(101), 50);
        assert_eq!(c.effective_reserve(u64::MAX), u64::MAX / 2);
        assert_eq!(ratio_ceil(0.25, u64::MAX), (u64::MAX / 4) + 1);
        assert_eq!(ratio_ceil(1e-300, u64::MAX), 1);
        assert_eq!(ratio_ceil(0.0, u64::MAX), 0);
    }
    #[test]
    fn invalid_policy_and_effective_boundaries_are_configuration_errors() {
        for ratio in [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.1,
            0.0,
            0.02,
            1.0,
        ] {
            assert!(DiskGuardConfig::new(ratio, 0.0, 1, Duration::from_secs(1)).is_err());
        }
        for ratio in [f64::NAN, f64::INFINITY, -0.1, 1.0] {
            assert!(DiskGuardConfig::new(0.7, ratio, 1, Duration::from_secs(1)).is_err());
        }
        assert!(DiskGuardConfig::new(0.7, 0.0, 1, Duration::ZERO).is_err());
        let error = DiskGuardConfig::default()
            .validate_capacity(DiskCapacity {
                total_bytes: 96 * 1024 * 1024,
                available_bytes: 0,
            })
            .unwrap_err();
        assert!(error.to_string().contains("S4_DISK_WARN_RATIO"));
        assert!(error.to_string().contains("effective reserve=50331648"));
    }
    #[tokio::test]
    async fn exact_full_and_warning_boundaries_and_hysteresis() {
        let source = Fake::new(1000, 1000);
        let guard = guard(source.clone());
        let sequence = [
            (301, DiskSpaceState::Ok),
            (300, DiskSpaceState::Warn),
            (319, DiskSpaceState::Warn),
            (321, DiskSpaceState::Ok),
            (100, DiskSpaceState::Warn),
            (99, DiskSpaceState::Full),
            (100, DiskSpaceState::Full),
            (150, DiskSpaceState::Full),
            (151, DiskSpaceState::Warn),
            (99, DiskSpaceState::Full),
            (900, DiskSpaceState::Ok),
        ];
        for (free, expected) in sequence {
            source.free(free);
            assert_eq!(
                guard.refresh().await.unwrap().state,
                expected,
                "free={free}"
            );
        }
        source.free(99);
        guard.refresh().await.unwrap();
        assert!(guard.admit(WriteKind::ClientData, 0).is_err());
        guard.admit(WriteKind::Reclaim, 99).unwrap().rolled_back();
        assert!(guard.admit(WriteKind::Internal, 100).is_err());
    }
    #[tokio::test]
    async fn compaction_keeps_half_the_reserve_where_reclaim_may_use_it_all() {
        // Reserve 100 of 1000: compaction must leave ceil(100 / 2) = 50 free.
        let source = Fake::new(1000, 300);
        let guard = guard(source.clone());
        guard.refresh().await.unwrap();
        guard.admit_compaction(250).unwrap().rolled_back();
        let refused = guard.admit_compaction(251).err().unwrap();
        assert_eq!(
            refused,
            AdmissionError::InsufficientSpace {
                kind: WriteKind::Compaction,
                requested: 251,
                available: 300,
                reserve: 50,
            }
        );
        guard.admit(WriteKind::Reclaim, 300).unwrap().rolled_back();
        // An odd reserve rounds up: 101 keeps 51.
        let config = DiskGuardConfig::new(0.70, 0.0, 101, Duration::from_secs(1)).unwrap();
        let odd = Arc::new(DiskGuard::new(config, source.clone()).unwrap());
        odd.refresh().await.unwrap();
        odd.admit_compaction(249).unwrap().rolled_back();
        assert!(odd.admit_compaction(250).is_err());
        // Outstanding permits count, and a split or grown permit keeps the rule.
        let mut permit = guard.admit_compaction(200).unwrap();
        let part = permit.split(50).unwrap();
        assert!(guard.admit_compaction(51).is_err());
        assert!(permit.grow(51).is_err());
        permit.grow(50).unwrap();
        // Reclaiming writes may still use the half compaction keeps.
        guard.admit(WriteKind::Reclaim, 50).unwrap().rolled_back();
        assert!(guard.admit(WriteKind::Reclaim, 51).is_err());
        part.rolled_back();
        permit.rolled_back();
        // In full, compaction is still admitted within its own bound.
        source.free(90);
        assert_eq!(guard.refresh().await.unwrap().state, DiskSpaceState::Full);
        guard.admit_compaction(40).unwrap().rolled_back();
        assert!(guard.admit_compaction(41).is_err());
        // Overflow of the request plus the kept half is a refusal, not a panic.
        assert!(guard.admit_compaction(u64::MAX).is_err());
    }
    #[tokio::test]
    async fn an_error_never_resets_full_or_invents_a_successful_zero_disk() {
        for free in [900, 300, 99] {
            let source = Fake::new(1000, free);
            let guard = guard(source.clone());
            let original = guard.refresh().await.unwrap();
            source.failed.store(true, Ordering::SeqCst);
            assert!(guard.refresh().await.is_err());
            let stale = guard.snapshot();
            assert_eq!(stale.capacity, original.capacity);
            assert_eq!(stale.state, original.state);
            assert_eq!(stale.measured_at, original.measured_at);
            assert!(stale.stale());
            assert!(!stale.last_attempt_succeeded);
            source.failed.store(false, Ordering::SeqCst);
            assert!(!guard.refresh().await.unwrap().stale());
        }
        let source = Fake::new(0, 0);
        let guard = guard(source);
        assert!(guard.refresh().await.is_err());
        assert!(guard.snapshot().capacity.is_none());
        assert_eq!(guard.snapshot().state, DiskSpaceState::Ok);
        guard.admit(WriteKind::ClientData, 1000).unwrap().rolled_back();
    }
    #[tokio::test]
    async fn size_refusal_does_not_set_full_and_disabled_reserve_never_refuses_space() {
        let source = Fake::new(1000, 900);
        let guard = guard(source.clone());
        guard.refresh().await.unwrap();
        assert!(guard.admit(WriteKind::ClientData, 801).is_err());
        assert_eq!(guard.snapshot().state, DiskSpaceState::Ok);
        guard.admit(WriteKind::ClientData, 800).unwrap().rolled_back();
        let config = DiskGuardConfig::new(0.7, 0.0, 0, Duration::from_secs(1)).unwrap();
        let guard = Arc::new(DiskGuard::new(config, source.clone()).unwrap());
        source.free(0);
        guard.refresh().await.unwrap();
        assert_eq!(guard.snapshot().state, DiskSpaceState::Warn);
        for kind in [
            WriteKind::ClientData,
            WriteKind::Reclaim,
            WriteKind::Internal,
        ] {
            guard.admit(kind, u64::MAX).unwrap().complete();
        }
    }
    #[tokio::test]
    async fn successful_and_partial_writes_remain_charged_until_a_later_sample() {
        let source = Fake::new(1000, 900);
        let guard = guard(source.clone());
        guard.refresh().await.unwrap();
        guard.admit(WriteKind::ClientData, 400).unwrap().complete();
        drop(guard.admit(WriteKind::ClientData, 400).unwrap());
        assert_eq!(guard.snapshot().reserved_bytes, 800);
        assert!(guard.admit(WriteKind::ClientData, 1).is_err());
        source.failed.store(true, Ordering::SeqCst);
        assert!(guard.refresh().await.is_err());
        assert_eq!(guard.snapshot().reserved_bytes, 800);
        source.failed.store(false, Ordering::SeqCst);
        source.free(100);
        guard.refresh().await.unwrap();
        assert_eq!(guard.snapshot().reserved_bytes, 0);
        assert!(guard.admit(WriteKind::ClientData, 1).is_err());
        // Reclaiming a logical object grants no credit for its payload size.
        guard.admit(WriteKind::Reclaim, 10).unwrap().complete();
        assert_eq!(guard.snapshot().reserved_bytes, 10);
        source.free(90);
        guard.refresh().await.unwrap();
        assert!(guard.admit(WriteKind::ClientData, 1).is_err());
    }
    #[tokio::test]
    async fn refreshing_keeps_live_permits_and_growing_a_stream_reserves_before_io() {
        let source = Fake::new(1000, 900);
        let guard = guard(source.clone());
        guard.refresh().await.unwrap();
        let mut permit = guard.admit(WriteKind::ClientData, 200).unwrap();
        source.free(700);
        guard.refresh().await.unwrap();
        assert_eq!(guard.snapshot().reserved_bytes, 200);
        permit.grow(400).unwrap();
        assert!(permit.grow(1).is_err());
        assert_eq!(guard.snapshot().reserved_bytes, 600);
        permit.rolled_back();
        assert_eq!(guard.snapshot().reserved_bytes, 0);
    }
    #[tokio::test]
    async fn sixteen_concurrent_writers_cannot_spend_one_budget_sixteen_times() {
        let source = Fake::new(1000, 900);
        let guard = guard(source);
        guard.refresh().await.unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(16));
        let admitted = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..16 {
                let barrier = barrier.clone();
                let guard = guard.clone();
                let admitted = &admitted;
                scope.spawn(move || {
                    barrier.wait();
                    if let Ok(permit) = guard.admit(WriteKind::ClientData, 100) {
                        admitted.fetch_add(1, Ordering::SeqCst);
                        permit.complete();
                    }
                });
            }
        });
        assert_eq!(admitted.load(Ordering::SeqCst), 8);
        assert_eq!(guard.snapshot().reserved_bytes, 800);
    }
    struct BlockingSource {
        entered: tokio::sync::Notify,
        proceed: std::sync::Barrier,
        calls: AtomicUsize,
    }
    impl CapacitySource for BlockingSource {
        fn measure(&self) -> Result<DiskCapacity, CapacityError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.proceed.wait();
            Ok(DiskCapacity {
                total_bytes: 1000,
                available_bytes: 900,
            })
        }
    }
    #[tokio::test]
    async fn completion_during_measurement_cannot_be_forgotten_or_return_credit() {
        let source = Arc::new(BlockingSource {
            entered: tokio::sync::Notify::new(),
            proceed: std::sync::Barrier::new(2),
            calls: AtomicUsize::new(0),
        });
        let guard = guard(source.clone());
        let permit = guard.admit(WriteKind::ClientData, 800).unwrap();
        let measuring = tokio::spawn({
            let guard = guard.clone();
            async move { guard.refresh().await }
        });
        source.entered.notified().await;
        permit.complete();
        source.proceed.wait();
        measuring.await.unwrap().unwrap();
        assert_eq!(guard.snapshot().reserved_bytes, 800);
        assert!(guard.admit(WriteKind::ClientData, 1).is_err());
        let measuring = tokio::spawn({
            let guard = guard.clone();
            async move { guard.refresh().await }
        });
        source.entered.notified().await;
        source.proceed.wait();
        measuring.await.unwrap().unwrap();
        assert_eq!(guard.snapshot().reserved_bytes, 0);
    }
    #[tokio::test]
    async fn concurrent_measurement_requests_share_one_sample() {
        let source = Arc::new(BlockingSource {
            entered: tokio::sync::Notify::new(),
            proceed: std::sync::Barrier::new(2),
            calls: AtomicUsize::new(0),
        });
        let guard = guard(source.clone());
        let first = tokio::spawn({
            let guard = guard.clone();
            async move { guard.refresh().await }
        });
        source.entered.notified().await;
        let mut other = Vec::new();
        for _ in 0..16 {
            let guard = guard.clone();
            other.push(tokio::spawn(async move { guard.refresh().await }));
        }
        tokio::task::yield_now().await;
        source.proceed.wait();
        first.await.unwrap().unwrap();
        for request in other {
            request.await.unwrap().unwrap();
        }
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    }
    struct Clock {
        base: Instant,
        millis: AtomicU64,
    }
    #[tokio::test]
    async fn cancelled_refresh_keeps_the_physical_measurement_single_flight() {
        let source = Arc::new(BlockingSource {
            entered: Notify::new(),
            proceed: std::sync::Barrier::new(2),
            calls: AtomicUsize::new(0),
        });
        let guard = guard(source.clone());
        let first = tokio::spawn({
            let guard = guard.clone();
            async move { guard.refresh().await }
        });
        source.entered.notified().await;
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        let next = tokio::spawn({
            let guard = guard.clone();
            async move { guard.refresh().await }
        });
        tokio::task::yield_now().await;
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
        source.proceed.wait();
        source.entered.notified().await;
        source.proceed.wait();
        next.await.unwrap().unwrap();
        assert_eq!(source.calls.load(Ordering::SeqCst), 2);
        assert!(guard.snapshot().last_attempt_succeeded);
    }

    #[tokio::test]
    async fn a_write_during_measurement_requests_another_sample_after_it() {
        let source = Arc::new(BlockingSource {
            entered: Notify::new(),
            proceed: std::sync::Barrier::new(2),
            calls: AtomicUsize::new(0),
        });
        let guard = guard(source.clone());
        let first = tokio::spawn({
            let guard = guard.clone();
            async move { guard.refresh().await }
        });
        source.entered.notified().await;
        guard.record_written(REFRESH_WRITE_BYTES);
        guard.refresh_requested().await; // A waiter consumed the first notification.
        source.proceed.wait();
        first.await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(1), guard.refresh_requested())
            .await
            .unwrap();
    }
    impl DiskClock for Clock {
        fn now(&self) -> Instant {
            self.base + Duration::from_millis(self.millis.load(Ordering::SeqCst))
        }
    }
    #[tokio::test]
    async fn sample_age_uses_the_original_measurement_and_an_injected_clock() {
        let clock = Arc::new(Clock {
            base: Instant::now(),
            millis: AtomicU64::new(0),
        });
        let guard = DiskGuard::new(config(), Fake::new(1000, 900))
            .unwrap()
            .with_clock(clock.clone());
        guard.refresh().await.unwrap();
        clock.millis.store(2001, Ordering::SeqCst);
        assert_eq!(
            guard.snapshot().sample_age,
            Some(Duration::from_millis(2001))
        );
        assert!(guard.snapshot().stale());
        guard.refresh().await.unwrap();
        assert!(!guard.snapshot().stale());
    }
    #[tokio::test]
    async fn large_write_requests_coalesce_and_never_enlarge_admission_budget() {
        let guard = guard(Fake::new(1000, 900));
        guard.refresh().await.unwrap();
        guard.record_written(REFRESH_WRITE_BYTES - 1);
        assert!(tokio::time::timeout(Duration::ZERO, guard.refresh_requested()).await.is_err());
        guard.record_written(1);
        guard.record_written(1);
        tokio::time::timeout(Duration::from_secs(1), guard.refresh_requested())
            .await
            .unwrap();
        assert!(guard.admit(WriteKind::ClientData, 801).is_err());
    }
    #[tokio::test]
    async fn invalid_resize_is_configuration_failure_not_a_full_disk() {
        let source = Fake::new(100 * 1024 * 1024 * 1024, 90 * 1024 * 1024 * 1024);
        let guard = Arc::new(DiskGuard::new(DiskGuardConfig::default(), source.clone()).unwrap());
        guard.refresh().await.unwrap();
        source.total.store(96 * 1024 * 1024, Ordering::SeqCst);
        source.free(0);
        assert!(matches!(
            guard.refresh().await,
            Err(DiskGuardError::Configuration(_))
        ));
        assert_eq!(guard.snapshot().state, DiskSpaceState::Ok);
        assert!(guard.snapshot().stale());
        assert!(matches!(
            guard.admit(WriteKind::ClientData, 1),
            Err(AdmissionError::Configuration(_))
        ));
    }

    #[tokio::test]
    async fn warning_boundaries_do_not_lose_one_byte_on_large_filesystems() {
        let total = 1_000_000_000_000_000_000;
        let source = Fake::new(total, 300_000_000_000_000_001);
        let guard = guard(source.clone());
        assert_eq!(guard.refresh().await.unwrap().state, DiskSpaceState::Ok);
        source.free(300_000_000_000_000_000);
        assert_eq!(guard.refresh().await.unwrap().state, DiskSpaceState::Warn);
        source.free(320_000_000_000_000_000);
        assert_eq!(guard.refresh().await.unwrap().state, DiskSpaceState::Warn);
        source.free(320_000_000_000_000_001);
        assert_eq!(guard.refresh().await.unwrap().state, DiskSpaceState::Ok);
    }

    #[tokio::test]
    async fn partial_cancellation_during_a_sample_cannot_release_budget() {
        let source = Arc::new(BlockingSource {
            entered: Notify::new(),
            proceed: std::sync::Barrier::new(2),
            calls: AtomicUsize::new(0),
        });
        let guard = guard(source.clone());
        let permit = guard.admit(WriteKind::ClientData, 800).unwrap();
        let sample = tokio::spawn({
            let guard = guard.clone();
            async move { guard.refresh().await }
        });
        source.entered.notified().await;
        drop(permit);
        source.proceed.wait();
        sample.await.unwrap().unwrap();
        assert_eq!(guard.snapshot().reserved_bytes, 800);
        assert!(guard.admit(WriteKind::ClientData, 1).is_err());
    }
}
