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

//! Measuring how much room a node still has.
//!
//! [`NodeCapacity`] has been part of the gossip metadata since the cluster
//! shipped, but nothing ever filled it: every node broadcast zeros. That was
//! harmless while nobody read it, and stopped being harmless once erasure-coded
//! placement started asking which set has room.
//!
//! What is measured is the filesystem holding the data directory, not S4's own
//! usage of it. A pool cannot write into space a log file or another service has
//! taken, so free space as the operating system reports it is the honest answer
//! to "can this node still accept shards".
//!
//! Production reads the shared DiskGuard snapshot: an error preserves its last
//! successful capacity and original sample time. Before the first success the
//! compatibility representation is zeros (unknown), never a falsely full disk.
//! The direct filesystem provider remains available for older callers.

use std::path::{Path, PathBuf};

use crate::identity::NodeCapacity;

/// Where the gossip loop reads this node's storage capacity from.
///
/// A port rather than a direct call, so a test can hand the loop fixed numbers
/// and the production node can hand it the filesystem.
pub trait NodeCapacityProvider: Send + Sync + 'static {
    /// Read the node's capacity (a saved sample in production).
    ///
    /// Called on the gossip metadata tick, so it must be cheap and must not
    /// block for long. Returning [`NodeCapacity::default`] is the way to say
    /// "could not measure".
    fn measure(&self) -> NodeCapacity;

    /// Saved source time when supplied by a monitor. Legacy providers that
    /// measure synchronously get a time only if their result is known.
    fn sample(&self) -> NodeCapacitySample {
        let capacity = self.measure();
        let measured_at = (capacity.total_bytes > 0).then(std::time::Instant::now);
        NodeCapacitySample {
            capacity,
            measured_at,
        }
    }
}

/// A capacity sample with the source's actual monotonic measurement time.
#[derive(Debug, Clone)]
pub struct NodeCapacitySample {
    /// Existing gossip capacity payload (no protocol change).
    pub capacity: NodeCapacity,
    /// Unknown until a physical measurement has succeeded.
    pub measured_at: Option<std::time::Instant>,
}

/// Compatibility adapter for callers outside application-managed monitoring.
#[derive(Debug, Clone)]
pub struct FilesystemCapacity {
    inner: s4_core::storage::capacity::FilesystemCapacity,
}
impl FilesystemCapacity {
    /// Filesystem containing the directory.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            inner: s4_core::storage::capacity::FilesystemCapacity::new(path),
        }
    }
    /// Directory being measured.
    pub fn path(&self) -> &Path {
        self.inner.path()
    }
}
impl NodeCapacityProvider for FilesystemCapacity {
    fn measure(&self) -> NodeCapacity {
        use s4_core::storage::capacity::CapacitySource;
        self.inner.measure().map(as_node_capacity).unwrap_or_default()
    }
}
fn as_node_capacity(capacity: s4_core::storage::capacity::DiskCapacity) -> NodeCapacity {
    NodeCapacity {
        total_bytes: capacity.total_bytes,
        used_bytes: capacity.total_bytes - capacity.available_bytes,
        volume_count: 0,
        object_count: 0,
    }
}

/// Reads the guard's saved sample; never runs statvfs or restamps an old sample.
pub struct DiskGuardCapacity {
    guard: std::sync::Arc<s4_core::storage::disk_guard::DiskGuard>,
}
impl DiskGuardCapacity {
    /// Use the same guard as storage and HTTP health.
    pub fn new(guard: std::sync::Arc<s4_core::storage::disk_guard::DiskGuard>) -> Self {
        Self { guard }
    }
}
impl NodeCapacityProvider for DiskGuardCapacity {
    fn measure(&self) -> NodeCapacity {
        self.sample().capacity
    }
    fn sample(&self) -> NodeCapacitySample {
        let snapshot = self.guard.snapshot();
        NodeCapacitySample {
            capacity: snapshot.capacity.map(as_node_capacity).unwrap_or_default(),
            measured_at: snapshot.measured_at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real directory has a real filesystem behind it, and the numbers have to
    /// be internally consistent — otherwise placement would weigh nonsense.
    #[test]
    fn a_real_directory_reports_a_measured_filesystem() {
        let dir = tempfile::tempdir().unwrap();
        let capacity = FilesystemCapacity::new(dir.path()).measure();

        assert!(capacity.total_bytes > 0, "a mounted filesystem has a size");
        assert!(capacity.used_bytes <= capacity.total_bytes);
        assert_eq!(
            capacity.available_bytes(),
            capacity.total_bytes - capacity.used_bytes
        );
    }

    /// A path that is not there reads as unknown, not as full.
    ///
    /// This is the load-bearing failure mode: a node whose data directory has
    /// gone missing must not be reported as a node with no room, or placement
    /// would quietly route around a node that has a much bigger problem.
    #[test]
    fn a_missing_path_reports_unknown_rather_than_full() {
        let capacity = FilesystemCapacity::new("/nonexistent/s4/data/dir").measure();

        assert_eq!(capacity, NodeCapacity::default());
        assert_eq!(capacity.total_bytes, 0, "zero total means unknown");
    }
}
