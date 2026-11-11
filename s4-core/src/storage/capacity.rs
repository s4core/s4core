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

//! Physical capacity, independent of cluster membership and admission policy.

use std::path::{Path, PathBuf};
use thiserror::Error;

/// Bytes available to this process on one filesystem (including other writers).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskCapacity {
    /// Total filesystem size.
    pub total_bytes: u64,
    /// Available to an unprivileged writer, excluding the filesystem's reserve.
    pub available_bytes: u64,
}

impl DiskCapacity {
    /// Refuse unknown or inconsistent measurements rather than calling them full.
    pub fn validate(self) -> Result<Self, CapacityError> {
        if self.total_bytes == 0 || self.available_bytes > self.total_bytes {
            return Err(CapacityError::Invalid(
                "zero total or available exceeds total".into(),
            ));
        }
        Ok(self)
    }
}

/// A failed measurement is not a disk with zero bytes free.
#[derive(Debug, Clone, Error)]
pub enum CapacityError {
    /// The filesystem could not be queried.
    #[error("capacity measurement failed: {0}")]
    Measurement(String),
    /// Invalid counters or checked arithmetic overflow.
    #[error("invalid filesystem capacity: {0}")]
    Invalid(String),
}

/// Synchronous measurement port; callers run it outside Tokio worker threads.
pub trait CapacitySource: Send + Sync + 'static {
    /// Measure currently available space; an error must not be replaced by zeros.
    fn measure(&self) -> Result<DiskCapacity, CapacityError>;
}

/// Safe filesystem measurement through statvfs, using f_frsize and f_bavail.
#[derive(Debug, Clone)]
pub struct FilesystemCapacity {
    path: PathBuf,
}

impl FilesystemCapacity {
    /// Measure the filesystem containing this existing directory.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }
    /// Directory whose filesystem is measured.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl CapacitySource for FilesystemCapacity {
    fn measure(&self) -> Result<DiskCapacity, CapacityError> {
        #[cfg(unix)]
        {
            let stats = rustix::fs::statvfs(&self.path)
                .map_err(|error| CapacityError::Measurement(error.to_string()))?;
            from_blocks(stats.f_blocks, stats.f_bavail, stats.f_frsize)
        }
        #[cfg(not(unix))]
        Err(CapacityError::Measurement(
            "statvfs is unavailable on this platform".into(),
        ))
    }
}

#[cfg(any(unix, test))]
fn from_blocks(total: u64, available: u64, fragment: u64) -> Result<DiskCapacity, CapacityError> {
    let multiply = |blocks: u64| {
        blocks
            .checked_mul(fragment)
            .ok_or_else(|| CapacityError::Invalid("filesystem counters overflow u64".into()))
    };
    DiskCapacity {
        total_bytes: multiply(total)?,
        available_bytes: multiply(available)?,
    }
    .validate()
}

/// Check the premise of one capacity budget: data, metadata and internal files
/// must share a filesystem. All directories must already exist.
pub fn ensure_same_filesystem(paths: &[PathBuf]) -> Result<(), CapacityError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mut device = None;
        for path in paths {
            let metadata = std::fs::metadata(path).map_err(|error| {
                CapacityError::Measurement(format!("{}: {error}", path.display()))
            })?;
            if !metadata.is_dir() {
                return Err(CapacityError::Invalid(format!(
                    "{} is not a directory",
                    path.display()
                )));
            }
            if device.is_some_and(|expected| expected != metadata.dev()) {
                return Err(CapacityError::Invalid(format!(
                    "storage directories must share one filesystem; {} differs",
                    path.display()
                )));
            }
            device = Some(metadata.dev());
        }
    }
    #[cfg(not(unix))]
    let _ = paths;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn counters_use_available_blocks_and_fragment_size_without_saturation() {
        assert_eq!(
            from_blocks(100, 7, 4096).unwrap(),
            DiskCapacity {
                total_bytes: 409600,
                available_bytes: 28672,
            }
        );
        for counters in [
            (0, 0, 4096),
            (1, 0, 0),
            (1, 2, 4096),
            (u64::MAX, 1, 4096),
            (2, u64::MAX, 2),
        ] {
            assert!(from_blocks(counters.0, counters.1, counters.2).is_err());
        }
    }
    #[test]
    fn real_filesystem_and_missing_directory_are_distinct() {
        let dir = tempfile::tempdir().unwrap();
        let capacity = FilesystemCapacity::new(dir.path()).measure().unwrap();
        assert!(capacity.total_bytes > 0);
        assert!(capacity.available_bytes <= capacity.total_bytes);
        assert!(FilesystemCapacity::new(dir.path().join("missing")).measure().is_err());
        ensure_same_filesystem(&[dir.path().to_path_buf()]).unwrap();
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn a_different_device_is_not_covered_by_the_same_budget() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let other = PathBuf::from("/proc");
        if std::fs::metadata(&other).unwrap().dev() != std::fs::metadata(dir.path()).unwrap().dev()
        {
            assert!(ensure_same_filesystem(&[dir.path().to_path_buf(), other]).is_err());
        }
    }
}
