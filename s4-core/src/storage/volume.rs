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

//! Volume management for append-only log storage.
//!
//! This module handles writing and reading from append-only volume files.
//! Volumes are rotated when they reach the configured size limit.

use super::relocation::{Relocated, RelocationTable};
use super::write_admission::{blob_bytes, CompactionBudget, IoPermit};
use crate::error::StorageError;
use crate::types::BlobHeader;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader, Take};

/// Writes data to append-only volume files.
pub struct VolumeWriter {
    current_volume_id: u32,
    current_volume_path: PathBuf,
    current_file: Option<File>,
    current_offset: u64,
    max_volume_size: u64,
    volumes_dir: PathBuf,
    /// Set while a blob is being written, cleared once it is whole.
    ///
    /// A write is a chain of awaits, and a caller can go away at any of them:
    /// an RPC whose client hung up, an HTTP request whose client timed out.
    /// Whatever the dropped write already handed to the file lands there, so
    /// the file cursor ends up past `current_offset`. Found still set, it means
    /// the bytes past `current_offset` belong to no blob, and they are cut off
    /// before the next write. Without that, the next blob would be written at
    /// the cursor while its offset is reported as `current_offset`, and every
    /// index record from then on would point into the middle of other data.
    unfinished_write: bool,
    unfinished_permit: Option<IoPermit>,
    io_runtime: tokio::runtime::Handle,
    index: Option<Arc<super::IndexWriteState>>,
}

impl VolumeWriter {
    /// Creates a new volume writer.
    ///
    /// Volumes already in the directory are sealed: the writer goes on in a
    /// new volume after the highest, created at its first write. So a volume
    /// below [`current_volume_id`](Self::current_volume_id) is never appended
    /// to again — compaction may rewrite and remove it — and nothing is
    /// appended after a tail a crash may have torn.
    ///
    /// # Arguments
    ///
    /// * `volumes_dir` - Directory where volume files are stored
    /// * `max_volume_size` - Maximum size of a volume file in bytes (default: 1GB)
    pub async fn new(volumes_dir: &Path, max_volume_size: u64) -> Result<Self, StorageError> {
        std::fs::create_dir_all(volumes_dir).map_err(StorageError::Io)?;
        let highest = highest_volume_id(volumes_dir)?;

        let mut writer = Self {
            current_volume_id: 0,
            current_volume_path: PathBuf::new(),
            current_file: None,
            current_offset: 0,
            max_volume_size,
            volumes_dir: volumes_dir.to_path_buf(),
            unfinished_write: false,
            unfinished_permit: None,
            io_runtime: tokio::runtime::Handle::current(),
            index: None,
        };

        match highest {
            Some(highest) => {
                writer.current_volume_id = highest
                    .checked_add(1)
                    .ok_or(StorageError::VolumeFull { volume_id: highest })?;
                writer.current_volume_path =
                    volumes_dir.join(format!("volume_{:06}.dat", writer.current_volume_id));
            }
            None => writer.open_or_create_volume().await?,
        }
        Ok(writer)
    }

    /// Share the index latch independently of optional capacity admission.
    pub(crate) fn with_index_state(mut self, index: Arc<super::IndexWriteState>) -> Self {
        self.index = Some(index);
        self
    }

    fn ensure_writable(&self) -> Result<(), StorageError> {
        self.index.as_ref().map_or(Ok(()), |index| index.check())
    }

    /// Open the current volume if it has no file yet (after a start or a seal).
    async fn ensure_open(&mut self) -> Result<(), StorageError> {
        if self.current_file.is_none() {
            self.open_or_create_volume().await?;
        }
        Ok(())
    }

    /// Seal the volume being written: finish or cut off an unfinished append,
    /// sync it, and move to the next volume, whose file is created at the next
    /// write. Returns the sealed volume, or `None` when the current one has no
    /// file yet. Compaction seals the active volume to reclaim it.
    pub async fn seal(&mut self) -> Result<Option<u32>, StorageError> {
        self.ensure_writable()?;
        if self.current_file.is_none() {
            return Ok(None);
        }
        self.discard_unfinished_write().await?;
        let next = self.current_volume_id.checked_add(1).ok_or(StorageError::VolumeFull {
            volume_id: self.current_volume_id,
        })?;
        self.file()?.flush().await?;
        self.file()?.sync_all().await?;
        let sealed = self.current_volume_id;
        self.current_file = None;
        self.current_volume_id = next;
        self.current_volume_path = self.volumes_dir.join(format!("volume_{next:06}.dat"));
        self.current_offset = 0;
        Ok(Some(sealed))
    }

    /// Append a blob compaction copies, charged to its admitted budget.
    pub async fn write_blob_budgeted(
        &mut self,
        header: &BlobHeader,
        key: &str,
        data: &[u8],
        budget: &mut CompactionBudget,
    ) -> Result<(u32, u64), StorageError> {
        // Cleanup first: a cut-off tail returns its bytes before the next share.
        self.prepare_write().await?;
        let bytes = blob_bytes(key, data.len() as u64)?;
        let files = u64::from(self.current_file.is_none())
            + u64::from(self.current_offset.saturating_add(bytes) > self.max_volume_size);
        let allocation = bytes
            .checked_add(files * CompactionBudget::FILE_CREATION_BYTES)
            .ok_or_else(|| {
                StorageError::InvalidData("compaction allocation overflows u64".into())
            })?;
        let permit = budget.take_volume(allocation)?;
        self.write_blob_admitted(header, key, data, permit).await
    }

    /// Cuts off what a write that never finished left past `current_offset`
    /// and puts the cursor back there. See `unfinished_write`.
    ///
    /// Nothing points into those bytes: `current_offset` moves only after a
    /// blob is whole, and an index record is written only after that.
    fn file(&mut self) -> Result<&mut File, StorageError> {
        self.current_file.as_mut().ok_or_else(|| {
            StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "volume file is not open",
            ))
        })
    }

    async fn discard_unfinished_write(&mut self) -> Result<(), StorageError> {
        if !self.unfinished_write {
            return Ok(());
        }
        let offset = self.current_offset;
        // Drain Tokio's file worker before truncating a cancelled write.
        self.file()?.flush().await?;
        self.file()?.set_len(offset).await?;
        self.file()?.seek(std::io::SeekFrom::Start(offset)).await?;
        self.unfinished_write = false;
        if let Some(permit) = self.unfinished_permit.take() {
            permit.rolled_back();
        }
        Ok(())
    }

    /// Cleanup precedes admission so an old partial tail can be reclaimed even
    /// when a new allocation would be refused.
    pub(crate) async fn prepare_write(&mut self) -> Result<(), StorageError> {
        self.ensure_writable()?;
        self.discard_unfinished_write().await
    }

    fn note_written(&self, bytes: u64) {
        if let Some(permit) = &self.unfinished_permit {
            permit.record_written(bytes);
        }
    }

    fn own_write(&mut self, permit: Option<IoPermit>) {
        self.unfinished_write = true;
        self.unfinished_permit = permit;
        if let Some(permit) = &mut self.unfinished_permit {
            permit.start();
        }
    }

    fn finish_write(&mut self, offset: u64) {
        self.current_offset = offset;
        self.unfinished_write = false;
        if let Some(permit) = self.unfinished_permit.take() {
            permit.complete();
        }
    }

    async fn rollback_error(&mut self, cause: StorageError) -> StorageError {
        match self.discard_unfinished_write().await {
            Ok(()) => cause,
            Err(rollback) => StorageError::WriteRollbackFailed {
                cause: Box::new(cause),
                rollback: Box::new(rollback),
            },
        }
    }

    /// Append a whole buffered blob. Compaction and trusted callers may use
    /// this without imposing a ClientData policy in the low-level writer.
    pub async fn write_blob(
        &mut self,
        header: &BlobHeader,
        key: &str,
        data: &[u8],
    ) -> Result<(u32, u64), StorageError> {
        self.write_blob_admitted(header, key, data, None).await
    }

    pub(crate) async fn write_blob_admitted(
        &mut self,
        header: &BlobHeader,
        key: &str,
        data: &[u8],
        permit: Option<IoPermit>,
    ) -> Result<(u32, u64), StorageError> {
        self.prepare_write().await?;
        if let Some(permit) = &permit {
            permit.ensure_writable()?;
        }
        self.ensure_open().await?;
        let bytes =
            bincode::serialize(header).map_err(|e| StorageError::Serialization(e.to_string()))?;
        let total = blob_bytes(key, data.len() as u64)?;
        if self.current_offset.saturating_add(total) > self.max_volume_size {
            self.rotate_volume().await?;
        }
        let offset = self.current_offset;
        let volume = self.current_volume_id;
        self.own_write(permit);
        let result = async {
            self.file()?.write_all(&bytes).await?;
            self.note_written(bytes.len() as u64);
            self.file()?.write_all(key.as_bytes()).await?;
            self.note_written(key.len() as u64);
            self.file()?.write_all(data).await?;
            self.note_written(data.len() as u64);
            self.file()?.flush().await?;
            Ok::<(), StorageError>(())
        }
        .await;
        if let Err(error) = result {
            return Err(self.rollback_error(error).await);
        }
        self.finish_write(
            offset
                .checked_add(total)
                .ok_or_else(|| StorageError::InvalidData("volume offset overflow".into()))?,
        );
        Ok((volume, offset))
    }

    /// Append a known-length stream. A length mismatch never writes excess bytes.
    /// Returns volume ID, offset and CRC32; existing callers retain this contract.
    pub async fn write_blob_streaming<R: AsyncRead + Unpin + Send>(
        &mut self,
        key: &str,
        content_length: u64,
        reader: R,
        buffer_size: usize,
    ) -> Result<(u32, u64, u32), StorageError> {
        let (volume, offset, crc, _) = self
            .write_blob_streaming_admitted(
                key,
                Some(content_length),
                reader,
                buffer_size,
                u64::MAX,
                None,
            )
            .await?;
        Ok((volume, offset, crc))
    }

    /// Unknown streams remain one contiguous blob, even when exceeding the
    /// rotation target; the following blob rotates. Grow before every write.
    pub(crate) async fn write_blob_streaming_admitted<R: AsyncRead + Unpin + Send>(
        &mut self,
        key: &str,
        content_length: Option<u64>,
        reader: R,
        buffer_size: usize,
        max_length: u64,
        permit: Option<IoPermit>,
    ) -> Result<(u32, u64, u32, u64), StorageError> {
        self.prepare_write().await?;
        if buffer_size == 0 {
            return Err(StorageError::InvalidData(
                "stream buffer must be nonzero".into(),
            ));
        }
        if let Some(permit) = &permit {
            permit.ensure_writable()?;
        }
        self.ensure_open().await?;
        let header_bytes = bincode::serialize(&BlobHeader::new(
            key.len() as u32,
            content_length.unwrap_or(0),
            0,
        ))
        .map_err(|e| StorageError::Serialization(e.to_string()))?;
        let total = blob_bytes(key, content_length.unwrap_or(0))?;
        if self.current_offset.saturating_add(total) > self.max_volume_size {
            self.rotate_volume().await?;
        }
        let offset = self.current_offset;
        let volume = self.current_volume_id;
        self.own_write(permit);
        let result = async {
            self.file()?.seek(std::io::SeekFrom::Start(offset)).await?;
            self.file()?.write_all(&header_bytes).await?;
            self.note_written(header_bytes.len() as u64);
            self.file()?.write_all(key.as_bytes()).await?;
            self.note_written(key.len() as u64);
            let mut reader = BufReader::with_capacity(buffer_size, reader);
            let mut buf = vec![0; buffer_size];
            let mut crc = crc32fast::Hasher::new();
            let mut written = 0u64;
            loop {
                let n = reader.read(&mut buf).await?;
                self.ensure_writable()?;
                if n == 0 {
                    break;
                }
                let next = written
                    .checked_add(n as u64)
                    .ok_or_else(|| StorageError::InvalidData("stream length overflow".into()))?;
                if next > max_length {
                    return Err(StorageError::Io(std::io::Error::new(
                        std::io::ErrorKind::FileTooLarge,
                        "maximum upload size exceeded",
                    )));
                }
                if content_length.is_some_and(|length| next > length) {
                    return Err(StorageError::InvalidData(
                        "body exceeds declared length".into(),
                    ));
                }
                if let Some(permit) = &mut self.unfinished_permit {
                    // A poisoned index could never publish this blob.
                    permit.ensure_writable()?;
                    if content_length.is_none() {
                        permit.grow(n as u64)?;
                    }
                }
                self.file()?.write_all(&buf[..n]).await?;
                self.note_written(n as u64);
                crc.update(&buf[..n]);
                written = next;
            }
            if content_length.is_some_and(|length| length != written) {
                return Err(StorageError::InvalidData(format!(
                    "expected {} bytes but read {written}",
                    content_length.unwrap_or(0)
                )));
            }
            let crc = crc.finalize();
            let header = bincode::serialize(&BlobHeader::new(key.len() as u32, written, crc))
                .map_err(|e| StorageError::Serialization(e.to_string()))?;
            let new_offset = offset
                .checked_add(blob_bytes(key, written)?)
                .ok_or_else(|| StorageError::InvalidData("volume offset overflow".into()))?;
            self.file()?.seek(std::io::SeekFrom::Start(offset)).await?;
            self.file()?.write_all(&header).await?;
            self.file()?.seek(std::io::SeekFrom::Start(new_offset)).await?;
            self.file()?.flush().await?;
            Ok::<_, StorageError>((crc, written, new_offset))
        }
        .await;
        let (crc, written, new_offset) = match result {
            Ok(result) => result,
            Err(error) => return Err(self.rollback_error(error).await),
        };
        self.finish_write(new_offset);
        Ok((volume, offset, crc, written))
    }

    /// Rotates to a new volume file.
    async fn rotate_volume(&mut self) -> Result<(), StorageError> {
        self.ensure_writable()?;
        if let Some(file) = &mut self.current_file {
            file.flush().await?;
            file.sync_all().await?;
        }
        // Prepare the next file without taking the old one out of the writer.
        // Cancellation at any await leaves the previous writer usable.
        let next = self.current_volume_id.checked_add(1).ok_or(StorageError::VolumeFull {
            volume_id: self.current_volume_id,
        })?;
        let path = self.volumes_dir.join(format!("volume_{next:06}.dat"));
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .await?;
        let offset = file.metadata().await?.len();
        file.seek(std::io::SeekFrom::Start(offset)).await?;
        self.current_volume_id = next;
        self.current_volume_path = path;
        self.current_offset = offset;
        self.current_file = Some(file);
        Ok(())
    }

    /// Opens or creates the current volume file.
    ///
    /// Uses read-write mode (not append) to support seek-back for streaming writes.
    /// The offset is tracked manually and all writes go to `current_offset`.
    async fn open_or_create_volume(&mut self) -> Result<(), StorageError> {
        let volume_filename = format!("volume_{:06}.dat", self.current_volume_id);
        self.current_volume_path = self.volumes_dir.join(&volume_filename);

        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&self.current_volume_path)
            .await
            .map_err(StorageError::Io)?;

        // Get current file size and seek to end
        let metadata = file.metadata().await.map_err(StorageError::Io)?;
        self.current_offset = metadata.len();
        file.seek(std::io::SeekFrom::End(0)).await.map_err(StorageError::Io)?;

        self.current_file = Some(file);
        Ok(())
    }

    /// Gets the current volume ID.
    pub fn current_volume_id(&self) -> u32 {
        self.current_volume_id
    }

    /// Actual rotation target of this writer, used for compaction's estimate.
    pub fn max_volume_size(&self) -> u64 {
        self.max_volume_size
    }

    /// Forces a sync of the current volume to disk.
    pub async fn sync(&mut self) -> Result<(), StorageError> {
        if let Some(file) = self.current_file.as_mut() {
            file.sync_all().await.map_err(StorageError::Io)?;
        }
        Ok(())
    }
}

/// The highest `volume_NNNNNN.dat` in a directory.
fn highest_volume_id(dir: &Path) -> Result<Option<u32>, StorageError> {
    let mut highest = None;
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let id = name
            .to_str()
            .and_then(|name| name.strip_prefix("volume_"))
            .and_then(|rest| rest.strip_suffix(".dat"))
            .and_then(|id| id.parse::<u32>().ok());
        if let Some(id) = id {
            highest = highest.max(Some(id));
        }
    }
    Ok(highest)
}

/// Make a rename or removal in `dir` durable: the directory entry itself is
/// synced, not only the files.
pub async fn sync_directory(dir: &Path) -> Result<(), StorageError> {
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || std::fs::File::open(&dir)?.sync_all())
        .await
        .map_err(|e| StorageError::Io(std::io::Error::other(e.to_string())))?
        .map_err(StorageError::Io)
}

impl Drop for VolumeWriter {
    fn drop(&mut self) {
        if let Some(permit) = self.unfinished_permit.take() {
            let file = self.current_file.take();
            self.io_runtime.spawn(async move {
                if let Some(mut file) = file {
                    let _ = file.flush().await;
                }
                drop(permit);
            });
        }
    }
}

/// Reads data from volume files.
pub struct VolumeReader {
    volumes_dir: PathBuf,
    relocations: Option<Arc<RelocationTable>>,
}

impl VolumeReader {
    /// Creates a new volume reader.
    ///
    /// # Arguments
    ///
    /// * `volumes_dir` - Directory where volume files are stored
    pub fn new(volumes_dir: &Path) -> Self {
        Self {
            volumes_dir: volumes_dir.to_path_buf(),
            relocations: None,
        }
    }

    /// A reader that opens a blob compaction moved at its new place: a record
    /// read before the move still reads, also once the old volume is gone.
    pub fn with_relocations(volumes_dir: &Path, relocations: Arc<RelocationTable>) -> Self {
        Self {
            volumes_dir: volumes_dir.to_path_buf(),
            relocations: Some(relocations),
        }
    }

    /// Where the blob a location names is now.
    fn resolve(&self, volume_id: u32, offset: u64) -> Result<(u32, u64), StorageError> {
        match self.relocations.as_ref().map(|table| table.lookup(volume_id, offset)) {
            None | Some(Relocated::Current) => Ok((volume_id, offset)),
            Some(Relocated::Moved { volume_id, offset }) => Ok((volume_id, offset)),
            Some(Relocated::Gone) => Err(StorageError::VolumeRetired { volume_id, offset }),
        }
    }

    // Retirement is published before unlink. If opening races that unlink,
    // resolve again; after open Unix keeps the descriptor alive through unlink.
    async fn open_location(
        &self,
        volume_id: u32,
        offset: u64,
    ) -> Result<(File, u64), StorageError> {
        if self.relocations.as_ref().is_some_and(|table| table.has_readers_for(volume_id)) {
            let path = self.volumes_dir.join(format!("volume_{volume_id:06}.dat"));
            match File::open(path).await {
                Ok(file) => return Ok((file, offset)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(StorageError::Io(error)),
            }
        }
        let mut location = match self.resolve(volume_id, offset) {
            Ok(location) => location,
            // Retirement fences late commits before validating all current
            // references. A source kept for a newly found reference remains
            // readable throughout that validation. An opened descriptor is
            // safe even if compaction subsequently unlinks the file.
            Err(StorageError::VolumeRetired { .. }) => {
                let path = self.volumes_dir.join(format!("volume_{volume_id:06}.dat"));
                match File::open(path).await {
                    Ok(file) => return Ok((file, offset)),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        self.resolve(volume_id, offset)?
                    }
                    Err(error) => return Err(StorageError::Io(error)),
                }
            }
            Err(error) => return Err(error),
        };
        for _ in 0..16 {
            let path = self.volumes_dir.join(format!("volume_{:06}.dat", location.0));
            match File::open(path).await {
                Ok(file) => return Ok((file, location.1)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let next = self.resolve(volume_id, offset)?;
                    if next == location {
                        return Err(StorageError::VolumeNotFound {
                            volume_id: location.0,
                        });
                    }
                    location = next;
                }
                Err(error) => return Err(StorageError::Io(error)),
            }
        }
        Err(StorageError::VolumeRetired { volume_id, offset })
    }

    /// Reads a blob from a volume.
    ///
    /// # Arguments
    ///
    /// * `volume_id` - Volume file ID
    /// * `offset` - Byte offset in the volume file
    ///
    /// # Returns
    ///
    /// Returns the blob header, key, and data.
    pub async fn read_blob(
        &self,
        volume_id: u32,
        offset: u64,
    ) -> Result<(BlobHeader, String, Vec<u8>), StorageError> {
        let (mut file, offset) = self.open_location(volume_id, offset).await?;

        file.seek(std::io::SeekFrom::Start(offset)).await.map_err(StorageError::Io)?;

        // Read header (we need to know the size first, so we'll read a fixed buffer)
        // For now, assume header is at most 1KB
        let mut header_buffer = vec![0u8; 1024];
        let bytes_read = file.read(&mut header_buffer).await.map_err(StorageError::Io)?;
        header_buffer.truncate(bytes_read);

        // Deserialize header to find actual size
        let header: BlobHeader = bincode::deserialize(&header_buffer)
            .map_err(|e| StorageError::Serialization(e.to_string()))?;

        // Calculate actual serialized header size
        let actual_header_size = bincode::serialized_size(&header)
            .map_err(|e| StorageError::Serialization(e.to_string()))?
            as u64;

        // Reposition file pointer to after the actual header
        // We read up to 1024 bytes, but the actual header is smaller
        file.seek(std::io::SeekFrom::Start(offset + actual_header_size))
            .await
            .map_err(StorageError::Io)?;

        // Read key
        let mut key_bytes = vec![0u8; header.key_len as usize];
        file.read_exact(&mut key_bytes).await.map_err(StorageError::Io)?;
        let key = String::from_utf8(key_bytes)
            .map_err(|e| StorageError::InvalidData(format!("Invalid key encoding: {}", e)))?;

        // Read data
        let mut data = vec![0u8; header.blob_len as usize];
        file.read_exact(&mut data).await.map_err(StorageError::Io)?;

        Ok((header, key, data))
    }

    /// Opens a streaming reader for a blob's data section.
    ///
    /// Returns `(BlobHeader, key, data_reader)` where `data_reader` is a
    /// bounded `AsyncRead` that yields exactly `header.blob_len` bytes
    /// starting from the data section of the blob. No allocation proportional
    /// to blob size is performed.
    ///
    /// For range reads, the caller can further seek/take on the returned reader.
    pub async fn open_blob_stream(
        &self,
        volume_id: u32,
        offset: u64,
    ) -> Result<(BlobHeader, String, Take<File>), StorageError> {
        let (mut file, offset) = self.open_location(volume_id, offset).await?;

        file.seek(std::io::SeekFrom::Start(offset)).await.map_err(StorageError::Io)?;

        // Read header (max 1KB)
        let mut header_buffer = vec![0u8; 1024];
        let bytes_read = file.read(&mut header_buffer).await.map_err(StorageError::Io)?;
        header_buffer.truncate(bytes_read);

        let header: BlobHeader = bincode::deserialize(&header_buffer)
            .map_err(|e| StorageError::Serialization(e.to_string()))?;

        let actual_header_size = bincode::serialized_size(&header)
            .map_err(|e| StorageError::Serialization(e.to_string()))?
            as u64;

        // Seek past header
        file.seek(std::io::SeekFrom::Start(offset + actual_header_size))
            .await
            .map_err(StorageError::Io)?;

        // Read key
        let mut key_bytes = vec![0u8; header.key_len as usize];
        file.read_exact(&mut key_bytes).await.map_err(StorageError::Io)?;
        let key = String::from_utf8(key_bytes)
            .map_err(|e| StorageError::InvalidData(format!("Invalid key encoding: {}", e)))?;

        // Return a bounded reader over exactly the data section
        let data_reader = file.take(header.blob_len);

        Ok((header, key, data_reader))
    }

    /// Opens a streaming reader for a range within a blob's data.
    ///
    /// Seeks directly to `data_offset + range_start` and returns a reader
    /// bounded to `range_len` bytes. Memory usage is O(1) regardless of
    /// object size.
    pub async fn open_blob_range_stream(
        &self,
        volume_id: u32,
        offset: u64,
        range_start: u64,
        range_len: u64,
    ) -> Result<(BlobHeader, Take<File>), StorageError> {
        let (mut file, offset) = self.open_location(volume_id, offset).await?;

        file.seek(std::io::SeekFrom::Start(offset)).await.map_err(StorageError::Io)?;

        // Read header
        let mut header_buffer = vec![0u8; 1024];
        let bytes_read = file.read(&mut header_buffer).await.map_err(StorageError::Io)?;
        header_buffer.truncate(bytes_read);

        let header: BlobHeader = bincode::deserialize(&header_buffer)
            .map_err(|e| StorageError::Serialization(e.to_string()))?;

        let actual_header_size = bincode::serialized_size(&header)
            .map_err(|e| StorageError::Serialization(e.to_string()))?
            as u64;

        // Seek to: blob_start + header + key + range_start
        let data_start = offset + actual_header_size + header.key_len as u64;
        file.seek(std::io::SeekFrom::Start(data_start + range_start))
            .await
            .map_err(StorageError::Io)?;

        let data_reader = file.take(range_len);

        Ok((header, data_reader))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::BlobHeaderFlags;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_volume_writer_write_and_read() {
        let temp_dir = TempDir::new().unwrap();
        let volumes_dir = temp_dir.path();

        // Create writer
        let mut writer = VolumeWriter::new(volumes_dir, 1024 * 1024).await.unwrap();

        // Write a blob
        let key = "test";
        let data = b"hello world";
        let header = BlobHeader {
            crc: 12345,
            timestamp: 1000000,
            key_len: key.len() as u32,
            blob_len: data.len() as u64,
            flags: BlobHeaderFlags::default(),
        };

        let (volume_id, offset) = writer.write_blob(&header, key, data).await.unwrap();
        assert_eq!(volume_id, 0);
        assert_eq!(offset, 0);

        // Sync to ensure data is written
        writer.sync().await.unwrap();

        // Read it back
        let reader = VolumeReader::new(volumes_dir);
        let (read_header, read_key, read_data) = reader.read_blob(volume_id, offset).await.unwrap();

        assert_eq!(read_header.crc, header.crc);
        assert_eq!(read_header.key_len, header.key_len);
        assert_eq!(read_header.blob_len, header.blob_len);
        assert_eq!(read_key, key);
        assert_eq!(read_data, data);
    }

    #[tokio::test]
    async fn test_volume_writer_rotation() {
        let temp_dir = TempDir::new().unwrap();
        let volumes_dir = temp_dir.path();

        // Create writer with small max size to force rotation
        // Use a very small size (50 bytes) to ensure rotation happens
        let mut writer = VolumeWriter::new(volumes_dir, 50).await.unwrap();

        // Write first blob
        let data1 = b"data1data1";
        let header1 = BlobHeader {
            crc: 1,
            timestamp: 1000,
            key_len: 3,
            blob_len: data1.len() as u64,
            flags: BlobHeaderFlags::default(),
        };
        let (vol1, _) = writer.write_blob(&header1, "key", data1).await.unwrap();
        assert_eq!(vol1, 0);

        // Write second blob that should trigger rotation
        let data2 = b"data2data2";
        let header2 = BlobHeader {
            crc: 2,
            timestamp: 2000,
            key_len: 3,
            blob_len: data2.len() as u64,
            flags: BlobHeaderFlags::default(),
        };
        let (vol2, _) = writer.write_blob(&header2, "key", data2).await.unwrap();
        assert_eq!(vol2, 1); // Should be in new volume

        assert_eq!(writer.current_volume_id(), 1);
    }

    fn header_for(key: &str, data: &[u8]) -> BlobHeader {
        BlobHeader::new(key.len() as u32, data.len() as u64, crc32fast::hash(data))
    }

    /// Writes `count` blobs and reads each back from the location the writer
    /// reported for it.
    async fn assert_later_writes_read_back(writer: &mut VolumeWriter, dir: &Path, count: usize) {
        let reader = VolumeReader::new(dir);
        for index in 0..count {
            let key = format!("after-{index}");
            let data: Vec<u8> = (0..4096u32).map(|i| (i * 7 + index as u32) as u8).collect();
            let (volume_id, offset) =
                writer.write_blob(&header_for(&key, &data), &key, &data).await.unwrap();
            let (_, read_key, read_data) = reader.read_blob(volume_id, offset).await.unwrap();
            assert_eq!(
                read_key, key,
                "blob {index} is not where the writer said it put it"
            );
            assert_eq!(read_data, data);
        }

        // The volume is still one blob after another up to its end, which is
        // what recovery from volumes and the compactor walk: nothing of the
        // dropped write is left between the blobs.
        let volume = std::fs::read(dir.join("volume_000000.dat")).unwrap();
        let mut position = 0usize;
        let mut keys = Vec::new();
        while position < volume.len() {
            let header: BlobHeader = bincode::deserialize(&volume[position..]).unwrap();
            let header_len = header.serialized_size().unwrap();
            let key_start = position + header_len;
            let key_end = key_start + header.key_len as usize;
            keys.push(String::from_utf8(volume[key_start..key_end].to_vec()).unwrap());
            position = key_end + header.blob_len as usize;
        }
        assert_eq!(
            position,
            volume.len(),
            "the last blob must end where the volume ends"
        );
        let expected: Vec<String> = (0..count).map(|index| format!("after-{index}")).collect();
        assert_eq!(keys[keys.len() - count..], expected[..]);
        assert!(
            keys.iter().all(|key| key != "stalled"),
            "the dropped upload is still in the volume: {keys:?}"
        );
    }

    /// A write whose caller goes away is a write dropped at an await: an RPC
    /// whose client hung up, an HTTP request whose client timed out. What it
    /// already handed to the file lands there, and the blobs written after it
    /// must still be found at the offsets the writer reports for them.
    #[tokio::test]
    async fn a_write_dropped_midway_does_not_move_later_blobs_away_from_their_offsets() {
        use futures::FutureExt;

        let temp_dir = TempDir::new().unwrap();
        let mut writer = VolumeWriter::new(temp_dir.path(), 64 * 1024 * 1024).await.unwrap();
        let key = "dropped";
        let data = vec![0xE2u8; 256 * 1024];

        let mut dropped = false;
        for _ in 0..100 {
            // Polled once and dropped when it is not finished by then.
            if writer.write_blob(&header_for(key, &data), key, &data).now_or_never().is_none() {
                dropped = true;
                break;
            }
        }
        assert!(dropped, "no write stayed pending long enough to be dropped");

        assert_later_writes_read_back(&mut writer, temp_dir.path(), 3).await;
    }

    /// A source that yields some bytes and then never finishes, the way a
    /// client that stalls mid-upload does.
    struct StallingReader {
        remaining: usize,
    }

    impl AsyncRead for StallingReader {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.remaining == 0 {
                return std::task::Poll::Pending;
            }
            let n = self.remaining.min(buf.remaining());
            buf.initialize_unfilled_to(n).fill(0xE2);
            buf.advance(n);
            self.remaining -= n;
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn a_streaming_write_dropped_midway_does_not_move_later_blobs_away_from_their_offsets() {
        let temp_dir = TempDir::new().unwrap();
        let mut writer = VolumeWriter::new(temp_dir.path(), 64 * 1024 * 1024).await.unwrap();

        // Runs until the source stalls with part of the body written, and is
        // dropped there.
        let source = StallingReader { remaining: 300_000 };
        let stalled = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            writer.write_blob_streaming("stalled", 1024 * 1024, source, 64 * 1024),
        )
        .await;
        assert!(stalled.is_err(), "a stalled upload must not complete");

        assert_later_writes_read_back(&mut writer, temp_dir.path(), 3).await;
    }

    #[tokio::test]
    async fn test_volume_reader_nonexistent_volume() {
        let temp_dir = TempDir::new().unwrap();
        let volumes_dir = temp_dir.path();

        let reader = VolumeReader::new(volumes_dir);
        let result = reader.read_blob(999, 0).await;

        assert!(result.is_err());
        match result.unwrap_err() {
            StorageError::VolumeNotFound { volume_id } => assert_eq!(volume_id, 999),
            _ => panic!("Expected VolumeNotFound error"),
        }
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    use crate::storage::capacity::{CapacityError, CapacitySource, DiskCapacity};
    use crate::storage::disk_guard::{DiskGuard, DiskGuardConfig, WriteKind, REFRESH_WRITE_BYTES};
    use crate::storage::write_admission::WriteAdmission;
    use std::sync::Arc;
    use std::time::Duration;
    struct Source {
        total: u64,
        free: u64,
    }
    impl CapacitySource for Source {
        fn measure(&self) -> Result<DiskCapacity, CapacityError> {
            Ok(DiskCapacity {
                total_bytes: self.total,
                available_bytes: self.free,
            })
        }
    }
    async fn policy(total: u64, free: u64, reserve: u64) -> (WriteAdmission, Arc<DiskGuard>) {
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.6, 0.0, reserve, Duration::from_secs(1)).unwrap(),
                Arc::new(Source { total, free }),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        (WriteAdmission::enabled(guard.clone()), guard)
    }
    #[tokio::test]
    async fn admission_unknown_stream_refuses_before_the_next_write_and_rolls_back_the_tail() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = VolumeWriter::new(dir.path(), 1024 * 1024).await.unwrap();
        let (policy, guard) = policy(1000, 900, 100).await;
        let mut permit =
            policy.begin(WriteKind::ClientData, blob_bytes("part", 0).unwrap(), 0).unwrap();
        let error = writer
            .write_blob_streaming_admitted(
                "part",
                None,
                std::io::Cursor::new(vec![1; 2000]),
                128,
                u64::MAX,
                permit.volume.take(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, StorageError::InsufficientSpace { .. }),
            "{error}"
        );
        assert_eq!(
            std::fs::metadata(&writer.current_volume_path).unwrap().len(),
            0
        );
        assert!(!writer.unfinished_write);
        assert_eq!(guard.snapshot().reserved_bytes, 0);
        let (volume, offset) = writer
            .write_blob(
                &BlobHeader::new(4, 3, crc32fast::hash(b"new")),
                "next",
                b"new",
            )
            .await
            .unwrap();
        assert_eq!(offset, 0);
        assert_eq!(
            VolumeReader::new(dir.path()).read_blob(volume, offset).await.unwrap().2,
            b"new"
        );
    }
    struct Stalled {
        cursor: std::io::Cursor<Vec<u8>>,
        entered: Arc<tokio::sync::Notify>,
    }
    impl AsyncRead for Stalled {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.cursor.position() == self.cursor.get_ref().len() as u64 {
                self.entered.notify_one();
                std::task::Poll::Pending
            } else {
                std::pin::Pin::new(&mut self.cursor).poll_read(cx, buf)
            }
        }
    }
    #[tokio::test]
    async fn admission_cancelled_stream_stays_owned_until_successful_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let writer = Arc::new(tokio::sync::Mutex::new(
            VolumeWriter::new(dir.path(), 1024 * 1024).await.unwrap(),
        ));
        let (policy, guard) = policy(1000, 900, 100).await;
        let mut permit =
            policy.begin(WriteKind::ClientData, blob_bytes("part", 0).unwrap(), 0).unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let task = tokio::spawn({
            let writer = writer.clone();
            let entered = entered.clone();
            async move {
                writer
                    .lock()
                    .await
                    .write_blob_streaming_admitted(
                        "part",
                        None,
                        Stalled {
                            cursor: std::io::Cursor::new(vec![1; 256]),
                            entered,
                        },
                        128,
                        u64::MAX,
                        permit.volume.take(),
                    )
                    .await
            }
        });
        entered.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let reserved = guard.snapshot().reserved_bytes;
        assert!(reserved >= 256);
        guard.refresh().await.unwrap();
        assert_eq!(guard.snapshot().reserved_bytes, reserved);
        let mut writer = writer.lock().await;
        let mut original = writer.current_file.take().unwrap();
        original.flush().await.unwrap();
        writer.current_file =
            Some(OpenOptions::new().read(true).open(&writer.current_volume_path).await.unwrap());
        assert!(writer.prepare_write().await.is_err());
        assert!(writer.unfinished_write);
        assert_eq!(guard.snapshot().reserved_bytes, reserved);
        writer.current_file = Some(original);
        writer.prepare_write().await.unwrap();
        assert_eq!(guard.snapshot().reserved_bytes, 0);
        assert_eq!(
            std::fs::metadata(&writer.current_volume_path).unwrap().len(),
            0
        );
    }
    #[tokio::test]
    async fn admission_counts_actual_stream_writes_once_and_not_the_metadata_estimate() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = VolumeWriter::new(dir.path(), 128 * 1024 * 1024).await.unwrap();
        let (policy, guard) = policy(512 * 1024 * 1024, 400 * 1024 * 1024, 100 * 1024 * 1024).await;
        let payload = REFRESH_WRITE_BYTES + 1024;
        let mut permit = policy
            .begin(
                WriteKind::ClientData,
                blob_bytes("part", payload).unwrap(),
                REFRESH_WRITE_BYTES,
            )
            .unwrap();
        writer
            .write_blob_streaming_admitted(
                "part",
                Some(payload),
                std::io::Cursor::new(vec![1; payload as usize]),
                1024 * 1024,
                u64::MAX,
                permit.volume.take(),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), guard.refresh_requested())
            .await
            .unwrap();
        let mut metadata = permit.metadata.take().unwrap();
        metadata.start();
        metadata.complete();
        assert!(tokio::time::timeout(Duration::ZERO, guard.refresh_requested()).await.is_err());
    }
    #[tokio::test]
    async fn admission_length_mismatch_never_leaves_excess_bytes_or_changes_the_next_offset() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = VolumeWriter::new(dir.path(), 1024).await.unwrap();
        for (expected, actual) in [(0, 1), (10, 9), (10, 11)] {
            assert!(matches!(
                writer
                    .write_blob_streaming(
                        "part",
                        expected,
                        std::io::Cursor::new(vec![1; actual]),
                        4
                    )
                    .await,
                Err(StorageError::InvalidData(_))
            ));
            assert_eq!(
                std::fs::metadata(&writer.current_volume_path).unwrap().len(),
                0
            );
        }
        assert_eq!(
            writer.write_blob_streaming("part", 0, tokio::io::empty(), 4).await.unwrap().1,
            0
        );
    }
}

#[cfg(test)]
mod sealing_tests {
    use super::*;
    use crate::storage::capacity::{CapacityError, CapacitySource, DiskCapacity};
    use crate::storage::disk_guard::WriteKind;
    use crate::storage::disk_guard::{DiskGuard, DiskGuardConfig};
    use crate::storage::index_health::IndexWriteState;
    use crate::storage::write_admission::{CompactionBudget, WriteAdmission};
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    fn header(key: &str, data: &[u8]) -> BlobHeader {
        BlobHeader::new(key.len() as u32, data.len() as u64, crc32fast::hash(data))
    }

    #[tokio::test]
    async fn a_restarted_writer_never_appends_to_a_volume_it_finds() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = VolumeWriter::new(dir.path(), 1 << 20).await.unwrap();
        writer.write_blob(&header("a", b"first"), "a", b"first").await.unwrap();
        drop(writer);
        let before = std::fs::metadata(dir.path().join("volume_000000.dat")).unwrap().len();

        let mut writer = VolumeWriter::new(dir.path(), 1 << 20).await.unwrap();
        assert_eq!(writer.current_volume_id(), 1);
        assert!(
            !dir.path().join("volume_000001.dat").exists(),
            "the next volume is created at its first write"
        );
        assert_eq!(writer.seal().await.unwrap(), None, "nothing to seal yet");
        let (volume, offset) =
            writer.write_blob(&header("b", b"second"), "b", b"second").await.unwrap();
        assert_eq!((volume, offset), (1, 0));
        assert_eq!(
            std::fs::metadata(dir.path().join("volume_000000.dat")).unwrap().len(),
            before,
            "the found volume is sealed"
        );
    }

    #[tokio::test]
    async fn sealing_the_active_volume_moves_later_writes_to_a_new_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = VolumeWriter::new(dir.path(), 1 << 20).await.unwrap();
        writer.write_blob(&header("a", b"one"), "a", b"one").await.unwrap();
        assert_eq!(writer.seal().await.unwrap(), Some(0));
        assert_eq!(writer.current_volume_id(), 1);
        let (volume, _) = writer.write_blob(&header("b", b"two"), "b", b"two").await.unwrap();
        assert_eq!(volume, 1);
        let reader = VolumeReader::new(dir.path());
        assert_eq!(reader.read_blob(0, 0).await.unwrap().2, b"one");
    }

    struct Source;
    impl CapacitySource for Source {
        fn measure(&self) -> Result<DiskCapacity, CapacityError> {
            Ok(DiskCapacity {
                total_bytes: 100_000,
                available_bytes: 50_000,
            })
        }
    }

    #[tokio::test]
    async fn a_budgeted_copy_takes_its_share_and_refuses_beyond_it() {
        let dir = tempfile::tempdir().unwrap();
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.7, 0.0, 1_000, Duration::from_secs(1)).unwrap(),
                Arc::new(Source),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        let index = Arc::new(IndexWriteState::new());
        let data = vec![5u8; 100];
        let one = blob_bytes("k", 100).unwrap();
        let mut budget = CompactionBudget::admit(Some(&guard), index.clone(), one, 10).unwrap();
        let mut writer = VolumeWriter::new(dir.path(), 1 << 20).await.unwrap();
        writer
            .write_blob_budgeted(&header("k", &data), "k", &data, &mut budget)
            .await
            .unwrap();
        assert_eq!(budget.volume_bytes(), 0);
        assert!(matches!(
            writer.write_blob_budgeted(&header("k", &data), "k", &data, &mut budget).await,
            Err(StorageError::InsufficientSpace { .. })
        ));
        // The admitted total stays charged until a later sample.
        assert_eq!(guard.snapshot().reserved_bytes, u128::from(one + 10));
        index.mark_poisoned();
        assert!(matches!(
            CompactionBudget::admit(Some(&guard), index, 1, 1),
            Err(StorageError::IndexPoisoned)
        ));
    }

    #[tokio::test]
    async fn a_stream_stops_at_the_next_portion_once_the_index_is_poisoned() {
        let dir = tempfile::tempdir().unwrap();
        let guard = Arc::new(
            DiskGuard::new(
                DiskGuardConfig::new(0.7, 0.0, 1_000, Duration::from_secs(1)).unwrap(),
                Arc::new(Source),
            )
            .unwrap(),
        );
        guard.refresh().await.unwrap();
        let index = Arc::new(IndexWriteState::new());
        let admission = WriteAdmission::enabled(guard).with_index_state(index.clone());
        let mut permit = admission.begin(WriteKind::ClientData, 4096, 0).unwrap();
        let mut writer = VolumeWriter::new(dir.path(), 1 << 20).await.unwrap();
        let (mut tx, rx) = tokio::io::duplex(64);
        let write = async {
            writer
                .write_blob_streaming_admitted(
                    "s",
                    Some(2048),
                    rx,
                    16,
                    u64::MAX,
                    permit.volume.take(),
                )
                .await
        };
        let feed = async {
            use tokio::io::AsyncWriteExt;
            tx.write_all(&[1u8; 32]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            index.mark_poisoned();
            let _ = tx.write_all(&[1u8; 64]).await;
            drop(tx);
        };
        let (result, ()) = tokio::join!(write, feed);
        assert!(
            matches!(result, Err(StorageError::IndexPoisoned)),
            "{result:?}"
        );
        // The tail was cut off: the next blob starts at offset 0.
        index.check().unwrap_err();
        let mut fresh = VolumeWriter::new(dir.path(), 1 << 20).await.unwrap();
        assert_eq!(fresh.current_volume_id(), 1);
        assert_eq!(
            std::fs::metadata(dir.path().join("volume_000000.dat")).unwrap().len(),
            0
        );
        fresh.seal().await.unwrap();
    }

    #[tokio::test]
    async fn a_reader_follows_a_moved_blob_and_refuses_one_never_moved() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = VolumeWriter::new(dir.path(), 1 << 20).await.unwrap();
        writer.write_blob(&header("a", b"kept"), "a", b"kept").await.unwrap();
        writer.seal().await.unwrap();
        let (volume, offset) =
            writer.write_blob(&header("a", b"kept"), "a", b"kept").await.unwrap();
        writer.sync().await.unwrap();
        std::fs::remove_file(dir.path().join("volume_000000.dat")).unwrap();
        let table = Arc::new(RelocationTable::new());
        table.retire(0, HashMap::from([(0, (volume, offset))]), Instant::now());
        let reader = VolumeReader::with_relocations(dir.path(), table);
        assert_eq!(reader.read_blob(0, 0).await.unwrap().2, b"kept");
        assert!(matches!(
            reader.read_blob(0, 99).await,
            Err(StorageError::VolumeRetired {
                volume_id: 0,
                offset: 99
            })
        ));
    }
}
