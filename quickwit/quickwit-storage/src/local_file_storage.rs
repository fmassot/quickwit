// Copyright 2021-Present Datadog, Inc.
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

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::{ErrorKind, SeekFrom};
use std::ops::Range;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt;
use futures::future::{BoxFuture, FutureExt};
use quick_cache::sync::Cache as QuickCache;
use quickwit_common::ignore_error_kind;
use quickwit_common::uri::Uri;
use quickwit_config::StorageBackend;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tracing::warn;

use crate::metrics::object_storage_get_slice_in_flight_guards;
use crate::storage::SendableAsync;
use crate::{
    BulkDeleteError, DebouncedStorage, DeleteFailure, OwnedBytes, Storage, StorageError,
    StorageErrorKind, StorageFactory, StorageResolverError, StorageResult,
};

/// Maximum number of open read-only file descriptors retained per [`LocalFileStorage`] instance
/// for positional slice reads (`pread`).
const RANDOM_ACCESS_FD_CACHE_CAPACITY: usize = 512;

/// File system compatible storage implementation.
///
/// # Hidden Contract
/// Positional slice reads (`get_slice` / `get_slice_into`) cache open read-only file descriptors
/// on Unix and assume target objects (such as immutable `.split` bundles) are not modified in place
/// outside this [`LocalFileStorage`] instance. Mutations going through `put`, `delete`,
/// `bulk_delete`, `move_into`, and `move_out` explicitly evict affected paths from the cache.
#[derive(Clone)]
pub struct LocalFileStorage {
    uri: Uri,
    root: PathBuf,
    random_access_files: Arc<QuickCache<PathBuf, Arc<std::fs::File>>>,
}

impl fmt::Debug for LocalFileStorage {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("LocalFileStorage")
            .field("root", &self.root.display())
            .finish()
    }
}

impl LocalFileStorage {
    fn full_path(&self, relative_path: &Path) -> crate::StorageResult<PathBuf> {
        ensure_valid_relative_path(relative_path)?;
        Ok(self.root.join(relative_path))
    }

    /// Creates a local file storage instance given a URI.
    pub fn from_uri(uri: &Uri) -> Result<Self, StorageResolverError> {
        uri.filepath()
            .map(|root| Self {
                uri: uri.clone(),
                root: root.to_path_buf(),
                random_access_files: Arc::new(QuickCache::new(RANDOM_ACCESS_FD_CACHE_CAPACITY)),
            })
            .ok_or_else(|| {
                let message = format!("URI `{uri}` is not a valid file URI");
                StorageResolverError::InvalidUri(message)
            })
    }

    /// Moves a file from a source to a destination.
    /// from here is an external path, and to is an internal path.
    pub async fn move_into(&self, from_external: &Path, to: &Path) -> crate::StorageResult<()> {
        let to_full_path = self.full_path(to)?;
        tokio::fs::rename(from_external, &to_full_path).await?;
        self.random_access_files.remove(&to_full_path);
        Ok(())
    }

    /// Moves a file from a source to a destination.
    /// from here is an internal path, and to is an external path.
    pub async fn move_out(&self, from_internal: &Path, to: &Path) -> crate::StorageResult<()> {
        let from_full_path = self.full_path(from_internal)?;
        tokio::fs::rename(&from_full_path, to).await?;
        self.random_access_files.remove(&from_full_path);
        Ok(())
    }

    async fn delete_single_file(&self, relative_path: &Path) -> StorageResult<()> {
        let full_path = self.full_path(relative_path)?;
        self.random_access_files.remove(&full_path);
        ignore_error_kind!(
            ErrorKind::NotFound,
            tokio::fs::remove_file(&full_path).await
        )?;
        self.random_access_files.remove(&full_path);
        Ok(())
    }
}

/// Ensure that the path given does not include any ".." for security reasons.
///
/// In order to reduce the attack surface, we want to make sure the `FileStorage`
/// only access/delete files that are children of its root_directory.
fn ensure_valid_relative_path(path: &Path) -> StorageResult<()> {
    for component in path.components() {
        match component {
            Component::RootDir | Component::ParentDir | Component::Prefix(_) => {
                // We forbid `Path` components that are breaking the assumption that
                // root.join(path) is a child of root (if we omit fs links).
                return Err(StorageErrorKind::Unauthorized.with_error(anyhow::anyhow!(
                    "path `{}` is forbidden. only simple relative path are allowed",
                    path.display()
                )));
            }
            Component::CurDir | Component::Normal(_) => {
                // we accept `./` and subdir/
            }
        }
    }
    Ok(())
}

/// Delete empty directories starting from `{root}/{path}` directory and stopping at `{root}`
/// directory. Note that the `{root}` directory is not deleted.
fn delete_all_dirs_if_empty<'a>(
    root: &'a Path,
    path: &'a Path,
) -> BoxFuture<'a, std::io::Result<()>> {
    async move {
        let full_path = root.join(path);
        let path_entries_result = full_path.read_dir();
        if let Err(err) = &path_entries_result {
            // Ignore `ErrorKind::NotFound` as this could be deleted by another concurrent task.
            if err.kind() == ErrorKind::NotFound {
                return Ok(());
            }
        }

        let is_not_empty = path_entries_result?.next().is_some();
        if is_not_empty {
            return Ok(());
        }

        let delete_result = tokio::fs::remove_dir(full_path).await;
        if let Err(err) = &delete_result {
            // Ignore `ErrorKind::NotFound` as this could be deleted by another concurrent task.
            if err.kind() == ErrorKind::NotFound {
                return Ok(());
            }
            delete_result?;
        }

        match &path.parent() {
            Some(path) => {
                if path == &Path::new("") || path == &Path::new(".") {
                    return Ok(());
                }
                delete_all_dirs_if_empty(root, path).await?;
            }
            _ => return Ok(()),
        }

        Ok(())
    }
    .boxed()
}

/// Maximum byte gap bridged into a single `pread` window during
/// [`LocalFileStorage::get_multi_slices`].
///
/// Bridging up to two 4 KiB OS pages avoids issuing separate syscalls for page-adjacent postings,
/// dictionary, or columnar blocks while skipping larger gaps that remote object-storage coalescing
/// (`4 MiB`) would otherwise read from disk and discard.
const LOCAL_MULTI_SLICE_MAX_GAP_BYTES: usize = 8 * 1024;

/// Maximum coalesced `pread` window size when merging nearby ranges in
/// [`LocalFileStorage::get_multi_slices`].
const LOCAL_MULTI_SLICE_MAX_WINDOW_BYTES: usize = 512 * 1024;

/// Advises the Linux page cache not to perform speculative 128 KiB sequential readahead beyond
/// the exact byte range requested by positional slice reads (`pread`).
///
/// Linux's `filemap_read` still submits a single contiguous multi-page read covering the full
/// `destination.len()` passed to `pread`, while avoiding up to 32x read amplification on small
/// dictionary, postings, and selective fast-field block reads.
#[cfg(target_os = "linux")]
fn advise_random_access(file: &std::fs::File) {
    use std::os::fd::AsRawFd;

    const POSIX_FADV_RANDOM: std::ffi::c_int = 1;
    unsafe extern "C" {
        fn posix_fadvise64(
            fd: std::ffi::c_int,
            offset: i64,
            len: i64,
            advice: std::ffi::c_int,
        ) -> std::ffi::c_int;
    }
    // Best-effort hint: non-regular files or filesystems rejecting `fadvise` still read normally.
    let _ = unsafe { posix_fadvise64(file.as_raw_fd(), 0, 0, POSIX_FADV_RANDOM) };
}

#[cfg(all(unix, not(target_os = "linux")))]
fn advise_random_access(_file: &std::fs::File) {}

#[cfg(unix)]
fn open_random_access_file(
    cache: &QuickCache<PathBuf, Arc<std::fs::File>>,
    full_path: &Path,
) -> std::io::Result<Arc<std::fs::File>> {
    if let Some(cached_file) = cache.get(full_path) {
        return Ok(cached_file);
    }
    // Open outside the cache shard lock so a slow metadata fault on one file never stalls reads
    // on unrelated splits.
    let file = std::fs::File::open(full_path)?;
    advise_random_access(&file);
    let shared_file = Arc::new(file);
    cache.insert(full_path.to_path_buf(), shared_file.clone());
    Ok(shared_file)
}

/// Reads `destination.len()` bytes starting at `start_offset` from `full_path` using a cached
/// read-only file descriptor and positional `pread` on Unix (or an unshared descriptor with
/// `seek` + `read_exact` on non-Unix platforms).
fn read_exact_positional(
    random_access_files: &QuickCache<PathBuf, Arc<std::fs::File>>,
    full_path: &Path,
    start_offset: u64,
    destination: &mut [u8],
) -> std::io::Result<()> {
    let _in_flight_guards = object_storage_get_slice_in_flight_guards(destination.len());
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        let file = open_random_access_file(random_access_files, full_path)?;
        file.read_exact_at(destination, start_offset)?;
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek};
        let _ = random_access_files;
        let mut file = std::fs::File::open(full_path)?;
        file.seek(SeekFrom::Start(start_offset))?;
        file.read_exact(destination)?;
    }
    Ok(())
}

/// Maximum byte range eagerly read into memory when opening a local file stream so small term
/// dictionary and postings streams finish in a single `spawn_blocking` call without leaving an
/// open file descriptor.
const EAGER_LOCAL_STREAM_MAX_BYTES: usize = 256 * 1024;

/// Read buffer capacity for large local file streams so callers wrapping the stream in a small
/// `BufReader` still issue 1 MiB filesystem reads instead of 8 KiB `spawn_blocking` hops.
const LARGE_LOCAL_STREAM_BUFFER_BYTES: usize = 1024 * 1024;

/// Reads up to `max_bytes` starting at `start_offset`, stopping cleanly at EOF if the file ends
/// before `start_offset + max_bytes` (matching `File::take` stream semantics).
fn read_up_to_from_file_offset(
    file: &mut std::fs::File,
    start_offset: u64,
    max_bytes: usize,
) -> std::io::Result<Vec<u8>> {
    let mut buffer = vec![0u8; max_bytes];
    let mut total_read = 0usize;
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        while total_read < max_bytes {
            match file.read_at(&mut buffer[total_read..], start_offset + total_read as u64) {
                Ok(0) => break,
                Ok(num_read) => total_read += num_read,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek};
        file.seek(SeekFrom::Start(start_offset))?;
        while total_read < max_bytes {
            match file.read(&mut buffer[total_read..]) {
                Ok(0) => break,
                Ok(num_read) => total_read += num_read,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
    }
    buffer.truncate(total_read);
    Ok(buffer)
}

#[cfg(unix)]
fn read_window_at_unix(
    file: &std::fs::File,
    start_offset: u64,
    window_len: usize,
) -> std::io::Result<OwnedBytes> {
    use std::os::unix::fs::FileExt;

    let _in_flight_guards = object_storage_get_slice_in_flight_guards(window_len);
    let mut window_buf: Vec<u8> = Vec::with_capacity(window_len);
    // SAFETY: `read_exact_at` initializes all `window_len` bytes or returns an error before
    // `window_buf` is wrapped in `OwnedBytes`.
    #[allow(clippy::uninit_vec)]
    unsafe {
        window_buf.set_len(window_len);
    }
    file.read_exact_at(&mut window_buf, start_offset)?;
    Ok(OwnedBytes::new(window_buf))
}

#[cfg(not(unix))]
fn read_window_at_non_unix(
    file: &mut std::fs::File,
    start_offset: u64,
    window_len: usize,
) -> std::io::Result<OwnedBytes> {
    use std::io::{Read, Seek};

    let _in_flight_guards = object_storage_get_slice_in_flight_guards(window_len);
    let mut window_buf: Vec<u8> = Vec::with_capacity(window_len);
    #[allow(clippy::uninit_vec)]
    unsafe {
        window_buf.set_len(window_len);
    }
    file.seek(SeekFrom::Start(start_offset))?;
    file.read_exact(&mut window_buf)?;
    Ok(OwnedBytes::new(window_buf))
}

fn read_multi_slices_blocking(
    random_access_files: &QuickCache<PathBuf, Arc<std::fs::File>>,
    full_path: &Path,
    ranges: &[Range<usize>],
) -> std::io::Result<Vec<OwnedBytes>> {
    if ranges.iter().all(Range::is_empty) {
        return Ok(vec![OwnedBytes::empty(); ranges.len()]);
    }
    #[cfg(unix)]
    let file = open_random_access_file(random_access_files, full_path)?;
    #[cfg(not(unix))]
    let mut file = {
        let _ = random_access_files;
        std::fs::File::open(full_path)?
    };

    let mut output: Vec<OwnedBytes> = vec![OwnedBytes::empty(); ranges.len()];
    let mut cursor = 0usize;
    while cursor < ranges.len() {
        if ranges[cursor].is_empty() {
            cursor += 1;
            continue;
        }
        let window_start = ranges[cursor].start;
        let mut window_end = ranges[cursor].end;
        let group_start = cursor;
        cursor += 1;

        while cursor < ranges.len() {
            let candidate = &ranges[cursor];
            if candidate.is_empty() {
                cursor += 1;
                continue;
            }
            if candidate.start >= window_start && candidate.end <= window_end {
                cursor += 1;
                continue;
            }
            if let Some(gap) = candidate.start.checked_sub(window_end)
                && gap <= LOCAL_MULTI_SLICE_MAX_GAP_BYTES
                && candidate.end - window_start <= LOCAL_MULTI_SLICE_MAX_WINDOW_BYTES
            {
                window_end = candidate.end;
                cursor += 1;
                continue;
            }
            break;
        }

        #[cfg(unix)]
        let window_bytes =
            read_window_at_unix(&file, window_start as u64, window_end - window_start)?;
        #[cfg(not(unix))]
        let window_bytes =
            read_window_at_non_unix(&mut file, window_start as u64, window_end - window_start)?;

        for (slot, req_range) in output[group_start..cursor]
            .iter_mut()
            .zip(&ranges[group_start..cursor])
        {
            if !req_range.is_empty() {
                *slot = window_bytes
                    .slice((req_range.start - window_start)..(req_range.end - window_start));
            }
        }
    }
    Ok(output)
}
#[async_trait]
impl Storage for LocalFileStorage {
    async fn check_connectivity(&self) -> anyhow::Result<()> {
        if !self.root.try_exists()? {
            // By creating directories, we check if we have the right permissions.
            tokio::fs::create_dir_all(&self.root).await?
        }
        Ok(())
    }

    #[tracing::instrument(name = "storage.local_file.put", level = "debug", skip(self, payload), fields(payload_len = payload.len()))]
    async fn put(
        &self,
        path: &Path,
        payload: Box<dyn crate::PutPayload>,
    ) -> crate::StorageResult<()> {
        let full_path = self.full_path(path)?;
        let parent_dir = full_path.parent().ok_or_else(|| {
            let err = anyhow::anyhow!("no parent directory for {full_path:?}");
            StorageErrorKind::Internal.with_error(err)
        })?;

        tokio::fs::create_dir_all(parent_dir).await?;
        let mut reader = payload.byte_stream().await?.into_async_read();
        let named_temp_file = tempfile::NamedTempFile::new_in(parent_dir)?;
        let (temp_std_file, temp_filepath) = named_temp_file.into_parts();
        let mut temp_tokio_file = tokio::fs::File::from_std(temp_std_file);
        tokio::io::copy(&mut reader, &mut temp_tokio_file).await?;
        temp_tokio_file.flush().await?;
        temp_tokio_file.sync_data().await?;
        temp_filepath
            .persist(&full_path)
            .map_err(|err| StorageErrorKind::Io.with_error(err))?;
        self.random_access_files.remove(&full_path);
        // We also need to sync the parent directory to ensure it
        // the file move has been persisted on all file systems.
        tokio::fs::File::open(parent_dir).await?.sync_data().await?;
        Ok(())
    }

    #[tracing::instrument(
        name = "storage.local_file.copy_to",
        level = "debug",
        skip(self, output)
    )]
    async fn copy_to(&self, path: &Path, output: &mut dyn SendableAsync) -> StorageResult<()> {
        let full_path = self.full_path(path)?;
        let mut file = tokio::fs::File::open(&full_path).await?;
        tokio::io::copy(&mut file, output).await?;
        Ok(())
    }

    #[tracing::instrument(name = "storage.local_file.get_slice", skip(self), level = "debug")]
    async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
        if range.is_empty() {
            return Ok(OwnedBytes::empty());
        }
        let full_path = self.full_path(path)?;
        let random_access_files = self.random_access_files.clone();
        tokio::task::spawn_blocking(move || {
            let mut content_bytes: Vec<u8> = Vec::with_capacity(range.len());
            // SAFETY: `read_exact_positional` initializes all `range.len()` bytes or returns an
            // error before `content_bytes` can be observed.
            #[allow(clippy::uninit_vec)]
            unsafe {
                content_bytes.set_len(range.len());
            }
            read_exact_positional(
                &random_access_files,
                &full_path,
                range.start as u64,
                &mut content_bytes,
            )?;
            Ok(OwnedBytes::new(content_bytes))
        })
        .await
        .map_err(|_| {
            StorageErrorKind::Internal.with_error(anyhow::anyhow!("reading file panicked"))
        })?
    }

    async fn get_slice_into(
        &self,
        path: &Path,
        range: Range<usize>,
        buffer: &mut [u8],
    ) -> StorageResult<()> {
        if buffer.len() != range.len() {
            return Err(StorageErrorKind::Internal.with_error(anyhow::anyhow!(
                "destination buffer length ({}) does not match requested range length ({})",
                buffer.len(),
                range.len(),
            )));
        }
        if buffer.is_empty() {
            return Ok(());
        }
        let bytes = self.get_slice(path, range).await?;
        buffer.copy_from_slice(&bytes);
        Ok(())
    }

    #[tracing::instrument(
        name = "storage.local_file.get_slice_for_cache",
        skip(self, cache),
        level = "debug"
    )]
    async fn get_slice_for_cache(
        &self,
        path: &Path,
        range: Range<usize>,
        cache: &feuer::Cache,
    ) -> StorageResult<feuer::AlignedBuffer> {
        if range.is_empty() {
            return Ok(cache.allocate_buffer(0)?);
        }
        let full_path = self.full_path(path)?;
        let cache = cache.clone();
        let random_access_files = self.random_access_files.clone();
        tokio::task::spawn_blocking(move || {
            #[cfg(unix)]
            {
                use std::os::unix::fs::FileExt;
                // Resolve or open the cached descriptor before allocating so missing files fail
                // without zero-filling a large buffer, then pread directly into the cache buffer.
                let _in_flight_guards = object_storage_get_slice_in_flight_guards(range.len());
                let file = open_random_access_file(&random_access_files, &full_path)?;
                let mut buffer = cache.allocate_buffer(range.len())?;
                file.read_exact_at(buffer.as_mut(), range.start as u64)?;
                Ok(buffer)
            }
            #[cfg(not(unix))]
            {
                use std::io::{Read, Seek};
                let _ = random_access_files;
                let _in_flight_guards = object_storage_get_slice_in_flight_guards(range.len());
                let mut file = std::fs::File::open(full_path)?;
                let mut buffer = cache.allocate_buffer(range.len())?;
                file.seek(SeekFrom::Start(range.start as u64))?;
                file.read_exact(buffer.as_mut())?;
                Ok(buffer)
            }
        })
        .await
        .map_err(|_| {
            StorageErrorKind::Internal.with_error(anyhow::anyhow!("reading file panicked"))
        })?
    }

    #[tracing::instrument(
        name = "storage.local_file.get_slice_stream",
        skip(self),
        level = "debug"
    )]
    async fn get_slice_stream(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        if range.is_empty() {
            return Ok(Box::new(tokio::io::empty()));
        }
        let full_path = self.full_path(path)?;
        tokio::task::spawn_blocking(
            move || -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
                use std::io::Seek;

                let mut file = std::fs::File::open(&full_path)?;
                let range_len = range.len();
                if range_len <= EAGER_LOCAL_STREAM_MAX_BYTES {
                    let bytes =
                        read_up_to_from_file_offset(&mut file, range.start as u64, range_len)?;
                    return Ok(Box::new(std::io::Cursor::new(bytes)));
                }
                file.seek(SeekFrom::Start(range.start as u64))?;
                let limited_file = tokio::fs::File::from_std(file).take(range_len as u64);
                let buffer_capacity = range_len.min(LARGE_LOCAL_STREAM_BUFFER_BYTES);
                Ok(Box::new(tokio::io::BufReader::with_capacity(
                    buffer_capacity,
                    limited_file,
                )))
            },
        )
        .await
        .map_err(|_| {
            StorageErrorKind::Internal.with_error(anyhow::anyhow!("opening file stream panicked"))
        })?
    }

    fn supports_random_multi_range_reads(&self) -> bool {
        true
    }

    #[tracing::instrument(
        name = "storage.local_file.get_multi_slices",
        skip(self, ranges),
        fields(num_ranges = ranges.len()),
        level = "debug"
    )]
    async fn get_multi_slices(
        &self,
        path: &Path,
        ranges: &[Range<usize>],
    ) -> StorageResult<Vec<OwnedBytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        let full_path = self.full_path(path)?;
        let ranges_owned = ranges.to_vec();
        let random_access_files = self.random_access_files.clone();
        tokio::task::spawn_blocking(move || {
            Ok(read_multi_slices_blocking(
                &random_access_files,
                &full_path,
                &ranges_owned,
            )?)
        })
        .await
        .map_err(|_| {
            StorageErrorKind::Internal.with_error(anyhow::anyhow!("reading multi slices panicked"))
        })?
    }

    #[tracing::instrument(name = "storage.local_file.delete", level = "debug", skip(self))]
    async fn delete(&self, path: &Path) -> StorageResult<()> {
        self.delete_single_file(path).await?;
        if let Some(parent) = path.parent()
            && let Err(error) = delete_all_dirs_if_empty(&self.root, parent).await
        {
            warn!(error=?error, path=%path.display(), "failed to delete directory");
        }
        Ok(())
    }

    /// Deletes the files identified by `paths` concurrently, with a maximum of `10` syscalls at a
    /// time. Additionally, deletes the parent directories of `paths` if they are empty after the
    /// first round of deletions.
    #[tracing::instrument(name = "storage.local_file.bulk_delete", level = "debug", skip(self, paths), fields(num_paths = paths.len()))]
    async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
        let mut successes = Vec::with_capacity(paths.len());
        let mut failures = BTreeMap::new();
        let mut parent_paths = BTreeSet::new();

        let remove_file_res_futures: Vec<_> = paths
            .iter()
            .map(|path| async move {
                let remove_file_res = self.delete_single_file(path).await;
                (path, remove_file_res)
            })
            .collect();

        let mut stream = futures::stream::iter(remove_file_res_futures).buffer_unordered(10);

        while let Some((path, remove_file_res)) = stream.next().await {
            match remove_file_res {
                Ok(_) => {
                    successes.push(path.to_path_buf());

                    if let Some(parent) = path.parent() {
                        parent_paths.insert(parent);
                    }
                }
                Err(error) => {
                    let failure = DeleteFailure {
                        error: Some(error),
                        ..Default::default()
                    };
                    failures.insert(path.to_path_buf(), failure);
                }
            }
        }
        // Delete parent directories of `paths` if they are empty.
        // Traverse the parent directories in reverse order, so that we delete the deepest ones
        // first.
        for parent_path in parent_paths.into_iter().rev() {
            if let Err(error) = delete_all_dirs_if_empty(&self.root, parent_path).await {
                warn!(error=?error, path=%parent_path.display(), "failed to delete directory");
            }
        }
        if failures.is_empty() {
            return Ok(());
        }
        Err(BulkDeleteError {
            successes,
            failures,
            ..Default::default()
        })
    }

    #[tracing::instrument(name = "storage.local_file.get_all", level = "debug", skip(self))]
    async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
        let full_path = self.full_path(path)?;
        let content_bytes = tokio::fs::read(full_path).await.map_err(|err| {
            StorageError::from(err).add_context(format!(
                "failed to read file {}/{}",
                self.uri(),
                path.to_string_lossy()
            ))
        })?;
        Ok(OwnedBytes::new(content_bytes))
    }

    fn uri(&self) -> &Uri {
        &self.uri
    }

    #[tracing::instrument(
        name = "storage.local_file.file_num_bytes",
        level = "debug",
        skip(self)
    )]
    async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
        let full_path = self.full_path(path)?;
        match tokio::fs::metadata(full_path).await {
            Ok(metadata) => {
                if metadata.is_file() {
                    Ok(metadata.len())
                } else {
                    Err(StorageErrorKind::NotFound.with_error(anyhow::anyhow!(
                        "file `{}` is not a regular file, cannot determine its size",
                        path.display()
                    )))
                }
            }
            Err(err) => {
                if err.kind() == ErrorKind::NotFound {
                    Err(StorageErrorKind::NotFound.with_error(err))
                } else {
                    Err(err.into())
                }
            }
        }
    }
}

/// A File storage resolver
#[derive(Clone, Debug, Default)]
pub struct LocalFileStorageFactory;

#[async_trait]
impl StorageFactory for LocalFileStorageFactory {
    fn backend(&self) -> StorageBackend {
        StorageBackend::File
    }

    async fn resolve(&self, uri: &Uri) -> Result<Arc<dyn Storage>, StorageResolverError> {
        let storage = LocalFileStorage::from_uri(uri)?;
        Ok(Arc::new(DebouncedStorage::without_stream_debouncing(
            storage,
        )))
    }
}

#[cfg(test)]
mod tests {

    use std::str::FromStr;

    use super::*;
    use crate::test_suite::storage_test_suite;

    #[tokio::test]
    async fn test_local_file_storage() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let uri = Uri::from_str(&format!("{}", temp_dir.path().display())).unwrap();
        let mut local_file_storage = LocalFileStorage::from_uri(&uri)?;
        storage_test_suite(&mut local_file_storage).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_local_file_storage_forbids_double_dot() {
        let temp_dir = tempfile::tempdir().unwrap();
        let uri = Uri::from_str(&format!("{}", temp_dir.path().display())).unwrap();
        let local_file_storage = LocalFileStorage::from_uri(&uri).unwrap();
        assert_eq!(
            local_file_storage
                .exists(Path::new("hello/toto"))
                .await
                .unwrap(),
            false
        );
        let exist_error = local_file_storage
            .exists(Path::new("hello/../toto"))
            .await
            .unwrap_err();
        assert_eq!(exist_error.kind(), StorageErrorKind::Unauthorized);
    }

    #[tokio::test]
    async fn test_local_file_storage_factory() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let index_uri =
            Uri::from_str(&format!("file://{}/foo/bar", temp_dir.path().display())).unwrap();
        let local_file_storage_factory = LocalFileStorageFactory;
        let local_file_storage = local_file_storage_factory.resolve(&index_uri).await?;
        assert_eq!(local_file_storage.uri(), &index_uri);

        let err = local_file_storage_factory
            .resolve(&Uri::for_test("s3://foo/bar"))
            .await
            .err()
            .unwrap();
        assert!(matches!(err, StorageResolverError::InvalidUri { .. }));

        let err = local_file_storage_factory
            .resolve(&Uri::for_test("s3://"))
            .await
            .err()
            .unwrap();
        assert!(matches!(err, StorageResolverError::InvalidUri { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn test_local_file_storage_bulk_delete() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(temp_dir.path().join("foo-dir"))
            .await
            .unwrap();
        tokio::fs::create_dir(temp_dir.path().join("bar-dir"))
            .await
            .unwrap();
        tokio::fs::File::create(temp_dir.path().join("foo-dir/foo"))
            .await
            .unwrap();

        let uri = Uri::from_str(&format!("{}", temp_dir.path().display())).unwrap();
        let local_file_storage = LocalFileStorage::from_uri(&uri).unwrap();
        let error = local_file_storage
            .bulk_delete(&[Path::new("foo-dir/foo"), Path::new("bar-dir")])
            .await
            .unwrap_err();
        assert_eq!(error.successes, [PathBuf::from("foo-dir/foo")]);

        let failure = error.failures.get(Path::new("bar-dir")).unwrap();
        assert_eq!(failure.error.as_ref().unwrap().kind(), StorageErrorKind::Io);

        assert!(!temp_dir.path().join("foo-dir").try_exists().unwrap());
    }

    #[tokio::test]
    async fn test_try_delete_dir_all() -> anyhow::Result<()> {
        let path_root = tempfile::tempdir()?.keep();
        let dir_path = path_root.clone().join("foo/bar/baz");
        tokio::fs::create_dir_all(dir_path.clone()).await?;

        // check all empty directory
        assert_eq!(dir_path.try_exists().unwrap(), true);
        delete_all_dirs_if_empty(&path_root, dir_path.as_path()).await?;
        assert_eq!(dir_path.try_exists().unwrap(), false);
        assert_eq!(dir_path.parent().unwrap().try_exists().unwrap(), false);

        // check with intermediate file
        tokio::fs::create_dir_all(dir_path.clone()).await?;
        let intermediate_file = dir_path.parent().unwrap().join("fizz.txt");
        tokio::fs::File::create(intermediate_file.clone()).await?;
        assert_eq!(dir_path.try_exists().unwrap(), true);
        assert_eq!(intermediate_file.try_exists().unwrap(), true);
        delete_all_dirs_if_empty(&path_root, dir_path.as_path()).await?;
        assert_eq!(dir_path.try_exists().unwrap(), false);
        assert_eq!(dir_path.parent().unwrap().try_exists().unwrap(), true);

        // make sure it does not go beyond the path
        tokio::fs::create_dir_all(path_root.join("home/foo/bar")).await?;
        delete_all_dirs_if_empty(&path_root.join("home/foo"), Path::new("bar")).await?;
        assert_eq!(path_root.join("home/foo").try_exists().unwrap(), true);

        Ok(())
    }

    #[tokio::test]
    async fn test_local_file_storage_get_slice_for_cache() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let uri = Uri::from_str(&format!("{}", temp_dir.path().display())).unwrap();
        let local_file_storage = LocalFileStorage::from_uri(&uri)?;
        local_file_storage
            .put(
                Path::new("split.bin"),
                Box::new(b"0123456789abcdef".to_vec()),
            )
            .await?;

        let cache = feuer::Cache::builder()
            .memory_capacity(1024 * 1024)
            .open()?;
        let empty_buffer = local_file_storage
            .get_slice_for_cache(Path::new("missing.bin"), 4..4, &cache)
            .await?;
        assert!(empty_buffer.as_ref().is_empty());

        let missing_err = local_file_storage
            .get_slice_for_cache(Path::new("missing.bin"), 0..4, &cache)
            .await
            .err()
            .expect("missing file should fail");
        assert_eq!(missing_err.kind(), StorageErrorKind::NotFound);

        let aligned_buffer = local_file_storage
            .get_slice_for_cache(Path::new("split.bin"), 4..12, &cache)
            .await?;
        assert_eq!(aligned_buffer.as_ref().as_ptr() as usize % 4096, 0);
        assert_eq!(aligned_buffer.as_ref(), b"456789ab");

        let cached_storage =
            crate::wrap_storage_with_storage_cache(cache, Arc::new(local_file_storage));
        let first_slice = cached_storage
            .get_slice(Path::new("split.bin"), 2..10)
            .await?;
        let second_slice = cached_storage
            .get_slice(Path::new("split.bin"), 2..10)
            .await?;
        assert_eq!(first_slice.as_slice(), b"23456789");
        assert_eq!(
            first_slice.as_slice().as_ptr(),
            second_slice.as_slice().as_ptr()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_local_file_storage_get_slice_stream_small_and_large() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let uri = Uri::from_str(&format!("{}", temp_dir.path().display())).unwrap();
        let storage = LocalFileStorageFactory.resolve(&uri).await?;

        let payload: Vec<u8> = (0..(EAGER_LOCAL_STREAM_MAX_BYTES + 128 * 1024))
            .map(|idx| (idx % 251) as u8)
            .collect();
        storage
            .put(Path::new("stream.bin"), Box::new(payload.clone()))
            .await?;

        // Small range (eager cursor path)
        let mut small_reader = storage
            .get_slice_stream(Path::new("stream.bin"), 17..4096)
            .await?;
        let mut small_out = Vec::new();
        small_reader.read_to_end(&mut small_out).await?;
        assert_eq!(small_out, payload[17..4096]);

        // Large range (> EAGER_LOCAL_STREAM_MAX_BYTES, buffered async File path)
        let large_range = 123..(EAGER_LOCAL_STREAM_MAX_BYTES + 70_000);
        let mut large_reader = storage
            .get_slice_stream(Path::new("stream.bin"), large_range.clone())
            .await?;
        let mut large_out = Vec::new();
        large_reader.read_to_end(&mut large_out).await?;
        assert_eq!(large_out, payload[large_range]);

        // Range extending past EOF stops at EOF like File::take
        let tail_start = payload.len() - 32;
        let mut tail_reader = storage
            .get_slice_stream(Path::new("stream.bin"), tail_start..(payload.len() + 100))
            .await?;
        let mut tail_out = Vec::new();
        tail_reader.read_to_end(&mut tail_out).await?;
        assert_eq!(tail_out, payload[tail_start..]);

        Ok(())
    }

    #[tokio::test]
    async fn test_local_file_storage_fd_cache_reuse_and_invalidation() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let uri = Uri::from_str(&format!("{}", temp_dir.path().display())).unwrap();
        let storage = LocalFileStorage::from_uri(&uri)?;
        let target_path = Path::new("split.bin");

        storage
            .put(target_path, Box::new(b"0123456789abcdef".to_vec()))
            .await?;
        assert_eq!(storage.random_access_files.len(), 0);

        let first = storage.get_slice(target_path, 2..8).await?;
        assert_eq!(first.as_slice(), b"234567");
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;

            assert_eq!(storage.random_access_files.len(), 1);
            let full_path = storage.full_path(target_path)?;
            let cached_fd_before = storage
                .random_access_files
                .get(&full_path)
                .expect("descriptor cached")
                .as_raw_fd();

            let mut into_buf = [0u8; 4];
            storage
                .get_slice_into(target_path, 10..14, &mut into_buf)
                .await?;
            assert_eq!(&into_buf, b"abcd");
            let cached_fd_after = storage
                .random_access_files
                .get(&full_path)
                .expect("descriptor still cached")
                .as_raw_fd();
            assert_eq!(cached_fd_before, cached_fd_after);
        }

        // Overwriting via `put` must evict the old inode and serve updated bytes.
        storage
            .put(target_path, Box::new(b"FEDCBA9876543210".to_vec()))
            .await?;
        assert_eq!(storage.random_access_files.len(), 0);
        let updated = storage.get_slice(target_path, 2..8).await?;
        assert_eq!(updated.as_slice(), b"DCBA98");

        // Deleting via `delete` must evict the cached descriptor and return `NotFound`.
        storage.delete(target_path).await?;
        assert_eq!(storage.random_access_files.len(), 0);
        let missing_err = storage
            .get_slice(target_path, 0..4)
            .await
            .expect_err("deleted file must fail");
        assert_eq!(missing_err.kind(), StorageErrorKind::NotFound);

        Ok(())
    }

    #[tokio::test]
    async fn test_local_file_storage_get_multi_slices_skips_large_gaps() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let uri = Uri::from_str(&format!("{}", temp_dir.path().display())).unwrap();
        let storage = LocalFileStorage::from_uri(&uri)?;
        let payload: Vec<u8> = (0..(128 * 1024)).map(|idx| (idx % 251) as u8).collect();
        storage
            .put(Path::new("multi.bin"), Box::new(payload.clone()))
            .await?;

        let requested = [10..26, 40..64, 45..55, 50..50, 80_000..80_032, 4..12];
        let slices = storage
            .get_multi_slices(Path::new("multi.bin"), &requested)
            .await?;
        assert_eq!(slices.len(), requested.len());
        for (slice, range) in slices.iter().zip(&requested) {
            assert_eq!(slice.as_slice(), &payload[range.clone()]);
        }

        let eof_err = storage
            .get_multi_slices(
                Path::new("multi.bin"),
                &[0..4, payload.len()..payload.len() + 4],
            )
            .await
            .expect_err("out-of-bounds range must fail");
        assert_eq!(eof_err.kind(), StorageErrorKind::Io);
        Ok(())
    }
}
