//! Atomic file replacement with selectable durability and temporary cleanup.
//!
//! Every replacement stages bytes in a sibling temporary file, flushes it
//! according to [`SyncMode`], then publishes it with one rename. Failures
//! before or during the rename remove the temporary file so no stale sibling
//! remains, and a parent directory flush error is returned unchanged.

use alloc::{rc::Rc, vec::Vec};
#[cfg(feature = "std")]
use std::cell::Cell;

use hio_trait::{
  ErrorKind, FsDriver, IoBuf, IoError, IoResult, OpenOpt as DriverOpenOpt, PathOwned, PathView,
};

use crate::{file::File, op::PathArg};

/// Attempts before an atomic write gives up on a colliding temporary name.
const TMP_RETRY_CNT: u32 = 8;

/// Durability level requested from an atomic replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SyncMode {
  /// Skip both the temporary file flush and the parent directory flush.
  None,
  /// Flush file data before rename and flush the parent directory after.
  Data,
  /// Flush file content and metadata before rename and flush the parent directory after.
  Full,
}

#[cfg(feature = "std")]
std::thread_local! {
  /// Thread-local sequence that keeps temporary atomic-write names apart.
  static TMP_SEQ: Cell<u32> = const { Cell::new(1) };
}

/// Returns the next unique suffix counter for an in-flight atomic write.
#[cfg(feature = "std")]
fn next_tmp_seq(_salt: usize, _attempt: u32) -> u32 {
  TMP_SEQ.with(|seq| {
    let cur = seq.get();
    seq.set(cur.wrapping_add(1).max(1));
    cur
  })
}

/// Derives a retry-varying suffix counter when thread-local storage is absent.
#[cfg(not(feature = "std"))]
fn next_tmp_seq(salt: usize, attempt: u32) -> u32 {
  (salt as u32).wrapping_add(attempt).max(1)
}

/// Separator between the target name and the temporary-write suffix.
const TXT_TMP_SUFFIX: &[u8] = b".tmp-";

/// Appends one decimal counter to a byte path without formatting allocation.
fn push_u32(mut value: u32, out: &mut Vec<u8>) {
  let mut digit_li = [0u8; 10];
  let mut idx = digit_li.len();
  loop {
    idx -= 1;
    digit_li[idx] = b'0' + (value % 10) as u8;
    value /= 10;
    if value == 0 {
      break;
    }
  }
  out.extend_from_slice(&digit_li[idx..]);
}

/// Builds a unique sibling path used while an atomic write is in flight.
fn tmp_path(path: PathView<'_>, seq: u32) -> PathOwned {
  let mut bytes = path.as_bytes().to_vec();
  bytes.extend_from_slice(TXT_TMP_SUFFIX);
  push_u32(seq, &mut bytes);
  PathOwned::new(bytes)
}

/// Builds the sibling path for an explicit temporary file name.
///
/// A name that already contains a path separator is treated as a full path;
/// otherwise it is joined to the target's parent directory.
fn fixed_tmp_path(target: PathView<'_>, name: &str) -> PathOwned {
  let name_bytes = name.as_bytes();
  if name_bytes.iter().any(|&byte| byte == b'/' || byte == b'\\') {
    return PathOwned::new(name_bytes.to_vec());
  }
  let target_bytes = target.as_bytes();
  let parent = parent_view(target_bytes).as_bytes();
  if parent == b"."
    && !target_bytes
      .iter()
      .any(|&byte| byte == b'/' || byte == b'\\')
  {
    return PathOwned::new(name_bytes.to_vec());
  }
  let mut out = Vec::with_capacity(parent.len() + 1 + name_bytes.len());
  out.extend_from_slice(parent);
  let sep = if target_bytes.contains(&b'\\') {
    b'\\'
  } else {
    b'/'
  };
  if !out
    .last()
    .is_some_and(|&byte| byte == b'/' || byte == b'\\')
  {
    out.push(sep);
  }
  out.extend_from_slice(name_bytes);
  PathOwned::new(out)
}

/// Parent directory of a byte path, or `.` for a bare relative name.
fn parent_view(bytes: &[u8]) -> PathView<'_> {
  let end = match bytes
    .iter()
    .rposition(|&byte| byte == b'/' || byte == b'\\')
  {
    Some(0) => 1,
    Some(idx) if idx >= 2 && bytes.get(idx - 1) == Some(&b':') => idx + 1,
    Some(idx) => idx,
    None => return PathView::new(b"."),
  };
  PathView::new(&bytes[..end])
}

/// Replaces the whole file at `path` with `data` through a sibling temporary file.
///
/// The new bytes are written and flushed to a unique sibling before an atomic
/// rename publishes them, so a reader or crash observer sees either the old
/// file or the complete new file. The temporary file is removed on failure.
///
/// # Errors
///
/// Returns the create, write, flush, rename or close failure unchanged.
pub async fn write_atomic<D: FsDriver>(
  driver: &Rc<D>,
  path: impl PathArg,
  data: &[u8],
) -> IoResult<()> {
  write_atomic_owned(driver, path, data.to_vec()).await
}

/// Staged sibling temporary file for an atomic replacement.
///
/// The handle owns the temporary path and driver reference while the caller
/// streams content through the returned [`File`]. [`Self::commit`] flushes,
/// closes, renames and flushes the parent directory according to [`SyncMode`];
/// any failure before the rename unlinks the temporary file, including a
/// failed rename itself.
pub struct AtomicWrite<D: FsDriver> {
  /// Driver that owns the temporary handle and path operations.
  driver: Rc<D>,
  /// Temporary sibling path written before publication.
  tmp: PathOwned,
  /// Final target path published by the rename.
  target: PathOwned,
  /// Whether the temporary file may still be unlinked by cleanup.
  armed: bool,
}

impl<D: FsDriver> AtomicWrite<D> {
  /// Creates the temporary file and returns it together with its commit handle.
  ///
  /// `tmp_name` selects a fixed sibling name (join with the target parent, or a
  /// full path when it contains a separator); `None` allocates a unique sibling
  /// name with an exclusive create.
  pub async fn create(
    driver: &Rc<D>,
    path: impl PathArg,
    tmp_name: Option<&str>,
  ) -> IoResult<(Self, File<D>)> {
    let target_view = path.as_path_view();
    let target = PathOwned::new(target_view.as_bytes().to_vec());
    let (tmp, file) = match tmp_name {
      Some(name) => {
        let tmp = fixed_tmp_path(target_view, name);
        let opt = DriverOpenOpt::new()
          .with_write(true)
          .with_create(true)
          .with_truncate(true);
        let raw = driver.file_open(tmp.as_view(), opt).await?;
        (tmp, File::from_raw(Rc::clone(driver), raw))
      }
      None => {
        let mut opened = None;
        for attempt in 0..TMP_RETRY_CNT {
          let tmp = tmp_path(
            target_view,
            next_tmp_seq(Rc::as_ptr(driver).addr(), attempt),
          );
          let opt = DriverOpenOpt::new().with_write(true).with_create_new(true);
          match driver.file_open(tmp.as_view(), opt).await {
            Ok(raw) => {
              opened = Some((tmp, File::from_raw(Rc::clone(driver), raw)));
              break;
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
          }
        }
        opened.ok_or_else(|| IoError::new(ErrorKind::AlreadyExists))?
      }
    };
    Ok((
      Self {
        driver: Rc::clone(driver),
        tmp,
        target,
        armed: true,
      },
      file,
    ))
  }

  /// Removes the temporary file after a failure before publication.
  async fn cleanup_tmp(&mut self) {
    if self.armed {
      self.armed = false;
      let _ = self.driver.fs_unlink(self.tmp.as_view()).await;
    }
  }

  /// Discards the staged temporary file and releases any open path ownership.
  pub async fn abort(mut self) {
    self.cleanup_tmp().await;
  }

  /// Flushes, closes and renames the staged temporary file into place.
  ///
  /// Returns the file flush, close, rename or directory flush failure unchanged.
  /// A failed flush, close or rename removes the temporary file so no stale
  /// sibling remains.
  pub async fn commit(mut self, file: File<D>, sync: SyncMode) -> IoResult<()> {
    let sync_res = match sync {
      SyncMode::None => Ok(()),
      SyncMode::Data => file.sync_data().await,
      SyncMode::Full => file.sync_all().await,
    };
    if let Err(err) = sync_res {
      let _ = file.close().await;
      self.cleanup_tmp().await;
      return Err(err);
    }
    if let Err(err) = file.close().await {
      self.cleanup_tmp().await;
      return Err(err);
    }
    if let Err(err) = self
      .driver
      .fs_rename(self.tmp.as_view(), self.target.as_view())
      .await
    {
      self.cleanup_tmp().await;
      return Err(err);
    }
    self.armed = false;
    if !matches!(sync, SyncMode::None) {
      self
        .driver
        .fs_sync_dir(parent_view(self.target.as_bytes()))
        .await?;
    }
    Ok(())
  }
}

/// Replaces the whole file at `path` with an owned buffer atomically.
///
/// The buffer is written without copying into a unique sibling temporary file,
/// flushed, and published with one rename. The temporary file is removed on
/// failure so an aborted write leaves the original target untouched. The parent
/// directory flush error is returned unchanged.
///
/// # Errors
///
/// Returns the create, write, flush, rename or close failure unchanged.
pub async fn write_atomic_owned<D: FsDriver, B: IoBuf>(
  driver: &Rc<D>,
  path: impl PathArg,
  data: B,
) -> IoResult<()> {
  let (atomic, file) = AtomicWrite::create(driver, path, None).await?;
  let (write_res, back) = file.write_all_at(data, 0).await;
  drop(back);
  if let Err(err) = write_res {
    let _ = file.close().await;
    atomic.abort().await;
    return Err(err);
  }
  atomic.commit(file, SyncMode::Data).await
}

/// Replaces the whole file at `path` with `data` using an explicit temporary
/// name and durability mode.
///
/// `tmp_name` selects a fixed sibling temporary name; `None` uses a unique
/// sibling. `sync` chooses whether the temporary file and parent directory are
/// flushed. The parent directory flush error is returned unchanged.
///
/// # Errors
///
/// Returns the create, write, flush, close, rename or directory flush failure
/// unchanged.
pub async fn write_atomic_with<D: FsDriver, B: AsRef<[u8]>>(
  driver: &Rc<D>,
  path: impl PathArg,
  tmp_name: Option<&str>,
  sync: SyncMode,
  data: B,
) -> IoResult<()> {
  let (atomic, file) = AtomicWrite::create(driver, path, tmp_name).await?;
  let (write_res, back) = file.write_all_at(data.as_ref().to_vec(), 0).await;
  drop(back);
  if let Err(err) = write_res {
    let _ = file.close().await;
    atomic.abort().await;
    return Err(err);
  }
  atomic.commit(file, sync).await
}

/// Streams content into a sibling temporary file through `write` and publishes
/// it atomically with the requested durability mode.
///
/// The callback receives the open [`File`] so large payloads can be written
/// without buffering them first. Any callback, flush, close, rename or
/// directory flush failure is returned unchanged, with the temporary file
/// removed on failures before publication.
///
/// # Errors
///
/// Returns the callback, create, flush, close, rename or directory flush
/// failure unchanged.
pub async fn write_atomic_stream_with<D: FsDriver, F>(
  driver: &Rc<D>,
  path: impl PathArg,
  tmp_name: Option<&str>,
  sync: SyncMode,
  write: F,
) -> IoResult<()>
where
  F: AsyncFnOnce(&File<D>) -> IoResult<()>,
{
  let (atomic, file) = AtomicWrite::create(driver, path, tmp_name).await?;
  if let Err(err) = write(&file).await {
    let _ = file.close().await;
    atomic.abort().await;
    return Err(err);
  }
  atomic.commit(file, sync).await
}
