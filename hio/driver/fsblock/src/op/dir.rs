//! Directory and path operations.

use std::{ffi::CString, future::Future};

use hio_posix::{
  err::retry_eintr,
  fs::{
    MODE_DIR, MkdirHost, hard_link_path, mkdir_all_with, path_to_cstring, read_dir_entry_li,
    read_link, set_time, stat_retry, stat_to_file_stat, symlink_path, sync_dir,
  },
};
use hio_trait::{DirEntry, FileStat, IoResult, PathOwned, PathView};
use libc::{c_int, mkdir, rename, rmdir, stat, unlink};

use super::host::FsBlockHost;

/// Runs one blocking operation on the C spelling of `path`.
///
/// The path is converted at call time, so a NUL byte is reported before the
/// future is first polled, exactly like the operation bodies this helper
/// replaces. A blocking call therefore only ever moves an owned `CString`.
fn run_path<'a, 'b, H, T, F>(
  host: &'a H,
  path: PathView<'b>,
  op: F,
) -> impl Future<Output = IoResult<T>> + use<'a, 'b, H, T, F>
where
  H: FsBlockHost,
  T: Send + 'static,
  F: FnOnce(CString) -> IoResult<T> + Send + 'static,
{
  let cpath = path_to_cstring(path.as_path());
  async move {
    let cpath = cpath?;
    let pool = host.fs_pool()?;
    pool.run_blocking(move || op(cpath)).await
  }
}

/// Runs one unit-result blocking operation on the C spelling of `path`.
///
/// The result has no payload, so it travels in the job outcome instead of a
/// separately allocated result slot.
fn run_path_unit<'a, 'b, H, F>(
  host: &'a H,
  path: PathView<'b>,
  op: F,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, H, F>
where
  H: FsBlockHost,
  F: FnOnce(CString) -> IoResult<()> + Send + 'static,
{
  let cpath = path_to_cstring(path.as_path());
  async move {
    let cpath = cpath?;
    let pool = host.fs_pool()?;
    pool.run_blocking_unit(move || op(cpath)).await
  }
}

/// Runs one unit-result blocking operation on the C spellings of `src` and `dst`.
fn run_path_pair_unit<'a, 'b, 'c, H, F>(
  host: &'a H,
  src: PathView<'b>,
  dst: PathView<'c>,
  op: F,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c, H, F>
where
  H: FsBlockHost,
  F: FnOnce(CString, CString) -> IoResult<()> + Send + 'static,
{
  let csrc = path_to_cstring(src.as_path());
  let cdst = path_to_cstring(dst.as_path());
  async move {
    let csrc = csrc?;
    let cdst = cdst?;
    let pool = host.fs_pool()?;
    pool.run_blocking_unit(move || op(csrc, cdst)).await
  }
}

/// Runs one path syscall that reports only success, retrying `EINTR`.
fn unit_call(call: impl FnMut() -> c_int) -> IoResult<()> {
  retry_eintr(call).map(|_| ())
}

/// Reads metadata of `path` without opening it as a file.
pub fn fs_stat<'a, 'b, H>(
  host: &'a H,
  path: PathView<'b>,
) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b, H>
where
  H: FsBlockHost,
{
  run_path(host, path, |path| {
    let st = stat_retry(|slot| {
      // SAFETY: `slot` is the writable `stat` slot of `stat_retry` and `path`
      // owns a NUL-terminated buffer alive for the call.
      unsafe { stat(path.as_ptr(), slot) }
    })?;
    Ok(stat_to_file_stat(&st))
  })
}

/// Creates one directory.
pub fn fs_mkdir<'a, 'b, H>(
  host: &'a H,
  path: PathView<'b>,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, H>
where
  H: FsBlockHost,
{
  run_path_unit(host, path, |path| {
    unit_call(|| {
      // SAFETY: `path` owns a NUL-terminated buffer alive for the call and the
      // permission bits are the only argument `mkdir` reads.
      unsafe { mkdir(path.as_ptr(), MODE_DIR) }
    })
  })
}

/// Adapter bridging `FsBlockHost` to [`MkdirHost`].
struct BlockMkdir<'a, H>(&'a H);

impl<'c, H: FsBlockHost> MkdirHost for BlockMkdir<'c, H> {
  fn dir_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'c, 'a, 'b, H> {
    fs_mkdir(self.0, path)
  }

  fn dir_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'c, 'a, 'b, H> {
    fs_stat(self.0, path)
  }
}

/// Creates a directory together with any missing parent.
pub async fn fs_mkdir_all<H: FsBlockHost>(host: &H, path: PathView<'_>) -> IoResult<()> {
  mkdir_all_with(&BlockMkdir(host), path).await
}

/// Removes one file.
pub fn fs_unlink<'a, 'b, H>(
  host: &'a H,
  path: PathView<'b>,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, H>
where
  H: FsBlockHost,
{
  run_path_unit(host, path, |path| {
    unit_call(|| {
      // SAFETY: `path` owns a NUL-terminated buffer alive for the call and
      // `unlink` takes no other argument.
      unsafe { unlink(path.as_ptr()) }
    })
  })
}

/// Removes one empty directory.
pub fn fs_rmdir<'a, 'b, H>(
  host: &'a H,
  path: PathView<'b>,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, H>
where
  H: FsBlockHost,
{
  run_path_unit(host, path, |path| {
    unit_call(|| {
      // SAFETY: `path` owns a NUL-terminated buffer alive for the call and
      // `rmdir` takes no other argument.
      unsafe { rmdir(path.as_ptr()) }
    })
  })
}

/// Renames `src` to `dst`, replacing an existing target.
pub fn fs_rename<'a, 'b, 'c, H>(
  host: &'a H,
  src: PathView<'b>,
  dst: PathView<'c>,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c, H>
where
  H: FsBlockHost,
{
  run_path_pair_unit(host, src, dst, |src, dst| {
    unit_call(|| {
      // SAFETY: both paths own NUL-terminated buffers alive for the call, and
      // `rename` reads nothing else.
      unsafe { rename(src.as_ptr(), dst.as_ptr()) }
    })
  })
}

/// Flushes a directory entry so a creation or rename survives a crash.
pub fn fs_sync_dir<'a, 'b, H>(
  host: &'a H,
  path: PathView<'b>,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, H>
where
  H: FsBlockHost,
{
  run_path_unit(host, path, |path| sync_dir(&path))
}

/// Lists `path` in the order the backend returns entries.
pub fn fs_read_dir<'a, 'b, H>(
  host: &'a H,
  path: PathView<'b>,
) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b, H>
where
  H: FsBlockHost,
{
  let path = path.to_path_buf();
  async move {
    let pool = host.fs_pool()?;
    pool.run_blocking(move || read_dir_entry_li(&path)).await
  }
}

/// Reads the target of symbolic link `path`.
pub fn fs_read_link<'a, 'b, H>(
  host: &'a H,
  path: PathView<'b>,
) -> impl Future<Output = IoResult<PathOwned>> + use<'a, 'b, H>
where
  H: FsBlockHost,
{
  run_path(host, path, |path| read_link(&path))
}

/// Creates a symbolic link at `dst` pointing to `src`.
pub fn fs_symlink<'a, 'b, 'c, H>(
  host: &'a H,
  src: PathView<'b>,
  dst: PathView<'c>,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c, H>
where
  H: FsBlockHost,
{
  run_path_pair_unit(host, src, dst, |src, dst| symlink_path(&src, &dst))
}

/// Creates a hard link at `dst` referring to existing `src`.
pub fn fs_hard_link<'a, 'b, 'c, H>(
  host: &'a H,
  src: PathView<'b>,
  dst: PathView<'c>,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c, H>
where
  H: FsBlockHost,
{
  run_path_pair_unit(host, src, dst, |src, dst| hard_link_path(&src, &dst))
}

/// Sets access and modification timestamps without following a trailing link.
pub fn fs_set_time<'a, 'b, H>(
  host: &'a H,
  path: PathView<'b>,
  atime_ns: Option<i64>,
  mtime_ns: Option<i64>,
) -> impl Future<Output = IoResult<()>> + use<'a, 'b, H>
where
  H: FsBlockHost,
{
  run_path_unit(host, path, move |path| set_time(&path, atime_ns, mtime_ns))
}
