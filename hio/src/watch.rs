//! Directory, mount-table, child-process exit and raw-descriptor watches.
//!
//! The platform contract is re-exported unchanged and bound to this build's
//! driver, so a caller names `DirWatch` once and every helper below uses the
//! same handle. Nothing here depends on the `fs` feature: a program that only
//! watches a directory, file or child process compiles without a filesystem
//! layer, and [`FileWatch`] narrows a directory stream to one file name.

#[cfg(not(target_os = "none"))]
use std::{
  mem::ManuallyDrop,
  path::{Path, PathBuf},
  ptr,
  rc::Rc,
};

pub use hio_trait::{
  DirEvent, DirEventKind, MountEvent, MountEventKind, MountWatchDriver, ProcExitStatus,
  RawPollKind, RawPollReady, WatchDriver, WatchFilter,
};
#[cfg(not(target_os = "none"))]
use hio_trait::{ErrorKind, IntoPathView, IoError, IoResult};

use crate::rt::PlatDriver;
#[cfg(not(target_os = "none"))]
use crate::rt::current_driver;

/// Directory watch handle owned by this build's platform driver.
pub type DirWatch = <PlatDriver as WatchDriver>::DirWatch;

/// Starts a directory watch on the active runtime's driver.
///
/// A caller outside [`crate::Runtime::block_on`] or a spawned task should use
/// [`WatchDriver::dir_watch_open`] with an explicit driver instead.
#[cfg(not(target_os = "none"))]
pub fn dir_watch_open(path: impl AsRef<Path>, filter: WatchFilter) -> IoResult<DirWatch> {
  current_driver().dir_watch_open(path.as_ref().into_path_view(), filter)
}

/// Waits for pending directory events and appends them to `out_li`.
///
/// A caller outside [`crate::Runtime::block_on`] or a spawned task should use
/// [`WatchDriver::dir_watch_next`] with an explicit driver instead.
#[cfg(not(target_os = "none"))]
pub async fn dir_watch_next(watch: &DirWatch, out_li: &mut Vec<DirEvent>) -> IoResult<usize> {
  current_driver().dir_watch_next(watch, out_li).await
}

/// Closes a directory watch idempotently.
#[cfg(not(target_os = "none"))]
pub fn dir_watch_close(watch: DirWatch) -> IoResult<()> {
  current_driver().dir_watch_close(watch)
}

/// Waits for child process `pid` to terminate on the active runtime's driver.
///
/// A caller outside [`crate::Runtime::block_on`] or a spawned task should use
/// [`WatchDriver::proc_wait_exit`] with an explicit driver instead.
#[cfg(not(target_os = "none"))]
pub async fn wait_proc_exit(pid: u32) -> IoResult<ProcExitStatus> {
  current_driver().proc_wait_exit(pid).await
}

/// Waits for `kind` readiness on a raw non-socket descriptor or handle.
///
/// A caller outside [`crate::Runtime::block_on`] or a spawned task should use
/// [`WatchDriver::raw_fd_wait`] with an explicit driver instead.
#[cfg(not(target_os = "none"))]
pub async fn wait_raw_fd(
  handle: <PlatDriver as WatchDriver>::WatchRawHandle,
  kind: RawPollKind,
) -> IoResult<RawPollReady> {
  current_driver().raw_fd_wait(handle, kind).await
}

/// Directory watch narrowed to one file name.
///
/// The handle lives in [`ManuallyDrop`], so [`FileWatch::close`] moves it into
/// the driver release while the destructor releases it on the calling thread. A
/// live value therefore always owns a watch and no wait can observe a released
/// one.
#[cfg(not(target_os = "none"))]
pub struct FileWatch<D: WatchDriver = PlatDriver> {
  /// Driver owning the watch handle.
  driver: Rc<D>,
  /// Watch handle, moved out by [`FileWatch::close`] or the destructor.
  watch: ManuallyDrop<D::DirWatch>,
  /// File name the caller cares about.
  name: PathBuf,
}

#[cfg(not(target_os = "none"))]
impl<D: WatchDriver> FileWatch<D> {
  /// Starts watching the parent directory of `path` for `filter`.
  ///
  /// A caller that needs the full directory stream should use
  /// [`WatchDriver::dir_watch_open`] directly.
  pub fn open(driver: Rc<D>, path: impl AsRef<Path>, filter: WatchFilter) -> IoResult<Self> {
    let path = path.as_ref();
    let name = path
      .file_name()
      .ok_or_else(|| IoError::new(ErrorKind::InvalidInput))?
      .to_os_string()
      .into();
    let dir = match path.parent() {
      Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
      _ => PathBuf::from("."),
    };
    let watch = driver.dir_watch_open(dir.as_path().into_path_view(), filter)?;
    Ok(Self {
      driver,
      watch: ManuallyDrop::new(watch),
      name,
    })
  }

  /// File name this watch filters for.
  #[inline]
  pub fn name(&self) -> &Path {
    &self.name
  }

  /// Driver owning the watch handle.
  #[inline]
  pub fn driver(&self) -> &Rc<D> {
    &self.driver
  }

  /// Waits for and appends only the events that belong to this file.
  ///
  /// Directory-level events with an empty name are kept, because a backend such
  /// as Darwin can only signal that the directory changed and leaves the entry
  /// diff to the caller. A batch that names only sibling files is discarded and
  /// the wait continues, so a busy directory cannot hide this file's event behind
  /// unrelated churn.
  pub async fn next(&self, out_li: &mut Vec<DirEvent>) -> IoResult<usize> {
    let start = out_li.len();
    loop {
      let batch_start = out_li.len();
      self.driver.dir_watch_next(&self.watch, out_li).await?;
      let appended = out_li.len() - batch_start;
      let mut kept = batch_start;
      for idx in batch_start..out_li.len() {
        let belongs = out_li[idx].name.is_empty() || out_li[idx].name == self.name;
        if belongs {
          out_li.swap(kept, idx);
          kept += 1;
        }
      }
      out_li.truncate(kept);
      if kept > start {
        return Ok(kept - start);
      }
      if appended == 0 {
        // An empty batch means the backend has nothing more queued, so another
        // await would spin on the same state.
        return Ok(0);
      }
    }
  }

  /// Closes the watch and reports a failure from the backend.
  pub fn close(self) -> IoResult<()> {
    // Wrapping the value keeps its destructor from running, so each field is
    // moved out exactly once below.
    let mut this = ManuallyDrop::new(self);
    // SAFETY: `driver` is a plain field of the leaked value and is not read
    // through `this` again.
    let driver = unsafe { ptr::read(&raw const this.driver) };
    // SAFETY: `name` is a plain field of the leaked value and is not read
    // through `this` again.
    let name = unsafe { ptr::read(&raw const this.name) };
    // SAFETY: the constructor stored a live handle, `close` consumes the value,
    // and the destructor is suppressed for the wrapped value.
    let watch = unsafe { ManuallyDrop::take(&mut this.watch) };
    let out = driver.dir_watch_close(watch);
    drop(name);
    out
  }
}

#[cfg(not(target_os = "none"))]
impl<D: WatchDriver> Drop for FileWatch<D> {
  fn drop(&mut self) {
    // SAFETY: the destructor runs at most once and `close` consumes the value
    // before it can be dropped, so the handle is still present here.
    let watch = unsafe { ManuallyDrop::take(&mut self.watch) };
    // Dropping is best effort: the value is already leaving scope and no
    // caller remains to receive the close error.
    let _ = self.driver.dir_watch_close(watch);
  }
}
