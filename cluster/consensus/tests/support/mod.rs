//! Shared `FaultFsDriver` and temporary-directory helpers for consensus durable-log tests.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  io::Error as StdIoError,
  rc::Rc,
  time::Duration,
};

use hio::PlatDriver;
use hio_sync::Notify;
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, ErrorKind, FileStat, FsDriver, IoBuf, IoBufMut, IoDriver,
  IoError, IoResult, OpenOpt, PathView, SyncMode,
};

mod tmp;
pub use tmp::make_tmp_dir;

type SyncPauseHook = (bool, Rc<Notify>, Rc<Notify>);
type ReadPauseHook = (Rc<Notify>, Rc<Notify>);

#[derive(Default)]
pub struct FsHook {
  pub fail_sync_dir: bool,
  pub fail_write: bool,
  pub fail_sync_after_rename: bool,
  pub fail_read: bool,
  pub fail_unlink: bool,
  pub file_drops: usize,
  pub pause_sync: Option<SyncPauseHook>,
  pub pause_open: Option<ReadPauseHook>,
  pub pause_read: Option<ReadPauseHook>,
  pub pause_close: Option<ReadPauseHook>,
  pub pause_unlink: Option<ReadPauseHook>,
}

pub struct FaultFsDriver {
  inner: Rc<PlatDriver>,
  pub hook: RefCell<FsHook>,
  renamed_ckpt: Cell<bool>,
}

impl FaultFsDriver {
  pub fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      hook: RefCell::new(FsHook::default()),
      renamed_ckpt: Cell::new(false),
    }
  }

  pub fn update(&self, f: impl FnOnce(&mut FsHook)) {
    f(&mut self.hook.borrow_mut());
  }
}

impl IoDriver for FaultFsDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;

  const CAP: Cap = <PlatDriver as IoDriver>::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle()
  }

  fn has_dirty_reclaim(&self) -> bool {
    self.inner.has_dirty_reclaim()
  }

  fn raw_poll_handle(&self) -> Option<usize> {
    self.inner.raw_poll_handle()
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for FaultFsDriver {
  type File = <PlatDriver as FsDriver>::File;

  async fn file_open<'a, 'b>(&'a self, path: PathView<'b>, opt: OpenOpt) -> IoResult<Self::File> {
    let pause = self.hook.borrow_mut().pause_open.take();
    if let Some((entered, release)) = pause {
      entered.notify_one();
      release.notified().await;
    }
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    if self.hook.borrow().fail_read {
      return (Err(IoError::new(ErrorKind::Other)), buf);
    }
    let pause = self.hook.borrow_mut().pause_read.take();
    if let Some((entered, release)) = pause {
      entered.notify_one();
      release.notified().await;
    }
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    if self.hook.borrow().fail_write {
      self.hook.borrow_mut().fail_write = false;
      return (Err(StdIoError::other("injected write error").into()), buf);
    }
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync<'a>(&'a self, file: &'a Self::File, mode: SyncMode) -> IoResult<()> {
    {
      let mut h = self.hook.borrow_mut();
      if h.fail_sync_after_rename && self.renamed_ckpt.get() {
        h.fail_sync_after_rename = false;
        return Err(StdIoError::other("injected post-rename wal sync error").into());
      }
    }
    let pause = {
      let mut h = self.hook.borrow_mut();
      if let Some((need_renamed, ..)) = &h.pause_sync
        && (!*need_renamed || self.renamed_ckpt.get())
      {
        h.pause_sync.take()
      } else {
        None
      }
    };
    if let Some((_, entered, release)) = pause {
      entered.notify_one();
      release.notified().await;
    }
    self.inner.file_sync(file, mode).await
  }

  fn file_set_len<'a>(
    &'a self,
    file: &'a Self::File,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_set_len(file, len)
  }

  fn file_alloc<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_alloc(file, off, len)
  }

  fn file_advise<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    mode: Advise,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_advise(file, off, len, mode)
  }

  fn file_stat<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a> {
    self.inner.file_stat(file)
  }

  async fn file_close(&self, file: Self::File) -> IoResult<()> {
    let pause = self.hook.borrow_mut().pause_close.take();
    if let Some((entered, release)) = pause {
      entered.notify_one();
      release.notified().await;
    }
    self.inner.file_close(file).await
  }

  fn file_drop(&self, file: Self::File) {
    self.hook.borrow_mut().file_drops += 1;
    self.inner.file_drop(file);
  }

  fn fs_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b> {
    self.inner.fs_stat(path)
  }

  fn fs_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_mkdir(path)
  }

  fn fs_mkdir_all<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_mkdir_all(path)
  }

  async fn fs_unlink<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    if self.hook.borrow().fail_unlink {
      return Err(IoError::new(ErrorKind::PermissionDenied));
    }
    let pause = self.hook.borrow_mut().pause_unlink.take();
    if let Some((entered, release)) = pause {
      entered.notify_one();
      release.notified().await;
    }
    self.inner.fs_unlink(path).await
  }

  fn fs_rmdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_rmdir(path)
  }

  async fn fs_rename<'a, 'b, 'c>(&'a self, src: PathView<'b>, dst: PathView<'c>) -> IoResult<()> {
    let res = self.inner.fs_rename(src, dst).await;
    if res.is_ok() {
      self.renamed_ckpt.set(true);
    }
    res
  }

  async fn fs_sync_dir<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    if self.hook.borrow().fail_sync_dir {
      self.hook.borrow_mut().fail_sync_dir = false;
      return Err(StdIoError::other("injected sync_dir error").into());
    }
    self.inner.fs_sync_dir(path).await
  }

  fn fs_read_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b> {
    self.inner.fs_read_dir(path)
  }
}
