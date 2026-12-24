use std::{
  cell::{Cell, RefCell},
  future::Future,
  io::Error as StdIoError,
  rc::Rc,
  time::Duration,
};

use hio::PlatDriver;
use hio_trait::{
  Advise, BufResult, DirEntry, FileStat, FsDriver, IoBuf, IoBufMut, IoDriver, IoResult, OpenOpt,
  PathView, SyncMode,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FsFault {
  SyncDirOnCreateWal,
  WriteWal,
  SyncWalAfterRename,
}

pub struct FaultFsDriver {
  inner: Rc<PlatDriver>,
  fault: RefCell<Option<FsFault>>,
  renamed_ckpt: Cell<bool>,
}

impl FaultFsDriver {
  pub fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      fault: RefCell::new(None),
      renamed_ckpt: Cell::new(false),
    }
  }

  pub fn arm(&self, fault: FsFault) {
    *self.fault.borrow_mut() = Some(fault);
  }
}

impl IoDriver for FaultFsDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;

  const CAP: hio_trait::Cap = <PlatDriver as IoDriver>::CAP;

  fn cap(&self) -> hio_trait::Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for FaultFsDriver {
  type File = <PlatDriver as FsDriver>::File;

  fn file_open<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    opt: OpenOpt,
  ) -> impl Future<Output = IoResult<Self::File>> + use<'a, 'b> {
    self.inner.file_open(path, opt)
  }

  fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.file_read_at(file, buf, off)
  }

  async fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    if *self.fault.borrow() == Some(FsFault::WriteWal) {
      *self.fault.borrow_mut() = None;
      return (Err(StdIoError::other("injected write error").into()), buf);
    }
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync<'a>(&'a self, file: &'a Self::File, mode: SyncMode) -> IoResult<()> {
    if *self.fault.borrow() == Some(FsFault::SyncWalAfterRename) && self.renamed_ckpt.get() {
      *self.fault.borrow_mut() = None;
      return Err(StdIoError::other("injected post-rename wal sync error").into());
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

  fn file_close<'a>(
    &'a self,
    file: Self::File,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_close(file)
  }

  fn file_drop(&self, file: Self::File) {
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

  fn fs_unlink<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_unlink(path)
  }

  fn fs_rmdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_rmdir(path)
  }

  async fn fs_rename<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> IoResult<()> {
    let res = self.inner.fs_rename(src, dst).await;
    if res.is_ok() {
      self.renamed_ckpt.set(true);
    }
    res
  }

  async fn fs_sync_dir<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    if *self.fault.borrow() == Some(FsFault::SyncDirOnCreateWal) {
      *self.fault.borrow_mut() = None;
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
