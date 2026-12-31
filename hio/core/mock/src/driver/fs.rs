//! File-system operations of the mock driver.

use std::{
  future::{Future, ready},
  io,
};

use hio_trait::{
  Advise, BufResult, DirEntry, FileStat, FsDriver, IoBuf, IoBufMut, IoResult, OpenOpt, PathView,
  SendFileDriver, SyncMode,
};

use super::*;
use crate::fs::{MockFile, TXT_TOO_LARGE};

impl SendFileDriver for MockDriver {
  async fn send_file_raw(
    &self,
    file: &Self::File,
    sock: &Self::Sock,
    off: u64,
    len: u64,
  ) -> IoResult<u64> {
    let file_id = file.id_for(self)?;
    let ep_id = sock.id_for(self)?;
    // A 64-bit length exceeds the address space of a 32-bit host; reject the
    // transfer instead of silently shortening it to the largest slice.
    let want = usize::try_from(len).map_err(|_| err(io::ErrorKind::InvalidInput, TXT_TOO_LARGE))?;
    self
      .future_bare(
        OpData::SendFile {
          file_id,
          ep_id,
          off,
        },
        want,
      )
      .await?
      .into_len()
  }
}

impl FsDriver for MockDriver {
  type File = MockFile;

  async fn file_open(&self, path: PathView<'_>, opt: OpenOpt) -> IoResult<MockFile> {
    let done = self
      .future_plain(OpData::Open {
        path: path.to_path_buf(),
        opt,
      })
      .await?;
    Ok(MockFile::new(self, done.into_file()?))
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let file_id = match file.id_for(self) {
      Ok(id) => id,
      Err(err) => return (Err(err), buf),
    };
    self.future_read(OpData::Read { file_id, off }, buf).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let file_id = match file.id_for(self) {
      Ok(id) => id,
      Err(err) => return (Err(err), buf),
    };
    self.future_write(OpData::Write { file_id, off }, buf).await
  }

  async fn file_sync(&self, file: &MockFile, _mode: SyncMode) -> IoResult<()> {
    self
      .future_plain(OpData::Sync {
        file_id: file.id_for(self)?,
      })
      .await?
      .into_unit()
  }

  async fn file_set_len(&self, file: &MockFile, len: u64) -> IoResult<()> {
    self
      .future_plain(OpData::SetLen {
        file_id: file.id_for(self)?,
        len,
      })
      .await?
      .into_unit()
  }

  async fn file_alloc(&self, file: &MockFile, off: u64, len: u64) -> IoResult<()> {
    self
      .future_plain(OpData::Alloc {
        file_id: file.id_for(self)?,
        off,
        len,
      })
      .await?
      .into_unit()
  }

  async fn file_advise(&self, file: &MockFile, off: u64, len: u64, mode: Advise) -> IoResult<()> {
    self
      .future_plain(OpData::Advise {
        file_id: file.id_for(self)?,
        off,
        len,
        mode,
      })
      .await?
      .into_unit()
  }

  async fn file_stat(&self, file: &MockFile) -> IoResult<FileStat> {
    self
      .future_plain(OpData::StatFile {
        file_id: file.id_for(self)?,
      })
      .await?
      .into_stat()
  }

  fn file_close<'a>(&'a self, file: MockFile) -> impl Future<Output = IoResult<()>> + use<'a> {
    // Once ownership transfers, cancelling the wait cannot undo the close.
    ready(file.close(self))
  }

  async fn fs_stat(&self, path: PathView<'_>) -> IoResult<FileStat> {
    self
      .future_plain(OpData::StatPath {
        path: path.to_path_buf(),
      })
      .await?
      .into_stat()
  }

  async fn fs_mkdir(&self, path: PathView<'_>) -> IoResult<()> {
    self
      .future_plain(OpData::Mkdir {
        path: path.to_path_buf(),
      })
      .await?
      .into_unit()
  }

  async fn fs_mkdir_all(&self, path: PathView<'_>) -> IoResult<()> {
    self
      .future_plain(OpData::MkdirAll {
        path: path.to_path_buf(),
      })
      .await?
      .into_unit()
  }

  async fn fs_unlink(&self, path: PathView<'_>) -> IoResult<()> {
    self
      .future_plain(OpData::Unlink {
        path: path.to_path_buf(),
      })
      .await?
      .into_unit()
  }

  async fn fs_rmdir(&self, path: PathView<'_>) -> IoResult<()> {
    self
      .future_plain(OpData::Rmdir {
        path: path.to_path_buf(),
      })
      .await?
      .into_unit()
  }

  async fn fs_rename(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self
      .future_plain(OpData::Rename {
        src: src.to_path_buf(),
        dst: dst.to_path_buf(),
      })
      .await?
      .into_unit()
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self
      .future_plain(OpData::SyncDir {
        path: path.to_path_buf(),
      })
      .await?
      .into_unit()
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self
      .future_plain(OpData::ReadDir {
        path: path.to_path_buf(),
      })
      .await?
      .into_entry()
  }
}
