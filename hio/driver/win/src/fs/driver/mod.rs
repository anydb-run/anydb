use std::{fs, future::Future, os::windows::io::AsRawHandle, rc::Rc, time::Instant};

#[cfg(feature = "tcp")]
use hio_trait::SendFileDriver;
use hio_trait::{
  Advise, BufResult, DirEntry, FileStat, FsDriver, IoBuf, IoBufMut, IoError, IoResult, OpenOpt,
  PathView, SyncMode, TXT_FILE_CLOSED, TXT_FOREIGN_FILE,
};
use windows_sys::Win32::Storage::FileSystem::SetFileCompletionNotificationModes;

use super::{
  ov::{OvWrite, read_ov_at, write_ov_at},
  *,
};
#[cfg(feature = "test-support")]
use crate::offload::INFLIGHT_MAX;
use crate::{
  fs_bulk::read_dir_entry_wide, iocp::WinDriver, key::SLOT_COMPLETION_KEY, offload::OffloadHandle,
  path::path_view_to_wide,
};

/// Fixed-table coordinates of one ring operation.
///
/// The pair of indices names an entry of the ring's registered file and buffer
/// tables, and `buf_off` is the byte offset inside that registered buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixedIoRef {
  /// Position of the file handle in the ring's registered table.
  pub file_idx: u32,
  /// Position of the buffer in the ring's registered table.
  pub buf_idx: u32,
  /// Byte offset inside the registered buffer.
  pub buf_off: u32,
}

mod open;
mod ring;
mod rw;

use ring::ring_flush;
use rw::{WriteReq, read_at_with, write_at_with};
#[cfg(feature = "test-support")]
impl WinDriver {
  /// Jobs, staged inline completions and unpolled results still owned here.
  pub fn fs_offload_pending_cnt(&self) -> usize {
    self
      .find_offload()
      .map_or(0, |offload| offload.pending_cnt())
  }

  /// Payloads of cancelled offload jobs still waiting for their completion.
  pub fn fs_offload_orphan_cnt(&self) -> usize {
    self
      .find_offload()
      .map_or(0, |offload| offload.orphan_cnt())
  }

  /// Wake calls the offload worker issued for finished jobs.
  pub fn fs_offload_wake_cnt(&self) -> usize {
    self.find_offload().map_or(0, |offload| offload.wake_cnt())
  }

  /// Jobs one loop keeps in flight on the offload worker, closes included.
  pub fn fs_offload_inflight_max(&self) -> usize {
    INFLIGHT_MAX
  }
}

impl FsDriver for WinDriver {
  type File = WinFile;

  fn file_open<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    opt: OpenOpt,
  ) -> impl Future<Output = IoResult<Self::File>> + use<'a, 'b> {
    // The path and the parameters are settled before the future is built, so
    // `'b` never reaches the returned value.
    let wide = path_view_to_wide(path);
    let param = open_param(opt);
    let append = opt.append;
    let direct = opt.direct;
    let driver = Rc::downgrade(self.inner());
    async move {
      let param = param?;
      let wide = wide?;
      let owned = if self.open_inline_now() {
        // A lookup that already answered quickly through the worker answers
        // just as quickly on this thread, so running it here saves the whole
        // hand-off and the loop turn an offload slot would cost.
        let started = Instant::now();
        let opened = open_handle(&wide, param.access, param.disposition, param.file_attr);
        self.note_open_time(started.elapsed());
        opened?
      } else {
        let offload = self.offload()?;
        if self.open_time_needed() {
          // Time only `open_handle` inside the worker closure so cold worker
          // thread startup cannot mask a fast local path and prevent arming.
          let (opened, elapsed) = offload
            .run_blocking(move || {
              let started = Instant::now();
              let opened = open_handle(&wide, param.access, param.disposition, param.file_attr);
              Ok((opened, started.elapsed()))
            })
            .await?;
          let owned = opened?;
          self.note_open_time(elapsed);
          owned
        } else {
          offload
            .run_blocking(move || {
              open_handle(&wide, param.access, param.disposition, param.file_attr)
            })
            .await?
        }
      };
      let handle = owned.as_raw_handle();
      self.associate_handle(handle, SLOT_COMPLETION_KEY)?;
      // SAFETY: the handle is live, associated with this loop's port, and not
      // touched by another thread for the duration of the call.
      let skip_iocp = unsafe { SetFileCompletionNotificationModes(handle, NOTIFY_MODE) } != 0;
      Ok(WinFile::new(owned, append, direct, skip_iocp, driver))
    }
  }

  fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.file_target(file);
    let skip_iocp = file.skip_iocp;
    async move { read_at_with(self, target, buf, off, skip_iocp).await }
  }

  fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.file_target(file);
    let skip_iocp = file.skip_iocp;
    let append = file.append;
    async move {
      write_at_with(
        self,
        WriteReq {
          target,
          buf,
          off,
          append,
          skip_iocp,
        },
      )
      .await
    }
  }

  fn file_sync<'a>(
    &'a self,
    file: &'a Self::File,
    mode: SyncMode,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.file_target(file);
    async move {
      let file_rc = target?;
      if self.ring_flush_supported() {
        return ring_flush(self, &file_rc, mode).await;
      }
      let offload = self.offload()?;
      let handle = OffloadHandle::new(&file_rc);
      offload
        .run_blocking_with(file_rc, move || sync_handle(handle.raw()))
        .await
        .0
    }
  }

  fn file_set_len<'a>(
    &'a self,
    file: &'a Self::File,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.file_target(file);
    let valid = len <= MAX_OFF;
    async move {
      let file_rc = target?;
      if !valid {
        return Err(range_error());
      }
      let offload = self.offload()?;
      let handle = OffloadHandle::new(&file_rc);
      offload
        .run_blocking_with(file_rc, move || set_len_handle(handle.raw(), len))
        .await
        .0
    }
  }

  fn file_alloc<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.file_target(file);
    let end = off.checked_add(len).filter(|&end| end <= MAX_OFF);
    async move {
      let file_rc = target?;
      let Some(end) = end else {
        return Err(range_error());
      };
      if len == 0 {
        return Ok(());
      }
      let offload = self.offload()?;
      let handle = OffloadHandle::new(&file_rc);
      offload
        .run_blocking_with(file_rc, move || alloc_handle(handle.raw(), end))
        .await
        .0
    }
  }

  fn file_advise<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    _mode: Advise,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.file_target(file);
    let valid = off.checked_add(len).is_some_and(|end| end <= MAX_OFF);
    async move {
      let _file_rc = target?;
      if !valid {
        return Err(range_error());
      }
      // Windows has no page-cache advice that matches the portable hint, and
      // the data stays correct without one.
      Ok(())
    }
  }

  fn file_stat<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a> {
    let target = self.file_target(file);
    async move {
      let file_rc = target?;
      let offload = self.offload()?;
      let handle = OffloadHandle::new(&file_rc);
      offload
        .run_blocking_with(file_rc, move || stat_handle(handle.raw()))
        .await
        .0
    }
  }

  fn file_close<'a>(
    &'a self,
    mut file: Self::File,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    // The handle stops naming the file before the future is returned, so no
    // later operation of this loop can reach it. A rejected handle is consumed
    // as well: its handle is released through the offload worker even though
    // the future reports why the close was refused.
    let result = if !file.belongs_to(self.inner()) {
      Err(invalid_input(TXT_FOREIGN_FILE))
    } else if file.handle.is_none() {
      Err(invalid_input(TXT_FILE_CLOSED))
    } else {
      Ok(())
    };
    let handle = file.handle.take();
    async move {
      let closed = match handle {
        Some(handle) => match Rc::try_unwrap(handle) {
          Ok(owned) => {
            let offload = self.offload()?;
            offload
              .run_close(move || -> IoResult<()> {
                // Closing the last handle can park on a busy volume filter, so
                // the worker owns the drop instead of this loop thread. The
                // close reserve keeps it from queueing behind the ordinary
                // submissions that may already fill the worker.
                drop(owned);
                Ok(())
              })
              .await
          }
          // Another in-flight operation still owns a clone, so dropping this
          // reference cannot close the operating-system handle here.
          Err(shared) => {
            drop(shared);
            Ok(())
          }
        },
        None => Ok(()),
      };
      match result {
        Ok(()) => closed,
        Err(err) => Err(err),
      }
    }
  }

  fn fs_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b> {
    let wide = path_view_to_wide(path);
    async move {
      let wide = wide?;
      let offload = self.offload()?;
      offload.run_blocking(move || stat_path(&wide)).await
    }
  }

  fn fs_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    let wide = path_view_to_wide(path);
    async move {
      let wide = wide?;
      let offload = self.offload()?;
      offload.run_blocking(move || mkdir_wide(&wide)).await
    }
  }

  fn fs_mkdir_all<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    // An empty path names the tree that already exists, so nothing is created
    // and no allocation or worker is needed.
    let path = (!path.is_empty()).then(|| path.to_path_buf());
    async move {
      let Some(path) = path else {
        return Ok(());
      };
      let offload = self.offload()?;
      offload
        .run_blocking(move || fs::create_dir_all(&path).map_err(IoError::from))
        .await
    }
  }

  fn fs_unlink<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    let wide = path_view_to_wide(path);
    async move {
      let wide = wide?;
      let offload = self.offload()?;
      offload.run_blocking(move || unlink_wide(&wide)).await
    }
  }

  fn fs_rmdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    let wide = path_view_to_wide(path);
    async move {
      let wide = wide?;
      let offload = self.offload()?;
      offload.run_blocking(move || rmdir_wide(&wide)).await
    }
  }

  fn fs_rename<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    let src = path_view_to_wide(src);
    let dst = path_view_to_wide(dst);
    async move {
      let src = src?;
      let dst = dst?;
      let offload = self.offload()?;
      offload.run_blocking(move || rename_wide(&src, &dst)).await
    }
  }

  fn fs_sync_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    let wide = path_view_to_wide(path);
    async move {
      let wide = wide?;
      let offload = self.offload()?;
      offload.run_blocking(move || sync_dir_wide(&wide)).await
    }
  }

  fn fs_read_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b> {
    let wide = path_view_to_wide(path);
    async move {
      let wide = wide?;
      let offload = self.offload()?;
      offload
        .run_blocking(move || read_dir_entry_wide(&wide))
        .await
    }
  }
}

#[cfg(feature = "tcp")]
impl SendFileDriver for WinDriver {
  fn send_file_raw<'a>(
    &'a self,
    file: &'a Self::File,
    sock: &'a Self::Sock,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<u64>> + use<'a> {
    let target = self.file_target(file);
    async move {
      // The clone keeps the handle valid for reads until the transfer
      // completes or the driver drains its abandoned cancellation.
      let file_rc = target?;
      // SAFETY: the clone above upholds the contract that keeps the raw handle
      // readable until the transfer or its cancellation finished.
      unsafe {
        self
          .send_file_with_owner(file_rc.as_raw_handle(), sock, off, len, file_rc)
          .await
      }
    }
  }
}
