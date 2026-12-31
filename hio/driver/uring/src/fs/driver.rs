use hio_fsblock::op::{run_fd_blocking, run_fd_blocking_unit};
use hio_linux_sys::block::{
  block_size_byte_blk_fd, default_sector_byte, discard_block_fd, logical_sector_byte_blk_fd,
};
use hio_trait::ErrorKind;

use super::{file::*, op::*, *};

impl UringDriver {
  /// Resolves the descriptor a file operation addresses.
  ///
  /// The handle must belong to this loop and still own a descriptor; an
  /// operation submitted after an asynchronous close took the descriptor away
  /// is rejected instead of touching a stale descriptor number.
  pub(crate) fn file_target(&self, file: &UringFile) -> IoResult<FileTarget> {
    if !file.belongs_to(&self.inner) {
      return Err(IoError::invalid_input(TXT_FOREIGN_FILE));
    }
    let fd = file.cloned_fd()?;
    // A reserved index becomes usable here, before the entry that names it is
    // built; a refused registration falls back to the raw descriptor. Once the
    // slot is registered the steady-state path skips the driver borrow.
    let fixed_idx = file.fixed_idx().and_then(|idx| {
      if file.slot_ready() {
        return Some(idx);
      }
      let mut inner = self.inner.try_borrow_mut().ok()?;
      let DriverInner { fixed_fd, ring, .. } = &mut *inner;
      let ok = fixed_fd.commit(ring, idx);
      if ok {
        file.mark_slot_ready();
      }
      ok.then_some(idx)
    });
    Ok((fd, fixed_idx))
  }

  /// Queries usable capacity in bytes (`BLKGETSIZE64` via the disk pool on
  /// Linux block devices, async `statx` size on regular files).
  pub async fn block_size_byte(&self, file: &UringFile) -> IoResult<u64> {
    let (fd, _fixed_idx) = self.file_target(file)?;
    let st = self.file_stat(file).await?;
    if (st.mode & libc::S_IFMT) == libc::S_IFBLK {
      let pool = self.fs_pool()?;
      return run_fd_blocking(pool, fd, block_size_byte_blk_fd).await;
    }
    Ok(st.size)
  }

  /// Queries logical sector size in bytes (`BLKSSZGET` via the disk pool on
  /// Linux block devices, page size / 4096 on regular files).
  pub async fn logical_sector_byte(&self, file: &UringFile) -> IoResult<u32> {
    let (fd, _fixed_idx) = self.file_target(file)?;
    let st = self.file_stat(file).await?;
    if (st.mode & libc::S_IFMT) == libc::S_IFBLK {
      let pool = self.fs_pool()?;
      return run_fd_blocking(pool, fd, logical_sector_byte_blk_fd).await;
    }
    Ok(default_sector_byte())
  }

  /// Discards `[offset, offset + len)` via the disk pool (`BLKDISCARD`) on
  /// block devices or asynchronous `IORING_OP_FALLOCATE` hole punch on regular
  /// files.
  pub async fn discard_range(&self, file: &UringFile, offset: u64, len: u64) -> IoResult<()> {
    if len == 0 {
      return Ok(());
    }
    if offset.checked_add(len).is_none() {
      return Err(IoError::new(ErrorKind::InvalidInput));
    }
    let (fd, fixed_idx) = self.file_target(file)?;
    let st = self.file_stat(file).await?;
    match st.mode & libc::S_IFMT {
      libc::S_IFREG => {
        if offset.checked_add(len).is_none_or(|end| end > MAX_OFF) {
          return Err(IoError::new(ErrorKind::InvalidInput));
        }
        OpFuture::new(
          &self.inner,
          FallocateOp {
            fd,
            fixed_idx,
            mode: libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            off: offset,
            len,
          },
        )
        .await
        .map_err(|err| {
          if matches!(err.raw_os_error(), Some(libc::EOPNOTSUPP | libc::ENOSYS)) {
            IoError::new(ErrorKind::Unsupported)
          } else {
            err
          }
        })
      }
      libc::S_IFBLK => {
        let pool = self.fs_pool()?;
        run_fd_blocking_unit(pool, fd, move |raw_fd| {
          discard_block_fd(raw_fd, offset, len)
        })
        .await
      }
      _ => Err(IoError::new(ErrorKind::Unsupported)),
    }
  }
}

impl FsDriver for UringDriver {
  type File = UringFile;

  fn file_open<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    opt: OpenOpt,
  ) -> impl Future<Output = IoResult<Self::File>> + use<'a, 'b> {
    // The path is encoded and the flags are settled before the future is built,
    // so `'b` never reaches the returned value.
    let cpath = encode_open_path(&self.inner, path.as_path());
    let flag_res = open_flag(&opt);
    let direct = opt.direct;
    let truncate = opt.truncate;
    let driver = Rc::downgrade(&self.inner);
    async move {
      let (mut flag, mode) = flag_res?;
      if direct {
        flag |= libc::O_DIRECT;
      }
      let path = cpath?;
      // A local lookup without truncation answers in a few microseconds, so
      // opening inline saves the ring round trip. A lookup that exceeds the
      // slow bound permanently advances the streak without resetting on fast
      // opens, preventing slow/fast alternating jitter.
      if self.inline_open && !self.open_inline_off.get() && !truncate {
        let started = Instant::now();
        let res = retry_eintr(|| {
          // SAFETY: `path` owns a NUL-terminated buffer alive for the call, and
          // the mode is only consulted when a creation flag is set.
          unsafe { libc::openat(libc::AT_FDCWD, path.as_ptr(), flag, mode) }
        });
        if started.elapsed() > INLINE_OPEN_SLOW {
          self.note_open_slow(true);
        }
        let raw = res?;
        // SAFETY: the successful call returned a fresh descriptor that this
        // value now owns exclusively.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        return Ok(UringFile::from_owned_fd(
          fd,
          driver,
          &self.fixed_fd_on,
          direct,
        ));
      }
      let fd = OpFuture::new(&self.inner, OpenAtOp { path, flag, mode }).await?;
      Ok(UringFile::from_owned_fd(
        fd,
        driver,
        &self.fixed_fd_on,
        direct,
      ))
    }
  }

  fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.file_target(file);
    let bad_off = off > MAX_OFF;
    // A direct read keeps the ring: only a buffered read can be proven
    // non-blocking from user space, and a direct transfer must not wait on the
    // device inside the loop.
    let buffered = !file.direct && self.inline_probe;
    async move {
      let mut buf = buf;
      let (fd, fixed_idx) = match target {
        Ok(pair) => pair,
        Err(err) => return (Err(err), buf),
      };
      if bad_off {
        return (Err(range_error()), buf);
      }
      let cap = buf.buf_cap().min(MAX_RW_LEN);
      let buf_index = self.fixed_buf_index(buf.buf_mut_ptr().cast_const(), cap);
      if buffered
        && buf_index.is_none()
        && cap != 0
        && cap < FAST_READ_MAX
        && !file.nowait_off.get()
        && !file.read_probe_off.get()
      {
        let iov = IoSliceMutRaw {
          ptr: buf.buf_mut_ptr(),
          len: cap,
        };
        match nowait_preadv(fd.as_raw_fd(), ptr::from_ref(&iov), 1, off) {
          Nowait::Done(n) => {
            file.note_read_miss(false);
            // SAFETY: the kernel filled `n` bytes of the offered capacity, and
            // `n <= cap <= buf_cap`, so the visible prefix stays within the
            // buffer.
            unsafe { buf.set_len(n) };
            return (Ok(n), buf);
          }
          Nowait::Unsupported | Nowait::NotSupported => file.nowait_off.set(true),
          Nowait::Retry => file.note_read_miss(true),
        }
      }
      OpFuture::new(
        &self.inner,
        ReadAtOp {
          fd,
          fixed_idx,
          buf_index,
          off,
          buf,
        },
      )
      .await
    }
  }

  fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.file_target(file);
    let bad_off = off > MAX_OFF;
    async move {
      let (fd, fixed_idx) = match target {
        Ok(pair) => pair,
        Err(err) => return (Err(err), buf),
      };
      if bad_off {
        return (Err(range_error()), buf);
      }
      let len = buf.buf_len().min(MAX_RW_LEN);
      let buf_index = self.fixed_buf_index(buf.buf_ptr(), len);
      if len != 0 && buf_index.is_none() {
        let iov = IoSliceRaw {
          ptr: buf.buf_ptr(),
          len,
        };
        if let Some(res) = file.try_fast_write(fd.as_raw_fd(), &[iov], off, self.inline_probe) {
          return (res, buf);
        }
      }
      OpFuture::new(
        &self.inner,
        WriteAtOp {
          fd,
          fixed_idx,
          buf_index,
          off,
          buf,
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
    let flag = match mode {
      // Both levels only promise that the file content reached the device.
      SyncMode::Data | SyncMode::Barrier => IORING_FSYNC_DATASYNC,
      // The strictest level flushes metadata as well.
      SyncMode::Full => 0,
    };
    async move {
      let (fd, fixed_idx) = target?;
      OpFuture::new(
        &self.inner,
        SyncOp {
          fd,
          fixed_idx,
          flag,
        },
      )
      .await
    }
  }

  fn file_set_len<'a>(
    &'a self,
    file: &'a Self::File,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.file_target(file);
    // The probe decides once whether the kernel knows the asynchronous entry;
    // an older kernel then uses the synchronous call instead of failing.
    let use_uring = self.supports_op(op_code::OP_FTRUNCATE);
    async move {
      let (fd, fixed_idx) = target?;
      if len > MAX_OFF {
        return Err(range_error());
      }
      if use_uring {
        OpFuture::new(&self.inner, FtruncateOp { fd, fixed_idx, len }).await
      } else {
        // Offload fallback truncation to the disk pool so an older kernel
        // without `IORING_OP_FTRUNCATE` never blocks the event-loop thread.
        let pool = self.fs_pool()?;
        run_fd_blocking_unit(pool, fd, move |raw_fd| ftruncate_blocking(raw_fd, len)).await
      }
    }
  }

  fn file_alloc<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.file_target(file);
    let end = off
      .checked_add(len)
      .filter(|&end| off <= MAX_OFF && end <= MAX_OFF);
    async move {
      let (fd, fixed_idx) = target?;
      if end.is_none() {
        return Err(range_error());
      }
      OpFuture::new(
        &self.inner,
        FallocateOp {
          fd,
          fixed_idx,
          // Keeping the size keeps the inode length untouched, so a reservation
          // can never extend a file that the caller did not ask to grow.
          mode: libc::FALLOC_FL_KEEP_SIZE,
          off,
          len,
        },
      )
      .await
    }
  }

  fn file_advise<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    mode: Advise,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.file_target(file);
    let advice = match mode {
      Advise::DontNeed => libc::POSIX_FADV_DONTNEED,
      Advise::Sequential => libc::POSIX_FADV_SEQUENTIAL,
      Advise::Random => libc::POSIX_FADV_RANDOM,
    };
    async move {
      let (fd, fixed_idx) = target?;
      if off > MAX_OFF {
        return Err(range_error());
      }
      // A zero length advises `[off, EOF)`, and a range whose end escapes the
      // kernel's signed offset field advises the same tail: one entry covers it
      // instead of looping over an enormous chunk count.
      if len == 0 || off.checked_add(len).is_none_or(|end| end >= MAX_OFF) {
        return OpFuture::new(
          &self.inner,
          FadviseOp {
            fd,
            fixed_idx,
            off,
            len: 0,
            advice,
          },
        )
        .await;
      }
      // The kernel field is 32 bits wide, so a longer range is advised in
      // chunks instead of being narrowed to a wrong (possibly zero) length.
      let mut cur_off = off;
      let mut rem = len;
      while rem > 0 {
        let chunk = rem.min(u64::from(u32::MAX)) as u32;
        OpFuture::new(
          &self.inner,
          FadviseOp {
            fd: Rc::clone(&fd),
            fixed_idx,
            off: cur_off,
            len: chunk,
            advice,
          },
        )
        .await?;
        cur_off = cur_off.saturating_add(u64::from(chunk));
        rem -= u64::from(chunk);
      }
      Ok(())
    }
  }

  fn file_block_size_byte<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<u64>> + use<'a> {
    UringDriver::block_size_byte(self, file)
  }

  fn file_logical_sector_byte<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<u32>> + use<'a> {
    UringDriver::logical_sector_byte(self, file)
  }

  fn file_discard_range<'a>(
    &'a self,
    file: &'a Self::File,
    offset: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    UringDriver::discard_range(self, file, offset, len)
  }

  fn file_stat<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a> {
    let target = self.file_target(file);
    async move {
      let (fd, _fixed_idx) = target?;
      OpFuture::new(&self.inner, FileStatxOp { fd }).await
    }
  }

  fn file_close<'a>(
    &'a self,
    mut file: Self::File,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    // The handle stops naming the descriptor before the close is submitted, so
    // a later operation cannot reach a number the kernel is releasing.
    let fd_rc = file.detach_fd_rc();
    let async_close = self.supports_op(op_code::OP_CLOSE);
    async move {
      let Some(fd_rc) = fd_rc else {
        return Err(IoError::invalid_input(TXT_FILE_CLOSED));
      };
      // A cancelled request may still hold a clone; its completion then closes
      // the descriptor, so no close entry is submitted here.
      let Some(fd) = Rc::into_inner(fd_rc) else {
        return Ok(());
      };
      if !async_close {
        // Older kernels without `OP_CLOSE` (or probe support) close
        // synchronously and report success.
        drop(fd);
        return Ok(());
      }
      OpFuture::new(&self.inner, CloseOp { fd }).await
    }
  }

  fn fs_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b> {
    let cpath = encode_open_path(&self.inner, path.as_path());
    async move {
      let path = cpath?;
      OpFuture::new(&self.inner, PathStatxOp { path }).await
    }
  }

  fn fs_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    let cpath = encode_open_path(&self.inner, path.as_path());
    async move {
      let path = cpath?;
      OpFuture::new(&self.inner, MkdirOp { path }).await
    }
  }

  async fn fs_mkdir_all(&self, path: PathView<'_>) -> IoResult<()> {
    mkdir_all_with(self, path).await
  }

  fn fs_unlink<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    let cpath = encode_open_path(&self.inner, path.as_path());
    async move {
      let path = cpath?;
      OpFuture::new(&self.inner, UnlinkOp { path, flag: 0 }).await
    }
  }

  fn fs_rmdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    let cpath = encode_open_path(&self.inner, path.as_path());
    async move {
      let path = cpath?;
      OpFuture::new(
        &self.inner,
        UnlinkOp {
          path,
          flag: libc::AT_REMOVEDIR,
        },
      )
      .await
    }
  }

  fn fs_rename<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    let csrc = encode_open_path(&self.inner, src.as_path());
    let cdst = encode_open_path(&self.inner, dst.as_path());
    async move {
      let src = csrc?;
      let dst = cdst?;
      OpFuture::new(&self.inner, RenameOp { src, dst }).await
    }
  }

  fn fs_sync_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    let cpath = encode_open_path(&self.inner, path.as_path());
    let async_close = self.supports_op(op_code::OP_CLOSE);
    async move {
      let path = cpath?;
      let fd = OpFuture::new(
        &self.inner,
        OpenAtOp {
          path,
          flag: libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
          mode: 0,
        },
      )
      .await?;
      let (sync_res, fd) = OpFuture::new(&self.inner, FsyncOwnedOp { fd }).await;
      // The descriptor is released on both outcomes; an fsync failure keeps its
      // own error instead of being masked by the close.
      let close_res = if async_close {
        OpFuture::new(&self.inner, CloseOp { fd }).await
      } else {
        drop(fd);
        Ok(())
      };
      sync_res.and(close_res)
    }
  }

  fn fs_read_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b> {
    let path = path.to_path_buf();
    async move {
      let pool = self.fs_pool()?;
      pool.run_blocking(move || read_dir_entry_li(&path)).await
    }
  }
}

impl MkdirHost for UringDriver {
  #[inline]
  fn dir_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.fs_mkdir(path)
  }

  #[inline]
  fn dir_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b> {
    self.fs_stat(path)
  }
}
