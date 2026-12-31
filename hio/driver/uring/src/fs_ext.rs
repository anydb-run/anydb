#![cfg(all(target_os = "linux", feature = "fs"))]

//! Extended Linux file operations implementing [`FsExtDriver`] (`readv`/`writev`,
//! raw fd adoption, advisory locking, links and fixed-buffer I/O).

use std::{
  cell::RefCell,
  future::Future,
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  rc::Rc,
};

use hio_posix::{
  MAX_IOV_CNT,
  err::{iov_limit_err, range_error, retry_eintr},
  fs::{
    MAX_OFF, build_flock, hard_link_path, path_to_cstring, read_link, set_time, symlink_path,
    try_lock_fd, unlock_fd,
  },
  guard::{check_raw_fd, set_cloexec},
};
use hio_slab::SlotKey;
use hio_trait::{
  BufResult, FsExtDriver, IoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut, PathOwned, PathView,
};
use libc::{F_RDLCK, F_UNLCK, F_WRLCK, c_short};

use crate::{
  cancel::{CTX_BYTE_CNT, OpFuture, UringOp, res_len},
  fs::{FAST_IOV_CNT, UringFile, WriteMode},
  uring::{
    DriverInner, UringDriver,
    abi::{IORING_FEAT_SUBMIT_STABLE, Sqe, op_code},
  },
  vecio::{FileFd, FileReadVecOp, FileWriteVecOp},
};

/// Positional scatter/gather read.
type ReadVecAtOp<B> = FileReadVecOp<B>;

/// Positional scatter/gather write.
type WriteVecAtOp<B> = FileWriteVecOp<B>;

/// Fixed-buffer positional I/O on registered buffers.
///
/// A read and a write differ only in the operation code and the constness of
/// the buffer pointer, so one structure covers both: the pointer stays mutable
/// internally and a write reborrows it as const.
struct FixedIoAtOp<const WRITE: bool> {
  fd: Rc<OwnedFd>,
  fixed_idx: Option<u32>,
  ptr: *mut u8,
  len: u32,
  off: u64,
  buf_index: u16,
}

impl<const WRITE: bool> UringOp for FixedIoAtOp<WRITE> {
  type Raw = Rc<OwnedFd>;
  type Output = IoResult<usize>;

  #[inline]
  fn kind(&self) -> u8 {
    if WRITE {
      op_code::OP_WRITE_FIXED
    } else {
      op_code::OP_READ_FIXED
    }
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let sqe = if WRITE {
      Sqe::prep_write_fixed(
        self.fd.as_raw_fd(),
        self.ptr.cast_const(),
        self.len,
        self.off,
        self.buf_index,
        key.encode(),
      )
    } else {
      Sqe::prep_read_fixed(
        self.fd.as_raw_fd(),
        self.ptr,
        self.len,
        self.off,
        self.buf_index,
        key.encode(),
      )
    }
    .with_maybe_fixed(self.fixed_idx);
    (sqe, self.fd)
  }

  unsafe fn complete(_raw: Self::Raw, res: i32, _cqe_flag: u32) -> IoResult<usize> {
    res_len(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<usize> {
    Err(err)
  }
}

// Keep direct handles on the ring. If the status flags are unavailable,
// fail adoption rather than risking a blocking inline transfer.
fn prepare_file(raw: RawFd) -> IoResult<bool> {
  let flags = retry_eintr(|| {
    // SAFETY: the caller holds the open descriptor throughout this query.
    unsafe { libc::fcntl(raw, libc::F_GETFL) }
  })?;
  set_cloexec(raw)?;
  Ok(flags & libc::O_DIRECT != 0)
}

impl UringDriver {
  /// Adopts a file without reopening it. An error drops the owned descriptor.
  pub fn file_from_owned_fd(&self, fd: OwnedFd) -> IoResult<UringFile> {
    let direct = prepare_file(fd.as_raw_fd())?;
    Ok(self.adopt_file(fd, direct))
  }

  fn adopt_file(&self, fd: OwnedFd, direct: bool) -> UringFile {
    UringFile::from_owned_fd(fd, Rc::downgrade(&self.inner), &self.fixed_fd_on, direct)
  }

  /// Submits a positional read into registered fixed buffer `buf_index`.
  ///
  /// # Safety
  ///
  /// `[ptr, ptr + len)` must lie within registered slot `buf_index` and remain
  /// unaliased until the returned future finishes or is cancelled and reaped.
  pub async unsafe fn file_read_fixed_at(
    &self,
    file: &UringFile,
    buf_index: u16,
    ptr: *mut u8,
    len: usize,
    off: u64,
  ) -> IoResult<usize> {
    // SAFETY: the caller upholds the fixed-buffer contract of this method.
    unsafe {
      self
        .file_io_fixed_at::<false>(file, buf_index, ptr, len, off)
        .await
    }
  }

  /// Submits a positional write from registered fixed buffer `buf_index`.
  ///
  /// # Safety
  ///
  /// `[ptr, ptr + len)` must lie within registered slot `buf_index` and remain
  /// valid and immutable until the returned future finishes or is cancelled and reaped.
  pub async unsafe fn file_write_fixed_at(
    &self,
    file: &UringFile,
    buf_index: u16,
    ptr: *const u8,
    len: usize,
    off: u64,
  ) -> IoResult<usize> {
    // SAFETY: the caller upholds the fixed-buffer contract of this method.
    unsafe {
      self
        .file_io_fixed_at::<true>(file, buf_index, ptr.cast_mut(), len, off)
        .await
    }
  }

  /// Submits one fixed-buffer positional transfer of a resolved file target.
  ///
  /// # Safety
  ///
  /// `[ptr, ptr + len)` must lie within registered slot `buf_index` and stay
  /// valid and unaliased as the direction requires until the transfer reaps.
  async unsafe fn file_io_fixed_at<const WRITE: bool>(
    &self,
    file: &UringFile,
    buf_index: u16,
    ptr: *mut u8,
    len: usize,
    off: u64,
  ) -> IoResult<usize> {
    let (fd, fixed_idx) = self.file_target(file)?;
    if off > MAX_OFF {
      return Err(range_error());
    }
    let len = len.min(i32::MAX as usize) as u32;
    OpFuture::new(
      &self.inner,
      FixedIoAtOp::<WRITE> {
        fd,
        fixed_idx,
        ptr,
        len,
        off,
        buf_index,
      },
    )
    .await
  }
}

impl FsExtDriver for UringDriver {
  type RawHandle = RawFd;

  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<Self::File> {
    check_raw_fd(raw)?;
    let direct = prepare_file(raw)?;
    // SAFETY: the caller transfers the live descriptor only on success.
    // All fallible checks ran while the caller still owned it.
    let owned = unsafe { OwnedFd::from_raw_fd(raw) };
    Ok(self.adopt_file(owned, direct))
  }

  fn file_readv_at<'a, B: IoVecBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.file_target(file);
    let bad_off = off > MAX_OFF;
    let use_inline = self.has_feat(IORING_FEAT_SUBMIT_STABLE);
    async move {
      let (fd, fixed_idx) = match target {
        Ok(pair) => pair,
        Err(err) => return (Err(err), buf),
      };
      if bad_off {
        return (Err(range_error()), buf);
      }
      if buf.vec_len() == 0 || buf.total_cap() == 0 {
        return (Ok(0), buf);
      }
      // The kernel caps one vectored entry at its own table size; a wider
      // vector is invalid input instead of a silently shortened read.
      if buf.vec_len() > MAX_IOV_CNT {
        return (Err(iov_limit_err()), buf);
      }
      OpFuture::new(
        &self.inner,
        ReadVecAtOp::new(FileFd(fd), off, fixed_idx, buf, use_inline),
      )
      .await
    }
  }

  fn file_writev_at<'a, B: IoVecBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.file_target(file);
    let bad_off = off > MAX_OFF;
    let use_inline = self.has_feat(IORING_FEAT_SUBMIT_STABLE);
    async move {
      let (fd, fixed_idx) = match target {
        Ok(pair) => pair,
        Err(err) => return (Err(err), buf),
      };
      if bad_off {
        return (Err(range_error()), buf);
      }
      if buf.vec_len() == 0 || buf.total_len() == 0 {
        return (Ok(0), buf);
      }
      // The kernel caps one vectored entry at its own table size; a wider
      // vector is invalid input instead of a truncated write reporting success.
      if buf.vec_len() > MAX_IOV_CNT {
        return (Err(iov_limit_err()), buf);
      }
      let seg_cnt = buf.vec_len();
      let mut buf = buf;
      if seg_cnt <= FAST_IOV_CNT
        && self.inline_probe
        && !file.direct
        && file.write_mode.get() != WriteMode::Ring
      {
        let mut iov = [IoSliceRaw::EMPTY; FAST_IOV_CNT];
        let (raw, cnt) = buf.into_raw_vec(&mut iov[..seg_cnt]);
        let res = file.try_fast_write(fd.as_raw_fd(), &iov[..cnt], off, self.inline_probe);
        // SAFETY: `raw` comes from the matching decompose call, and no other
        // owner touched the buffers while the system call ran.
        buf = unsafe { B::from_raw(raw) };
        if let Some(res) = res {
          return (res, buf);
        }
      }
      OpFuture::new(
        &self.inner,
        WriteVecAtOp::new(FileFd(fd), off, fixed_idx, buf, use_inline),
      )
      .await
    }
  }

  async fn file_try_lock_range(
    &self,
    file: &Self::File,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> IoResult<bool> {
    let (fd, _fixed_idx) = self.file_target(file)?;
    let fl = build_flock(
      off,
      len,
      if exclusive {
        F_WRLCK as c_short
      } else {
        F_RDLCK as c_short
      },
    )?;
    try_lock_fd(fd.as_raw_fd(), &fl)
  }

  async fn file_unlock_range(&self, file: &Self::File, off: u64, len: u64) -> IoResult<()> {
    let (fd, _fixed_idx) = self.file_target(file)?;
    let fl = build_flock(off, len, F_UNLCK as c_short)?;
    unlock_fd(fd.as_raw_fd(), &fl)
  }

  fn fs_read_link<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<PathOwned>> + use<'a, 'b> {
    let cpath = path_to_cstring(path.as_path());
    async move {
      let cpath = cpath?;
      let pool = self.fs_pool()?;
      pool.run_blocking(move || read_link(&cpath)).await
    }
  }

  fn fs_symlink<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    let csrc = path_to_cstring(src.as_path());
    let cdst = path_to_cstring(dst.as_path());
    async move {
      let csrc = csrc?;
      let cdst = cdst?;
      let pool = self.fs_pool()?;
      pool.run_blocking(move || symlink_path(&csrc, &cdst)).await
    }
  }

  fn fs_hard_link<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    let csrc = path_to_cstring(src.as_path());
    let cdst = path_to_cstring(dst.as_path());
    async move {
      let csrc = csrc?;
      let cdst = cdst?;
      let pool = self.fs_pool()?;
      pool
        .run_blocking(move || hard_link_path(&csrc, &cdst))
        .await
    }
  }

  fn fs_set_time<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    let cpath = path_to_cstring(path.as_path());
    async move {
      let cpath = cpath?;
      let pool = self.fs_pool()?;
      pool
        .run_blocking(move || set_time(&cpath, atime_ns, mtime_ns))
        .await
    }
  }
}
