use super::{
  file::{OpenPath, statx_to_file_stat},
  *,
};

/// Asynchronous open of one path relative to the current directory.
pub(super) struct OpenAtOp {
  /// Encoded path kept alive until the kernel finishes the request.
  pub(super) path: OpenPath,
  /// `O_*` access and behaviour flags.
  pub(super) flag: i32,
  /// Creation permission bits, consulted only when a file is created.
  pub(super) mode: libc::mode_t,
}

impl UringOp for OpenAtOp {
  type Raw = OpenPath;
  type Output = IoResult<OwnedFd>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_OPENAT
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self { path, flag, mode } = self;
    // `CString` owns a boxed byte slice, so moving the value moves only its
    // pointer and length; the encoded bytes stay at a fixed address.
    let sqe = Sqe::prep_openat(libc::AT_FDCWD, path.as_ptr(), flag, mode, key.encode());
    (sqe, path)
  }

  unsafe fn complete(path: OpenPath, res: i32, _cqe_flag: u32) -> IoResult<OwnedFd> {
    drop(path);
    if res < 0 {
      return Err(IoError::from(io::Error::from_raw_os_error(-res)));
    }
    // SAFETY: the completion just opened `res` and this value is its only owner.
    Ok(unsafe { OwnedFd::from_raw_fd(res) })
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<OwnedFd> {
    Err(err)
  }

  fn drop_completed(path: OpenPath, res: i32, _cqe_flag: u32) {
    drop(path);
    if res >= 0 {
      // SAFETY: the orphaned open created `res` and no other owner exists, so
      // this is the only release of that fresh descriptor.
      unsafe { drop(OwnedFd::from_raw_fd(res)) };
    }
  }
}

/// Positional read from one file into one buffer.
pub(super) struct ReadAtOp<B: IoBufMut> {
  /// Descriptor the loop owns, shared with the handle.
  pub(super) fd: Rc<OwnedFd>,
  /// Fixed-table index of the file, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// Registered buffer slot holding the destination, when it has one.
  pub(super) buf_index: Option<u16>,
  /// File offset the read starts at.
  pub(super) off: u64,
  /// Destination buffer.
  pub(super) buf: B,
}

impl<B: IoBufMut> UringOp for ReadAtOp<B> {
  type Raw = (BufRawGuard<B>, Rc<OwnedFd>);
  type Output = BufResult<usize, B>;

  #[inline]
  fn kind(&self) -> u8 {
    if self.buf_index.is_some() {
      op_code::OP_READ_FIXED
    } else {
      op_code::OP_READ
    }
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self {
      fd,
      fixed_idx,
      buf_index,
      off,
      buf,
    } = self;
    let (raw, ptr, cap) = buf.into_raw_mut();
    // The kernel field is 32 bits wide, so a larger buffer is offered its
    // representable prefix.
    let len = cap.min(MAX_RW_LEN) as u32;
    let sqe = match buf_index {
      Some(buf_index) => {
        Sqe::prep_read_fixed(fd.as_raw_fd(), ptr, len, off, buf_index, key.encode())
      }
      None => Sqe::prep_read(fd.as_raw_fd(), ptr, len, off, key.encode()),
    }
    .with_maybe_fixed(fixed_idx);
    // SAFETY: `raw` is the token of the matching split call and is un-restored.
    (sqe, (unsafe { BufRawGuard::new(raw) }, fd))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    // SAFETY: inherited from the trait method contract.
    unsafe { complete_recv(raw, res) }
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}

/// Positional write from one buffer into one file.
pub(super) struct WriteAtOp<B: IoBuf> {
  /// Descriptor the loop owns, shared with the handle.
  pub(super) fd: Rc<OwnedFd>,
  /// Fixed-table index of the file, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// Registered buffer slot holding the source, when it has one.
  pub(super) buf_index: Option<u16>,
  /// File offset the write starts at.
  pub(super) off: u64,
  /// Source buffer.
  pub(super) buf: B,
}

impl<B: IoBuf> UringOp for WriteAtOp<B> {
  type Raw = (BufRawGuard<B>, Rc<OwnedFd>);
  type Output = BufResult<usize, B>;

  #[inline]
  fn kind(&self) -> u8 {
    if self.buf_index.is_some() {
      op_code::OP_WRITE_FIXED
    } else {
      op_code::OP_WRITE
    }
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self {
      fd,
      fixed_idx,
      buf_index,
      off,
      buf,
    } = self;
    let (raw, ptr, len) = buf.into_raw();
    let len = len.min(MAX_RW_LEN) as u32;
    let sqe = match buf_index {
      Some(buf_index) => {
        Sqe::prep_write_fixed(fd.as_raw_fd(), ptr, len, off, buf_index, key.encode())
      }
      None => Sqe::prep_write(fd.as_raw_fd(), ptr, len, off, key.encode()),
    }
    .with_maybe_fixed(fixed_idx);
    // SAFETY: `raw` is the token of the matching split call and is un-restored.
    (sqe, (unsafe { BufRawGuard::new(raw) }, fd))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    // SAFETY: inherited from the trait method contract.
    unsafe { complete_send(raw, res) }
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}

/// Flush of one open file.
pub(super) struct SyncOp {
  /// Descriptor the loop owns, shared with the handle.
  pub(super) fd: Rc<OwnedFd>,
  /// Fixed-table index of the file, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// `IORING_FSYNC_*` flags selecting the durability level.
  pub(super) flag: u32,
}

impl UringOp for SyncOp {
  type Raw = Rc<OwnedFd>;
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_FSYNC
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let sqe = Sqe::prep_fsync(self.fd.as_raw_fd(), self.flag, key.encode())
      .with_maybe_fixed(self.fixed_idx);
    (sqe, self.fd)
  }

  unsafe fn complete(_raw: Self::Raw, res: i32, _cqe_flag: u32) -> IoResult<()> {
    res_ok(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<()> {
    Err(err)
  }
}

/// Flush of an owned descriptor that is handed back afterwards.
///
/// The descriptor travels inside the owner token, so dropping the future while
/// the request is in flight neither closes it under the kernel nor leaks it: it
/// is released when the completion arrives, and the caller closes it on the
/// normal path.
pub(super) struct FsyncOwnedOp {
  /// Directory descriptor the kernel flushes.
  pub(super) fd: OwnedFd,
}

impl UringOp for FsyncOwnedOp {
  type Raw = OwnedFd;
  type Output = (IoResult<()>, OwnedFd);

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_FSYNC
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, OwnedFd) {
    let fd = self.fd;
    let sqe = Sqe::prep_fsync(fd.as_raw_fd(), 0, key.encode());
    (sqe, fd)
  }

  unsafe fn complete(fd: OwnedFd, res: i32, _cqe_flag: u32) -> Self::Output {
    (res_ok(res), fd)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.fd)
  }
}

/// Truncation of one open file.
pub(super) struct FtruncateOp {
  /// Descriptor the loop owns, shared with the handle.
  pub(super) fd: Rc<OwnedFd>,
  /// Fixed-table index of the file, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// New length in bytes.
  pub(super) len: u64,
}

impl UringOp for FtruncateOp {
  type Raw = Rc<OwnedFd>;
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_FTRUNCATE
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let sqe = Sqe::prep_ftruncate(self.fd.as_raw_fd(), self.len, key.encode())
      .with_maybe_fixed(self.fixed_idx);
    (sqe, self.fd)
  }

  unsafe fn complete(_raw: Self::Raw, res: i32, _cqe_flag: u32) -> IoResult<()> {
    res_ok(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<()> {
    Err(err)
  }
}

/// Preallocation of one file range.
pub(super) struct FallocateOp {
  /// Descriptor the loop owns, shared with the handle.
  pub(super) fd: Rc<OwnedFd>,
  /// Fixed-table index of the file, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// `FALLOC_FL_*` behaviour flags.
  pub(super) mode: i32,
  /// First byte of the range.
  pub(super) off: u64,
  /// Length of the range.
  pub(super) len: u64,
}

impl UringOp for FallocateOp {
  type Raw = Rc<OwnedFd>;
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_FALLOCATE
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let sqe = Sqe::prep_fallocate(
      self.fd.as_raw_fd(),
      self.mode,
      self.off,
      self.len,
      key.encode(),
    )
    .with_maybe_fixed(self.fixed_idx);
    (sqe, self.fd)
  }

  unsafe fn complete(_raw: Self::Raw, res: i32, _cqe_flag: u32) -> IoResult<()> {
    res_ok(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<()> {
    Err(err)
  }
}

/// Access-pattern hint for one file range.
pub(super) struct FadviseOp {
  /// Descriptor the loop owns, shared with the handle.
  pub(super) fd: Rc<OwnedFd>,
  /// Fixed-table index of the file, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// First byte of the range.
  pub(super) off: u64,
  /// Length of the range, already narrowed to the kernel field.
  pub(super) len: u32,
  /// `POSIX_FADV_*` advice value.
  pub(super) advice: i32,
}

impl UringOp for FadviseOp {
  type Raw = Rc<OwnedFd>;
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_FADVISE
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let sqe = Sqe::prep_fadvise(
      self.fd.as_raw_fd(),
      self.off,
      self.len,
      self.advice,
      key.encode(),
    )
    .with_maybe_fixed(self.fixed_idx);
    (sqe, self.fd)
  }

  unsafe fn complete(_raw: Self::Raw, res: i32, _cqe_flag: u32) -> IoResult<()> {
    res_ok(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<()> {
    Err(err)
  }
}

/// Metadata lookup of an open file through an empty path.
pub(super) struct FileStatxOp {
  /// Descriptor the loop owns, shared with the handle.
  pub(super) fd: Rc<OwnedFd>,
}

impl UringOp for FileStatxOp {
  type Raw = (BoxRawGuard<Statx>, Rc<OwnedFd>);
  type Output = IoResult<FileStat>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_STATX
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let stat = BoxRawGuard::new(Statx::zeroed());
    // An empty path with `AT_EMPTY_PATH` asks the kernel to describe the
    // descriptor itself instead of a name below the current directory.
    let sqe = Sqe::prep_statx(
      self.fd.as_raw_fd(),
      c"".as_ptr(),
      libc::AT_EMPTY_PATH,
      STATX_BASIC_MASK | STATX_BTIME,
      stat.as_mut_ptr(),
      key.encode(),
    );
    (sqe, (stat, self.fd))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> IoResult<FileStat> {
    let (guard, fd) = raw;
    // The completion proves the kernel finished with the descriptor.
    drop(fd);
    // SAFETY: the completion proves the kernel no longer writes the buffer, and
    // this guard is its only owner.
    let stat = unsafe { guard.into_inner() };
    if res < 0 {
      return Err(IoError::from(io::Error::from_raw_os_error(-res)));
    }
    Ok(statx_to_file_stat(&stat))
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<FileStat> {
    Err(err)
  }
}

/// Metadata lookup of one path relative to the current directory.
pub(super) struct PathStatxOp {
  /// Encoded path kept alive until the kernel finishes the request.
  pub(super) path: OpenPath,
}

impl UringOp for PathStatxOp {
  type Raw = (OpenPath, BoxRawGuard<Statx>);
  type Output = IoResult<FileStat>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_STATX
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let stat = BoxRawGuard::new(Statx::zeroed());
    let sqe = Sqe::prep_statx(
      libc::AT_FDCWD,
      self.path.as_ptr(),
      0,
      STATX_BASIC_MASK | STATX_BTIME,
      stat.as_mut_ptr(),
      key.encode(),
    );
    (sqe, (self.path, stat))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> IoResult<FileStat> {
    let (path, stat) = raw;
    drop(path);
    // SAFETY: the completion proves the kernel no longer writes the buffer,
    // and this guard is its only owner.
    let stat = unsafe { stat.into_inner() };
    if res < 0 {
      return Err(IoError::from(io::Error::from_raw_os_error(-res)));
    }
    Ok(statx_to_file_stat(&stat))
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<FileStat> {
    Err(err)
  }
}

/// Creation of one directory.
pub(super) struct MkdirOp {
  /// Encoded path kept alive until the kernel finishes the request.
  pub(super) path: OpenPath,
}

impl UringOp for MkdirOp {
  type Raw = OpenPath;
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_MKDIRAT
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let sqe = Sqe::prep_mkdirat(libc::AT_FDCWD, self.path.as_ptr(), 0o777, key.encode());
    (sqe, self.path)
  }

  unsafe fn complete(path: OpenPath, res: i32, _cqe_flag: u32) -> IoResult<()> {
    drop(path);
    res_ok(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<()> {
    Err(err)
  }
}

/// Removal of one file or one empty directory.
pub(super) struct UnlinkOp {
  /// Encoded path kept alive until the kernel finishes the request.
  pub(super) path: OpenPath,
  /// `AT_REMOVEDIR` for a directory, zero for a file.
  pub(super) flag: i32,
}

impl UringOp for UnlinkOp {
  type Raw = OpenPath;
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_UNLINKAT
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let sqe = Sqe::prep_unlinkat(libc::AT_FDCWD, self.path.as_ptr(), self.flag, key.encode());
    (sqe, self.path)
  }

  unsafe fn complete(path: OpenPath, res: i32, _cqe_flag: u32) -> IoResult<()> {
    drop(path);
    res_ok(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<()> {
    Err(err)
  }
}

/// Rename of one path onto another.
pub(super) struct RenameOp {
  /// Encoded source path kept alive until the kernel finishes the request.
  pub(super) src: OpenPath,
  /// Encoded destination path kept alive until the request completes.
  pub(super) dst: OpenPath,
}

impl UringOp for RenameOp {
  type Raw = (OpenPath, OpenPath);
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_RENAMEAT
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self { src, dst } = self;
    let sqe = Sqe::prep_renameat(
      libc::AT_FDCWD,
      src.as_ptr(),
      libc::AT_FDCWD,
      dst.as_ptr(),
      0,
      key.encode(),
    );
    (sqe, (src, dst))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> IoResult<()> {
    let (src, dst) = raw;
    drop(src);
    drop(dst);
    res_ok(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<()> {
    Err(err)
  }
}
