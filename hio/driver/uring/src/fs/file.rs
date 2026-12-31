use hio_posix::err::retry_eintr_size;
use hio_trait::NS_PER_SEC;

use super::*;

/// File handle adopted by one loop.
///
/// The value is `!Send` because it holds a weak reference to the loop that owns
/// its descriptor; it lives and dies on that loop's thread.
pub struct UringFile {
  /// Descriptor the loop owns, shared with every in-flight operation so a
  /// cancelled request keeps it open until its completion lands.
  pub(super) fd: Option<Rc<OwnedFd>>,
  /// Index in the loop's fixed-descriptor table, or [`NO_FIXED_IDX`] when the
  /// table had no room and operations address the raw descriptor instead.
  pub(super) fixed_idx: u32,
  /// Whether `fixed_idx` is already registered with this loop.
  ///
  /// The slot is reserved when the handle is adopted and registered on the
  /// first operation, so the steady-state path only reads this flag instead of
  /// borrowing the driver and inspecting the table.
  pub(super) slot_ready: Cell<bool>,
  /// Whether the handle was opened unbuffered.
  ///
  /// A direct transfer keeps the ring path, because its completion is where an
  /// `IORING_OP_*` entry pays off and a synchronous call would block on the
  /// device instead of only on the page cache.
  pub(crate) direct: bool,
  /// Whether this file refused `RWF_NOWAIT`, retiring the inline probe for this
  /// handle only.
  ///
  /// A file system may support the flag on one mount and refuse it on another,
  /// and the answer is a property of the file system rather than of one
  /// direction, so a single flag serves the read and the write probe. The
  /// refusal is remembered per handle instead of disabling the probe for every
  /// file of the loop.
  pub(crate) nowait_off: Cell<bool>,
  /// Consecutive `RWF_NOWAIT` refusals of a buffered write.
  ///
  /// One refusal is a page that is not cached yet; a streak means the file
  /// system cannot complete a buffered write without sleeping.
  pub(super) nowait_retry: Cell<u8>,
  /// Consecutive buffered reads whose inline probe missed.
  pub(super) read_miss: Cell<u8>,
  /// Set once the inline read probe proved useless for this handle.
  pub(super) read_probe_off: Cell<bool>,
  /// How this handle submits its buffered writes.
  pub(crate) write_mode: Cell<WriteMode>,
  /// Loop that owns this handle.
  pub(super) driver: Weak<RefCell<DriverInner>>,
}

/// How one handle submits a buffered write.
///
/// A buffered write never runs a blocking `pwritev` on the event-loop thread:
/// it either completes non-blockingly via `RWF_NOWAIT` or submits directly to
/// the ring.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum WriteMode {
  /// Probe `RWF_NOWAIT`, then submit to the ring on miss.
  Probe,
  /// Submit every write directly to the ring.
  ///
  /// Reached once [`NOWAIT_RETRY_MAX`] probes or `EOPNOTSUPP` proved that
  /// probing cannot complete buffered writes without sleeping.
  Ring,
}

/// Entries the inline `RWF_NOWAIT` fast path keeps on the stack.
pub(crate) const FAST_IOV_CNT: usize = 8;

/// Outcome of one inline `RWF_NOWAIT` attempt.
pub(crate) enum Nowait {
  /// The kernel completed the transfer or accepted a write prefix.
  Done(usize),
  /// The file system refuses `RWF_NOWAIT` altogether (`EOPNOTSUPP`).
  NotSupported,
  /// The probe hit a hard error, so every later call skips probing and lets the ring report it.
  Unsupported,
  /// The page is not ready or the file system refuses nowait transfers; the
  /// caller falls back to the ring.
  Retry,
}

/// Byte count from which a buffered read skips the inline `RWF_NOWAIT` probe.
///
/// Larger reads would otherwise pay a kernel worker round trip even when cached.
pub(crate) const FAST_READ_MAX: usize = 2 * 1024 * 1024;

/// Consecutive `RWF_NOWAIT` refusals after which buffered writes leave the ring.
///
/// A file system that keeps answering `EAGAIN` cannot complete a buffered write
/// without sleeping, so `io_uring` punts every such entry to its worker pool and
/// pays one thread hand-off per write. After this many refusals the handle
/// performs the same blocking call the caller of `std::fs` would, without the
/// hand-off.
pub(crate) const NOWAIT_RETRY_MAX: u8 = 3;

/// Consecutive buffered reads whose inline probe missed before it is retired.
///
/// A probe that keeps missing costs one system call on top of the ring entry it
/// still needs, so a handle that streams uncached data stops paying it.
pub(crate) const READ_MISS_MAX: u8 = 8;

/// Blocking time after which the handle stops opening paths inline.
///
/// A lookup that took this long may have waited on a network file system, so
/// later opens of this loop return to the ring instead of stalling the loop.
pub(super) const INLINE_OPEN_SLOW: Duration = Duration::from_micros(500);

/// Classifies one `RWF_NOWAIT` refusal.
///
/// Only `EAGAIN` means the operation would have slept, so only that answer
/// counts toward the inline switch. Every other error describes a call the
/// file system or descriptor cannot serve; probing again would repeat it, so
/// the probe retires and the ring reports the error to the caller.
#[inline]
pub(super) fn nowait_refusal(err: Option<i32>) -> Nowait {
  match err {
    Some(libc::EAGAIN) => Nowait::Retry,
    Some(libc::EOPNOTSUPP) => Nowait::NotSupported,
    _ => Nowait::Unsupported,
  }
}

/// Tries one non-blocking positional read into `iov`.
///
/// A page-cache hit returns without sleeping; a miss reports [`Nowait::Retry`]
/// so the caller lets the ring wait for the device.
pub(crate) fn nowait_preadv(fd: RawFd, iov: *const IoSliceMutRaw, cnt: usize, off: u64) -> Nowait {
  let res = retry_eintr_size(|| {
    // SAFETY: `iov` names `cnt` initialized entries backed by live writable
    // buffers, and `RWF_NOWAIT` makes the kernel return without sleeping.
    unsafe {
      libc::preadv2(
        fd,
        iov.cast::<libc::iovec>(),
        cnt as libc::c_int,
        off as libc::off_t,
        libc::RWF_NOWAIT,
      )
    }
  });
  match res {
    Ok(n) => Nowait::Done(n),
    Err(err) => nowait_refusal(err.raw_os_error()),
  }
}

/// Tries one non-blocking positional vectored write.
///
/// A buffered write to a regular file is otherwise punted to the io-wq worker
/// pool, which costs one thread hand-off per write. `RWF_NOWAIT` asks the kernel
/// to return `EAGAIN` instead of sleeping, so the caller can fall back to the
/// ring only when the page really is not ready. Any other refusal retires the
/// probe, because the ring path reproduces that error through the normal
/// completion.
pub(crate) fn nowait_pwritev(fd: RawFd, iov: *const IoSliceRaw, cnt: usize, off: u64) -> Nowait {
  let res = retry_eintr_size(|| {
    // SAFETY: `iov` names `cnt` initialized entries backed by live buffers, and
    // `RWF_NOWAIT` makes the kernel return without sleeping.
    unsafe {
      libc::pwritev2(
        fd,
        iov.cast::<libc::iovec>(),
        cnt as libc::c_int,
        off as libc::off_t,
        libc::RWF_NOWAIT,
      )
    }
  });
  match res {
    Ok(n) => Nowait::Done(n),
    Err(err) => nowait_refusal(err.raw_os_error()),
  }
}

impl UringFile {
  /// Adopts an already-validated file descriptor under `driver` ownership.
  ///
  /// The descriptor takes a fixed-table slot when the loop has one, so the
  /// steady-state read and write entries carry an index instead of a raw
  /// descriptor. A loop without a table, or one whose table is full, keeps the
  /// raw descriptor and behaves exactly as before.
  pub(crate) fn from_owned_fd(
    fd: OwnedFd,
    driver: Weak<RefCell<DriverInner>>,
    fixed_fd_on: &Cell<bool>,
    direct: bool,
  ) -> Self {
    let fixed_idx = driver
      .upgrade()
      .and_then(|rc| {
        let mut inner = rc.try_borrow_mut().ok()?;
        inner.drain_release_fd_li();
        let DriverInner { fixed_fd, ring, .. } = &mut *inner;
        // The index is only reserved here; the kernel learns it when the first
        // operation names it, so a handle that never transfers anything pays no
        // table update.
        fixed_fd.reserve(ring, fd.as_raw_fd(), fixed_fd_on)
      })
      .unwrap_or(NO_FIXED_IDX);
    Self {
      fd: Some(Rc::new(fd)),
      fixed_idx,
      slot_ready: Cell::new(false),
      direct,
      nowait_off: Cell::new(false),
      nowait_retry: Cell::new(0),
      read_miss: Cell::new(0),
      read_probe_off: Cell::new(false),
      write_mode: Cell::new(WriteMode::Probe),
      driver,
    }
  }

  /// Records one `RWF_NOWAIT` probe result.
  ///
  /// A success clears the streak, so a page that was merely cold does not retire
  /// the probe. A streak long enough to prove that the file system keeps
  /// refusing non-blocking writes moves the handle straight to [`WriteMode::Ring`]
  /// without ever issuing a blocking `pwritev` on the event-loop thread.
  pub(crate) fn note_nowait(&self, done: bool) {
    if done {
      self.nowait_retry.set(0);
      return;
    }
    let streak = self.nowait_retry.get().saturating_add(1);
    self.nowait_retry.set(streak);
    if streak >= NOWAIT_RETRY_MAX && self.write_mode.get() == WriteMode::Probe {
      self.write_mode.set(WriteMode::Ring);
    }
  }

  /// Runs the non-blocking `RWF_NOWAIT` buffered-write probe shared by the
  /// single and vectored entries.
  ///
  /// Returns `Some(res)` only when the kernel completed a non-blocking write.
  /// Returning `None` hands the write directly to the ring without ever running
  /// a blocking `pwritev` on the event-loop thread.
  pub(crate) fn try_fast_write(
    &self,
    fd: RawFd,
    iov: &[IoSliceRaw],
    off: u64,
    inline_probe: bool,
  ) -> Option<IoResult<usize>> {
    if !inline_probe
      || self.direct
      || self.write_mode.get() != WriteMode::Probe
      || self.nowait_off.get()
    {
      return None;
    }
    match nowait_pwritev(fd, iov.as_ptr(), iov.len(), off) {
      Nowait::Done(n) => {
        self.note_nowait(true);
        Some(Ok(n))
      }
      Nowait::Unsupported | Nowait::NotSupported => {
        self.nowait_off.set(true);
        self.write_mode.set(WriteMode::Ring);
        None
      }
      Nowait::Retry => {
        self.note_nowait(false);
        None
      }
    }
  }

  /// Records one buffered read whose inline probe missed.
  ///
  /// A hit clears the streak. A long streak retires the probe for this handle,
  /// because a probe that never hits adds a system call to every read.
  pub(crate) fn note_read_miss(&self, missed: bool) {
    if !missed {
      self.read_miss.set(0);
      return;
    }
    let streak = self.read_miss.get().saturating_add(1);
    self.read_miss.set(streak);
    if streak >= READ_MISS_MAX {
      self.read_probe_off.set(true);
    }
  }

  /// Raw descriptor, or `-1` once an asynchronous close took ownership.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    self.fd.as_ref().map_or(-1, |fd| fd.as_raw_fd())
  }

  /// Index in the fixed-descriptor table, when the table has room.
  #[inline]
  pub fn fixed_idx(&self) -> Option<u32> {
    decode_fixed_idx(self.fixed_idx)
  }

  /// Whether the fixed slot of this handle is registered in the loop.
  #[inline]
  pub(crate) fn slot_ready(&self) -> bool {
    self.slot_ready.get()
  }

  /// Marks the fixed slot as registered in the loop.
  #[inline]
  pub(crate) fn mark_slot_ready(&self) {
    self.slot_ready.set(true);
  }

  /// Clears the fixed slot and returns its index to the table.
  pub(crate) fn release_fixed_slot(&mut self) {
    if self.fixed_idx == NO_FIXED_IDX {
      return;
    }
    self.slot_ready.set(false);
    let Some(rc) = self.driver.upgrade() else {
      // The loop is gone, so its ring dropped the whole table with it.
      self.fixed_idx = NO_FIXED_IDX;
      return;
    };
    let idx = replace(&mut self.fixed_idx, NO_FIXED_IDX);
    if let Ok(mut inner) = rc.try_borrow_mut() {
      inner.release_or_defer_fixed_slot(idx);
      return;
    }
    // A re-entrant release cannot take the cell; the index returns to the
    // table on the next drain outside that borrow instead of being lost.
    defer_fixed_release(rc, idx);
  }

  /// Whether this handle was adopted by `driver`.
  #[inline]
  pub(crate) fn belongs_to(&self, driver: &Rc<RefCell<DriverInner>>) -> bool {
    ptr::eq(self.driver.as_ptr(), Rc::as_ptr(driver))
  }

  /// Shared descriptor, or the closed error once a close detached it.
  ///
  /// The clone keeps the descriptor open while an operation is in flight, so a
  /// cancelled request never lets the kernel close or reuse it under a
  /// completion that has not been harvested yet.
  #[inline]
  pub(crate) fn cloned_fd(&self) -> IoResult<Rc<OwnedFd>> {
    self
      .fd
      .clone()
      .ok_or_else(|| IoError::invalid_input(TXT_FILE_CLOSED))
  }

  /// Detaches the shared descriptor, leaving this handle closed.
  ///
  /// The fixed slot is released first, so the index returns to the table while
  /// the caller still owns the descriptor. The kernel must never resolve a
  /// fixed index to a descriptor number that a close already released.
  pub(crate) fn detach_fd_rc(&mut self) -> Option<Rc<OwnedFd>> {
    self.release_fixed_slot();
    self.fd.take()
  }
}

impl AsRawFd for UringFile {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    self.raw_fd()
  }
}

impl Drop for UringFile {
  /// The owned descriptor closes with this value.
  ///
  /// An asynchronous close detaches the descriptor first, so the kernel
  /// finishes a release this value no longer owns. Any fixed slot still bound
  /// to this handle is cleared before the descriptor goes away.
  fn drop(&mut self) {
    self.release_fixed_slot();
    // `fd` releases the descriptor when present and is already `None` after a
    // detach, so no explicit close is needed here.
  }
}

/// Truncates `fd` synchronously, retrying an interrupted call.
///
/// Used on kernels without `IORING_OP_FTRUNCATE`. The call is non-blocking for
/// a regular file: it only moves the inode size and drops cached pages.
pub(super) fn ftruncate_blocking(fd: RawFd, len: u64) -> IoResult<()> {
  retry_eintr(|| {
    // SAFETY: `fd` is an open descriptor owned by the caller, and `ftruncate`
    // only adjusts the length of the file that descriptor names.
    unsafe { libc::ftruncate(fd, len as libc::off_t) }
  })
  .map(|_| ())
}

/// Converts a `StatxTimestamp` to signed nanoseconds since the Unix epoch.
#[inline]
pub(super) fn statx_ts_ns(ts: &StatxTimestamp) -> i64 {
  ts.tv_sec
    .saturating_mul(NS_PER_SEC as i64)
    .saturating_add(i64::from(ts.tv_nsec))
}

/// Converts the attributes the kernel filled into the portable metadata value.
pub(super) fn statx_to_file_stat(st: &Statx) -> FileStat {
  let ftype = u32::from(st.stx_mode) & libc::S_IFMT;
  let birthtime_ns = ((st.stx_mask & STATX_BTIME) != 0).then(|| statx_ts_ns(&st.stx_btime));
  FileStat {
    size: st.stx_size,
    is_file: ftype == libc::S_IFREG,
    is_dir: ftype == libc::S_IFDIR,
    mtime_ns: statx_ts_ns(&st.stx_mtime),
    birthtime_ns,
    atime_ns: statx_ts_ns(&st.stx_atime),
    ctime_ns: statx_ts_ns(&st.stx_ctime),
    ino: st.stx_ino,
    mode: u32::from(st.stx_mode),
    nlink: u64::from(st.stx_nlink),
  }
}

/// Encoded path of an open, staged either in the driver pool or on the heap.
pub(super) enum OpenPath {
  /// Owned allocation used for a path too long for the pool.
  CStr(CString),
  /// Buffer borrowed from the driver scratch pool.
  Pooled(PooledPath),
}

impl OpenPath {
  /// NUL-terminated address the open entry reads.
  #[inline]
  pub(super) fn as_ptr(&self) -> *const libc::c_char {
    match self {
      Self::CStr(path) => path.as_ptr(),
      Self::Pooled(path) => path.as_ptr().cast(),
    }
  }
}

/// Encodes `path` for an asynchronous open.
///
/// A short path is staged in the driver's scratch pool, so a repeated open
/// allocates nothing. A path too long for the pool keeps the owned encoding.
pub(super) fn encode_open_path(
  inner: &Rc<RefCell<DriverInner>>,
  path: &Path,
) -> IoResult<OpenPath> {
  let raw = path.as_os_str().as_bytes();
  if raw.len() < PATH_BUF_LEN {
    if raw.contains(&0) {
      return Err(invalid_input(TXT_PATH_NUL));
    }
    let pool = inner.borrow().scratch.clone();
    return Ok(OpenPath::Pooled(PooledPath::from_path(pool, raw)));
  }
  path_to_cstring(path).map(OpenPath::CStr)
}

/// Outcome of classifying one `RWF_NOWAIT` refusal, for white-box tests.
#[cfg(feature = "test-support")]
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum __Nowait {
  /// The kernel completed the transfer.
  Done,
  /// The file system refuses `RWF_NOWAIT` altogether.
  NotSupported,
  /// The probe hit a hard error.
  Unsupported,
  /// The page is not ready or the file system refused nowait transfers.
  Retry,
}

/// Classifies one `RWF_NOWAIT` refusal, for white-box tests.
#[cfg(feature = "test-support")]
#[doc(hidden)]
#[inline]
pub fn __nowait_refusal(err: Option<i32>) -> __Nowait {
  match nowait_refusal(err) {
    Nowait::Done(_) => __Nowait::Done,
    Nowait::NotSupported => __Nowait::NotSupported,
    Nowait::Unsupported => __Nowait::Unsupported,
    Nowait::Retry => __Nowait::Retry,
  }
}

/// Consecutive buffered-write refusals that retire the inline probe.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub const __NOWAIT_RETRY_MAX: u8 = NOWAIT_RETRY_MAX;

/// Truncates a descriptor through the blocking fallback, for white-box tests.
#[cfg(feature = "test-support")]
#[doc(hidden)]
#[inline]
pub fn __ftruncate_blocking(fd: RawFd, len: u64) -> IoResult<()> {
  ftruncate_blocking(fd, len)
}

#[cfg(feature = "test-support")]
impl UringFile {
  /// Feeds one buffered-write probe result into this handle.
  #[doc(hidden)]
  #[inline]
  pub fn __note_nowait(&self, done: bool) {
    self.note_nowait(done);
  }

  /// Whether this handle still probes buffered writes inline.
  #[doc(hidden)]
  #[inline]
  pub fn __write_probe_on(&self) -> bool {
    self.write_mode.get() == WriteMode::Probe && !self.nowait_off.get()
  }

  /// Whether a refused descriptor retired the probe for this handle.
  #[doc(hidden)]
  #[inline]
  pub fn __nowait_off(&self) -> bool {
    self.nowait_off.get()
  }

  /// Runs one inline buffered-write probe, for white-box tests.
  #[doc(hidden)]
  #[inline]
  pub fn __try_fast_write(
    &self,
    iov: &[IoSliceRaw],
    off: u64,
    inline_probe: bool,
  ) -> Option<IoResult<usize>> {
    self.try_fast_write(self.raw_fd(), iov, off, inline_probe)
  }
}
