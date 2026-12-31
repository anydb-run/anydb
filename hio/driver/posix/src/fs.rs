//! Shared POSIX file-system primitives.
//!
//! Every call that may park is handed to the blocking file engine of the
//! backend. What remains platform specific lives behind `cfg` here: Darwin
//! expresses durability and allocation with `fcntl`, while Linux uses
//! `fdatasync`, `fallocate` and `posix_fadvise`.

use std::{
  ffi::{CStr, CString},
  fs,
  future::Future,
  io,
  mem::{MaybeUninit, size_of_val},
  os::{
    fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    unix::ffi::OsStrExt,
  },
  path::Path,
};

use hio_trait::{
  Advise, DirEntry, FileStat, IoError, IoResult, OpenOpt, PathOwned, PathView, SyncMode,
};
#[cfg(target_os = "linux")]
use libc::F_OFD_SETLK;
#[cfg(not(target_os = "linux"))]
use libc::F_SETLK;
use libc::{
  AT_FDCWD, AT_SYMLINK_NOFOLLOW, EACCES, EAGAIN, F_GETFL, O_APPEND, O_CLOEXEC, O_CREAT,
  O_DIRECTORY, O_EXCL, O_RDONLY, O_RDWR, O_TRUNC, O_WRONLY, SEEK_SET, UTIME_OMIT, c_int, c_short,
  c_uint, fcntl, flock, link, mode_t, off_t, readlink, symlink, timespec, utimensat,
};
#[cfg(target_os = "macos")]
use libc::{EINVAL, ENOTSUP, ENOTTY, EOPNOTSUPP};

use crate::{
  err::{invalid_input, last_os_err, range_error, retry_eintr, retry_eintr_size},
  time::NS_PER_SEC,
};

/// Message returned for a path carrying an interior NUL byte.
pub const TXT_PATH_NUL: &str = "path contains an interior NUL byte";

/// Message returned when a symbolic-link target exceeds `READLINK_MAX_CAP`.
const TXT_LINK_TOO_LONG: &str = "symbolic link target exceeds the read buffer cap";

/// Initial capacity of the `readlink` target buffer.
const READLINK_INIT_CAP: usize = 256;

/// Largest `readlink` target buffer; `PATH_MAX` is 4096, so this leaves room.
const READLINK_MAX_CAP: usize = 64 * 1024;

/// Command that takes or releases one byte-range lock.
///
/// Linux binds the lock to the open file description, so a second handle of the
/// same process does not silently share it and a close of one handle never
/// releases a lock another handle owns. Every other POSIX target keeps the
/// process-wide `F_SETLK`, whose `l_pid` field is already zero for the request.
#[cfg(target_os = "linux")]
const LOCK_CMD: c_int = F_OFD_SETLK;
/// Command that takes or releases one byte-range lock on a non-Linux target.
#[cfg(not(target_os = "linux"))]
const LOCK_CMD: c_int = F_SETLK;

/// Largest offset the signed `off_t` of the kernel can represent.
pub const MAX_OFF: u64 = off_t::MAX as u64;

/// Message returned when a sendfile target is not a stream socket.
pub const TXT_STREAM_ONLY: &str = "sendfile requires a stream socket";

/// Clamps a sendfile range to what the kernel's signed offset can address.
#[inline]
pub fn clamp_send_range(off: u64, len: u64) -> IoResult<u64> {
  if off > MAX_OFF {
    return Err(range_error());
  }
  Ok(len.min(MAX_OFF - off))
}

/// Permission bits `OpenOpt::mode` may carry.
const MODE_MASK: u32 = 0o7777;

/// Permission bits of a directory created by `fs_mkdir`.
pub const MODE_DIR: mode_t = 0o777;

/// Encodes `path` for a call that reaches the filesystem by name.
///
/// The conversion runs before any future is built, so the path lifetime never
/// reaches the returned value and the encoded bytes own their own allocation.
pub fn path_to_cstring(path: &Path) -> IoResult<CString> {
  CString::new(path.as_os_str().as_bytes()).map_err(|_| invalid_input(TXT_PATH_NUL))
}

/// Runs one `stat`-family call and retries a signal interruption.
pub fn stat_retry(mut call: impl FnMut(*mut libc::stat) -> c_int) -> IoResult<libc::stat> {
  let mut slot = MaybeUninit::<libc::stat>::uninit();
  retry_eintr(|| call(slot.as_mut_ptr()))?;
  // SAFETY: the successful call initialized the whole structure in `slot`,
  // which is still owned by this function.
  Ok(unsafe { slot.assume_init() })
}

/// Converts one `(seconds, nanoseconds)` field pair to signed nanoseconds.
#[inline]
pub fn to_ns(sec: i64, nsec: i64) -> i64 {
  sec.saturating_mul(NS_PER_SEC as i64).saturating_add(nsec)
}

/// Widens one metadata integer whose width differs across targets.
///
/// `st_mode` is `u16` on Darwin and `u32` on Linux; `st_nlink` is `u32` on
/// aarch64 Linux and `u64` on x86_64. A generic conversion keeps every target
/// warning-free without per-architecture `cfg` blocks.
#[inline]
pub fn widen<T, U: From<T>>(value: T) -> U {
  U::from(value)
}

/// Converts the platform metadata into the portable value.
pub fn stat_to_file_stat(st: &libc::stat) -> FileStat {
  let mode = widen::<_, u32>(st.st_mode);
  let nlink = widen::<_, u64>(st.st_nlink);
  FileStat {
    size: st.st_size as u64,
    is_file: st.st_mode & libc::S_IFMT == libc::S_IFREG,
    is_dir: st.st_mode & libc::S_IFMT == libc::S_IFDIR,
    mtime_ns: to_ns(
      widen::<_, i64>(st.st_mtime),
      widen::<_, i64>(st.st_mtime_nsec),
    ),
    #[cfg(target_os = "macos")]
    birthtime_ns: (st.st_birthtime > 0 || st.st_birthtime_nsec > 0).then(|| {
      to_ns(
        widen::<_, i64>(st.st_birthtime),
        widen::<_, i64>(st.st_birthtime_nsec),
      )
    }),
    #[cfg(not(target_os = "macos"))]
    birthtime_ns: None,
    atime_ns: to_ns(
      widen::<_, i64>(st.st_atime),
      widen::<_, i64>(st.st_atime_nsec),
    ),
    ctime_ns: to_ns(
      widen::<_, i64>(st.st_ctime),
      widen::<_, i64>(st.st_ctime_nsec),
    ),
    ino: widen::<_, u64>(st.st_ino),
    mode,
    nlink,
  }
}

/// Darwin block-device geometry and hole-punch helpers live in this child
/// module so the shared POSIX layer keeps a bounded size.
#[cfg(target_os = "macos")]
mod mac;

/// Queries the byte capacity of a Darwin descriptor (`DKIOCGETBLOCKCOUNT` on a
/// block device, `st_size` on a regular file).
#[cfg(target_os = "macos")]
pub fn block_size_byte_fd(fd: RawFd) -> IoResult<u64> {
  mac::block_size_byte_fd(fd)
}

/// Queries the logical sector size of a Darwin descriptor
/// (`DKIOCGETBLOCKSIZE` on a block device, host page size on a regular file).
#[cfg(target_os = "macos")]
pub fn logical_sector_byte_fd(fd: RawFd) -> IoResult<u32> {
  mac::logical_sector_byte_fd(fd)
}

/// Discards or hole-punches `[offset, offset + len)` of a Darwin descriptor.
///
/// A regular file punches a hole while keeping its length; any other type has
/// no Darwin discard primitive and reports `ErrorKind::Unsupported`.
#[cfg(target_os = "macos")]
pub fn discard_range_fd(fd: RawFd, offset: u64, len: u64) -> IoResult<()> {
  mac::discard_range_fd(fd, offset, len)
}

/// The `O_*` flags and creation mode chosen by `opt`.
///
/// Darwin passes the mode through the varargs tail of `open`, which reads it as
/// one promoted `int`, so the value is narrowed to the bits a `mode_t` holds
/// before it leaves this function.
pub fn open_flag(opt: &OpenOpt) -> IoResult<(c_int, c_uint)> {
  // POSIX leaves `O_RDONLY|O_TRUNC` undefined, and an open without access would
  // silently degrade to a readable descriptor; the shared contract rule rejects
  // both before the flags reach the kernel.
  opt.validate()?;
  // No access was rejected above, so the two remaining reads are exhaustive.
  let mut flag = if opt.read {
    if opt.write || opt.append {
      O_RDWR
    } else {
      O_RDONLY
    }
  } else {
    O_WRONLY
  };
  if opt.create || opt.create_new {
    flag |= O_CREAT;
  }
  if opt.create_new {
    flag |= O_EXCL;
  }
  if opt.truncate {
    flag |= O_TRUNC;
  }
  if opt.append {
    flag |= O_APPEND;
  }
  // A descriptor created here must never survive an exec of this process.
  flag |= O_CLOEXEC;
  let mode = if opt.create || opt.create_new {
    opt.mode & MODE_MASK
  } else {
    0
  };
  Ok((flag, mode))
}

/// Opens one path and applies the cache hints of the caller.
///
/// The descriptor is wrapped in [`OwnedFd`] as soon as the call succeeds, so a
/// rejected hint closes it instead of leaking it.
pub fn open_file(
  path: &CStr,
  flag: c_int,
  mode: c_uint,
  direct: bool,
  no_cache: bool,
) -> IoResult<OwnedFd> {
  #[cfg(not(target_os = "macos"))]
  let flag = if direct { flag | libc::O_DIRECT } else { flag };
  let fd = retry_eintr(|| {
    // SAFETY: `path` owns a NUL-terminated buffer alive for the call, and the
    // mode is only consulted when a creation flag is set.
    unsafe { libc::open(path.as_ptr(), flag, mode) }
  })?;
  // SAFETY: the successful call returned a fresh descriptor that this value now
  // owns exclusively.
  let owned = unsafe { OwnedFd::from_raw_fd(fd) };
  #[cfg(target_os = "macos")]
  apply_mac_cache_hint(&owned, direct, no_cache)?;
  #[cfg(not(target_os = "macos"))]
  {
    // Linux applies `O_DIRECT` in the open flags above; the page-cache hint has
    // no per-descriptor switch, so the buffered path stays as the kernel built it.
    let _ = no_cache;
  }
  Ok(owned)
}

/// Applies Darwin's descriptor-level cache hints.
#[cfg(target_os = "macos")]
fn apply_mac_cache_hint(owned: &OwnedFd, direct: bool, no_cache: bool) -> IoResult<()> {
  if direct {
    // Darwin has no `O_DIRECT`: the hint is applied to the descriptor, and a
    // rejection fails the open, so a handle that reached the caller is really
    // unbuffered instead of silently falling back to the unified cache.
    retry_eintr(|| {
      // SAFETY: `owned` is a live descriptor for the whole call and `F_NOCACHE`
      // reads one integer argument.
      unsafe { fcntl(owned.as_raw_fd(), libc::F_NOCACHE, 1) }
    })?;
    // Best effort: the descriptor hint above is the one the caller asked for,
    // and the global hint only widens it to every descriptor of this file.
    // SAFETY: `owned` is still the live descriptor and the integer argument is
    // all `F_GLOBAL_NOCACHE` reads.
    let _ = unsafe { fcntl(owned.as_raw_fd(), libc::F_GLOBAL_NOCACHE, 1) };
  } else if no_cache {
    // The caller only asked to keep the page cache out of the buffered path, so
    // a kernel that refuses the hint still leaves the data correct.
    // SAFETY: `owned` is the live descriptor and the integer argument is all
    // `F_NOCACHE` reads.
    let _ = unsafe { fcntl(owned.as_raw_fd(), libc::F_NOCACHE, 1) };
  }
  Ok(())
}

/// Whether `err` reports a hint the file system does not implement.
#[cfg(target_os = "macos")]
#[inline]
fn hint_unsupported(err: &IoError) -> bool {
  matches!(
    err.raw_os_error(),
    Some(ENOTSUP | EOPNOTSUPP | ENOTTY | EINVAL)
  )
}

/// Whether a durability command was rejected as unsupported.
///
/// `allow_inval` widens the rejection set because `F_BARRIERFSYNC` reports an
/// unknown command as `EINVAL` on a volume without barrier support.
#[cfg(target_os = "macos")]
#[inline]
fn sync_unsupported(err: &IoError, allow_inval: bool) -> bool {
  matches!(err.raw_os_error(), Some(ENOTSUP | EOPNOTSUPP | ENOTTY))
    || (allow_inval && err.raw_os_error() == Some(EINVAL))
}

/// Runs one Darwin durability command and reports whether to fall back.
#[cfg(target_os = "macos")]
fn sync_cmd_fallback(fd: RawFd, cmd: c_int, allow_inval: bool) -> IoResult<bool> {
  match retry_eintr(|| {
    // SAFETY: `fd` is a live descriptor owned by the worker for the whole call
    // and both durability commands take no argument.
    unsafe { fcntl(fd, cmd) }
  }) {
    Ok(_) => Ok(false),
    Err(err) if sync_unsupported(&err, allow_inval) => Ok(true),
    Err(err) => Err(err),
  }
}

/// Flushes one descriptor at the requested durability level.
pub fn sync_fd(fd: RawFd, mode: SyncMode) -> IoResult<()> {
  #[cfg(target_os = "macos")]
  {
    let (cmd, allow_inval) = match mode {
      // A barrier flush is the strongest level that does not force the drive to
      // empty its own cache, which suits log content that must survive a crash.
      SyncMode::Data | SyncMode::Barrier => (libc::F_BARRIERFSYNC, true),
      // The strict level pushes the data through the drive cache, which is what
      // a committed transaction needs.
      SyncMode::Full => (libc::F_FULLFSYNC, false),
    };
    if !sync_cmd_fallback(fd, cmd, allow_inval)? {
      return Ok(());
    }
    // SAFETY: `fd` is a live descriptor owned by the worker for the whole call
    // and `fsync` takes no pointer argument.
    retry_eintr(|| unsafe { libc::fsync(fd) }).map(|_| ())
  }
  #[cfg(not(target_os = "macos"))]
  {
    match mode {
      // The content-only level skips the metadata flush `fsync` performs.
      SyncMode::Data => retry_eintr(|| {
        // SAFETY: `fd` is a live descriptor owned by the worker for the whole
        // call and `fdatasync` takes no pointer argument.
        unsafe { libc::fdatasync(fd) }
      })
      .map(|_| ()),
      // The barrier and strict levels flush metadata as well.
      SyncMode::Barrier | SyncMode::Full => retry_eintr(|| {
        // SAFETY: `fd` is a live descriptor owned by the worker for the whole
        // call and `fsync` takes no pointer argument.
        unsafe { libc::fsync(fd) }
      })
      .map(|_| ()),
    }
  }
}

/// Reserves storage for `len` bytes from `off` without changing the file length.
pub fn alloc_range(fd: RawFd, off: u64, len: u64) -> IoResult<()> {
  let end = off.checked_add(len).filter(|&end| end <= MAX_OFF);
  let Some(end) = end else {
    return Err(range_error());
  };
  if len == 0 {
    return Ok(());
  }
  #[cfg(not(target_os = "macos"))]
  let _ = end;
  #[cfg(target_os = "macos")]
  {
    let st = stat_retry(|slot| {
      // SAFETY: `slot` is the writable `stat` slot of `stat_retry` and `fd` is a
      // live descriptor owned by the worker.
      unsafe { libc::fstat(fd, slot) }
    })?;
    let need = end.saturating_sub(st.st_size as u64);
    if need == 0 {
      return Ok(());
    }
    // `need <= end <= i64::MAX`, so the signed field holds the count exactly.
    let mut store = libc::fstore_t {
      fst_flags: libc::F_ALLOCATECONTIG | libc::F_ALLOCATEALL,
      fst_posmode: libc::F_PEOFPOSMODE,
      fst_offset: 0,
      fst_length: need as off_t,
      fst_bytesalloc: 0,
    };
    let prealloc = |store: &mut libc::fstore_t| {
      retry_eintr(|| {
        // SAFETY: `fd` is a live descriptor opened for writing and `store` is
        // one initialized `fstore_t` the call only reads.
        unsafe { fcntl(fd, libc::F_PREALLOCATE, &raw mut *store) }
      })
    };
    if prealloc(&mut store).is_ok() {
      return Ok(());
    }
    // A fragmented volume rejects the contiguity requirement; the same range is
    // reserved once more without it, which still guarantees the space.
    store.fst_flags = libc::F_ALLOCATEALL;
    prealloc(&mut store).map(|_| ())
  }
  #[cfg(not(target_os = "macos"))]
  {
    retry_eintr(|| {
      // SAFETY: `fd` is a live descriptor owned by the worker, and the range was
      // narrowed to the signed offset type above.
      unsafe { libc::fallocate(fd, libc::FALLOC_FL_KEEP_SIZE, off as off_t, len as off_t) }
    })
    .map(|_| ())
  }
}

/// `F_RDAHEAD` argument that enables read-ahead on Darwin.
#[cfg(target_os = "macos")]
const F_RDAHEAD_ENABLE: c_int = 1;
/// `F_RDAHEAD` argument that disables read-ahead on Darwin.
#[cfg(target_os = "macos")]
const F_RDAHEAD_DISABLE: c_int = 0;

/// Applies one access-pattern hint to a descriptor range.
pub fn advise_fd(fd: RawFd, off: u64, len: u64, mode: Advise) -> IoResult<()> {
  if off > MAX_OFF {
    return Err(range_error());
  }
  #[cfg(target_os = "macos")]
  {
    let _ = (off, len);
    let enable = match mode {
      // Darwin has no call that drops a page range from the unified buffer
      // cache; the request is already satisfied by returning without touching
      // the file.
      Advise::DontNeed => return Ok(()),
      Advise::Sequential => F_RDAHEAD_ENABLE,
      Advise::Random => F_RDAHEAD_DISABLE,
    };
    match retry_eintr(|| {
      // SAFETY: `fd` is a live descriptor owned by the worker and `F_RDAHEAD`
      // reads one integer argument.
      unsafe { fcntl(fd, libc::F_RDAHEAD, enable) }
    }) {
      Ok(_) => Ok(()),
      // Read-ahead is advisory, so a file system without the hint keeps the data
      // correct and the hint is dropped instead of failing the call.
      Err(err) if hint_unsupported(&err) => Ok(()),
      Err(err) => Err(err),
    }
  }
  #[cfg(not(target_os = "macos"))]
  {
    let advice = match mode {
      Advise::DontNeed => libc::POSIX_FADV_DONTNEED,
      Advise::Sequential => libc::POSIX_FADV_SEQUENTIAL,
      Advise::Random => libc::POSIX_FADV_RANDOM,
    };
    // A zero length asks the kernel to advise `[off, EOF)`, which is exactly the
    // open-ended range named when the end escapes the signed offset field.
    let len = if len == 0 || off.checked_add(len).is_none_or(|end| end > MAX_OFF) {
      0
    } else {
      len
    };
    // SAFETY: `fd` is a live descriptor owned by the worker, and the range was
    // narrowed to the signed offset type above.
    let rc = unsafe { libc::posix_fadvise(fd, off as off_t, len as off_t, advice) };
    // `posix_fadvise` reports its error as the return value instead of errno.
    if rc == 0 {
      Ok(())
    } else {
      Err(IoError::from(io::Error::from_raw_os_error(rc)))
    }
  }
}

/// Opens a directory and flushes its entry table.
pub fn sync_dir(path: &CStr) -> IoResult<()> {
  let fd = retry_eintr(|| {
    // SAFETY: `path` owns a NUL-terminated buffer alive for the call, and no
    // creation flag asks the kernel to read a mode argument.
    unsafe { libc::open(path.as_ptr(), O_RDONLY | O_DIRECTORY | O_CLOEXEC) }
  })?;
  // SAFETY: the successful call returned a fresh descriptor that this value now
  // owns exclusively.
  let owned = unsafe { OwnedFd::from_raw_fd(fd) };
  let res = sync_fd(owned.as_raw_fd(), SyncMode::Full);
  // The descriptor closes before the result is handed back, so a failed flush
  // still releases it.
  drop(owned);
  res
}

/// Typical entry count of one directory; only a `Vec` growth heuristic.
const DIR_ENTRY_HINT: usize = 64;

/// Lists one directory into portable entries.
pub fn read_dir_entry_li(path: &Path) -> IoResult<Vec<DirEntry>> {
  let mut entry_li = Vec::with_capacity(DIR_ENTRY_HINT);
  for entry in fs::read_dir(path)? {
    let entry = entry?;
    let ftype = entry.file_type()?;
    entry_li.push(DirEntry {
      name: PathOwned::from(entry.file_name().as_os_str()),
      is_file: ftype.is_file(),
      is_dir: ftype.is_dir(),
    });
  }
  Ok(entry_li)
}

/// Builds one advisory byte-range lock request.
pub fn build_flock(off: u64, len: u64, l_type: c_short) -> IoResult<flock> {
  if off > MAX_OFF || len > MAX_OFF {
    return Err(range_error());
  }
  Ok(flock {
    l_start: off as off_t,
    l_len: len as off_t,
    l_pid: 0,
    l_type,
    l_whence: SEEK_SET as c_short,
  })
}

/// Attempts one non-blocking byte-range lock; reports whether it was taken.
pub fn try_lock_fd(fd: RawFd, fl: &flock) -> IoResult<bool> {
  // SAFETY: `fd` is pinned by the caller and `fl` is a valid initialized
  // `flock`; a signal interruption is retried in place.
  match retry_eintr(|| unsafe { fcntl(fd, LOCK_CMD, &raw const *fl) }) {
    Ok(_) => Ok(true),
    Err(err) => match err.raw_os_error() {
      Some(EACCES | EAGAIN) => Ok(false),
      _ => Err(err),
    },
  }
}

/// Releases one byte-range lock.
pub fn unlock_fd(fd: RawFd, fl: &flock) -> IoResult<()> {
  // SAFETY: `fd` is pinned by the caller and `fl` is a valid initialized
  // `flock`.
  retry_eintr(|| unsafe { fcntl(fd, LOCK_CMD, &raw const *fl) }).map(|_| ())
}

/// Converts one optional nanosecond timestamp to the kernel structure.
fn ns_to_timespec(val: Option<i64>) -> timespec {
  match val {
    Some(ns) => {
      // A 32-bit seconds field cannot represent a far-future timestamp;
      // saturating keeps the request representable instead of wrapping into
      // the past. `libc::time_t` is deprecated on musl (libc #1848), so the
      // bound is derived from the field's own width rather than the alias.
      let mut ts = timespec {
        tv_sec: 0,
        tv_nsec: ns.rem_euclid(NS_PER_SEC as i64) as libc::c_long,
      };
      let bit = size_of_val(&ts.tv_sec) * 8;
      let max = (1_i128 << (bit - 1)) - 1;
      ts.tv_sec = (ns.div_euclid(NS_PER_SEC as i64) as i128).clamp(-max - 1, max) as _;
      ts
    }
    None => timespec {
      tv_sec: 0,
      tv_nsec: UTIME_OMIT,
    },
  }
}

/// Sets both timestamps of `path` without following a trailing symlink.
pub fn set_time(path: &CStr, atime_ns: Option<i64>, mtime_ns: Option<i64>) -> IoResult<()> {
  let time_pair = [ns_to_timespec(atime_ns), ns_to_timespec(mtime_ns)];
  // SAFETY: `path` is NUL-terminated and `time_pair` contains two initialized
  // `timespec` entries; a signal interruption is retried in place.
  retry_eintr(|| unsafe {
    utimensat(
      AT_FDCWD,
      path.as_ptr(),
      time_pair.as_ptr(),
      AT_SYMLINK_NOFOLLOW,
    )
  })
  .map(|_| ())
}

/// Reads the target of one symbolic link.
pub fn read_link(path: &CStr) -> IoResult<PathOwned> {
  let mut buf = vec![0u8; READLINK_INIT_CAP];
  loop {
    let cap = buf.len();
    // SAFETY: `path` is NUL-terminated and `buf` provides `cap` writable bytes;
    // a signal interruption is retried in place.
    let got =
      retry_eintr_size(|| unsafe { readlink(path.as_ptr(), buf.as_mut_ptr().cast(), cap) })?;
    if got < cap {
      buf.truncate(got);
      return Ok(PathOwned::from(buf));
    }
    if cap >= READLINK_MAX_CAP {
      return Err(invalid_input(TXT_LINK_TOO_LONG));
    }
    buf.resize((cap * 2).min(READLINK_MAX_CAP), 0);
  }
}

/// Creates a symbolic link at `dst` pointing to `src`.
pub fn symlink_path(src: &CStr, dst: &CStr) -> IoResult<()> {
  // SAFETY: both paths are NUL-terminated and stay alive for the call; a
  // signal interruption is retried in place.
  retry_eintr(|| unsafe { symlink(src.as_ptr(), dst.as_ptr()) }).map(|_| ())
}

/// Creates a hard link at `dst` referring to the existing `src`.
pub fn hard_link_path(src: &CStr, dst: &CStr) -> IoResult<()> {
  // SAFETY: both paths are NUL-terminated and stay alive for the call; a
  // signal interruption is retried in place.
  retry_eintr(|| unsafe { link(src.as_ptr(), dst.as_ptr()) }).map(|_| ())
}

/// Whether the descriptor was opened with `O_APPEND`.
pub fn fd_is_append(raw: RawFd) -> IoResult<bool> {
  // SAFETY: `raw` was validated open above and `F_GETFL` only reads its status
  // flag word.
  let fl = unsafe { fcntl(raw, F_GETFL) };
  if fl < 0 {
    return Err(last_os_err());
  }
  Ok(fl & O_APPEND != 0)
}

/// Asynchronous directory create and metadata hooks for [`mkdir_all_with`].
pub trait MkdirHost {
  /// Creates one directory at `path`.
  fn dir_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, Self>;

  /// Reads metadata of `path`.
  fn dir_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b, Self>;
}

/// Creates a directory together with any missing parent.
pub async fn mkdir_all_with<O: MkdirHost + ?Sized>(host: &O, path: PathView<'_>) -> IoResult<()> {
  if path.is_empty() {
    return Ok(());
  }
  match host.dir_mkdir(path).await {
    Ok(()) => Ok(()),
    // An existing entry is fine only when it is the directory the caller asked
    // for; a file in its place is the original error.
    Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
      if host.dir_stat(path).await?.is_dir {
        Ok(())
      } else {
        Err(err)
      }
    }
    // A missing parent is the only other recoverable outcome. Walking upwards
    // collects the missing entries until an existing ancestor is reached, and
    // only the collected entries are created, so nothing above the requested
    // tree, such as `/` or a read-only mount, is touched.
    Err(err) if err.kind() == io::ErrorKind::NotFound => {
      let mut missing_li = vec![path.to_owned_path()];
      let mut cur = path.to_owned_path();
      loop {
        let Some(parent) = cur.parent().map(PathOwned::from) else {
          return Err(err);
        };
        // An empty parent means a lone relative component with nothing above
        // it, so the original miss stands.
        if parent.is_empty() {
          return Err(err);
        }
        cur = parent;
        match host.dir_mkdir(cur.as_view()).await {
          Ok(()) => break,
          Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            if host.dir_stat(cur.as_view()).await?.is_dir {
              break;
            }
            return Err(e);
          }
          Err(e) if e.kind() == io::ErrorKind::NotFound => missing_li.push(cur.clone()),
          Err(e) => return Err(e),
        }
      }
      // The probe collected the missing entries deepest first; creating them in
      // reverse order restores the parent-before-child sequence.
      for dir in missing_li.into_iter().rev() {
        match host.dir_mkdir(dir.as_view()).await {
          Ok(()) => {}
          Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            if !host.dir_stat(dir.as_view()).await?.is_dir {
              return Err(e);
            }
          }
          Err(e) => return Err(e),
        }
      }
      Ok(())
    }
    Err(err) => Err(err),
  }
}
