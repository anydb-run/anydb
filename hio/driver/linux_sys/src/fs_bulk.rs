#![cfg(all(target_os = "linux", feature = "fs"))]

//! Linux single-pass bulk directory scan and volume probing.
//!
//! One directory descriptor collects entries through a 32 KiB `getdents64`
//! buffer, and every entry is then described by its own `statx` call on the
//! same descriptor. A scan of `n` entries therefore costs one `open`, about
//! `n` metadata calls and one `getdents64` batch per 32 KiB — still cheaper
//! than the classic `readdir` walk, which re-resolves every name through the
//! VFS from a second path. `AT_SYMLINK_NOFOLLOW` keeps a symbolic link
//! described by its own inode rather than its target.
//!
//! A kernel older than 4.11 rejects `statx` with `ENOSYS`; that entry is then
//! described by `fstatat`, which simply reports no birth time. `statfs`
//! supplies the block geometry, and `FS_IOC_GETFLAGS` plus the mount magic
//! decide whether lookups on the volume fold case.

use std::{
  cell::RefCell,
  ffi::{CStr, OsStr},
  mem::MaybeUninit,
  os::{
    fd::{AsRawFd, FromRawFd, OwnedFd},
    unix::ffi::OsStrExt,
  },
  path::Path,
};

use hio_posix::{
  err::{retry_eintr, retry_eintr_size},
  fs::{path_to_cstring, to_ns, widen},
};
use hio_trait::{BulkDirEntry, ErrorKind, IoError, IoResult, PathOwned, VolumeInfo};
use libc::{
  AT_SYMLINK_NOFOLLOW, DT_DIR, DT_LNK, DT_REG, ENOENT, ENOSYS, O_CLOEXEC, O_DIRECTORY, O_RDONLY,
  S_IFDIR, S_IFLNK, S_IFMT, S_IFREG, STATX_BASIC_STATS, STATX_BTIME, SYS_getdents64, fstatat, open,
  stat, statx, syscall,
};

use crate::{dirent, volume::volume_info_of};

/// Byte length of one `getdents64` batch.
const BULK_BUF_BYTE: usize = 32 * 1024;

thread_local! {
  /// Scratch buffer reused by every thread that scans; the disk worker is the
  /// steady-state user.
  ///
  /// Sized once on first use and never zeroed again: `getdents64` overwrites
  /// the prefix it reports, and only that prefix is parsed.
  static BULK_BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Builds the error for a corrupted directory record or entry name.
#[inline]
fn dirent_err() -> IoError {
  IoError::new(ErrorKind::InvalidData)
}

/// Runs one `getdents64` batch and retries a signal interruption.
fn getdents64(fd: i32, buf: &mut [u8]) -> IoResult<usize> {
  retry_eintr_size(|| {
    // SAFETY: `fd` is an open directory descriptor owned by the caller and
    // `buf` offers its whole length as writable memory for the kernel.
    unsafe { syscall(SYS_getdents64, fd, buf.as_mut_ptr(), buf.len()) as isize }
  })
}

/// Resolves the entry kind from `d_type` when the mode reports no type.
#[inline]
fn dirent_kind(d_type: u8) -> (bool, bool, bool) {
  (d_type == DT_REG, d_type == DT_DIR, d_type == DT_LNK)
}

/// Builds one entry name while preserving every raw non-UTF-8 byte.
///
/// `PathOwned` copies the bytes once, so this avoids the intermediate
/// `OsString` allocation a `to_vec` hop would add per entry.
#[inline]
fn entry_name(name: &[u8]) -> PathOwned {
  PathOwned::from(OsStr::from_bytes(name))
}

/// Describes one entry of `dir_fd` by its NUL-terminated name.
///
/// `ino_hint` is the `d_ino` the directory record already carried; it only
/// answers when the metadata call reports no inode of its own.
///
/// `use_statx` caches the kernel's `statx` support for the rest of the scan:
/// once an `ENOSYS` proves the call is unavailable, every later entry goes
/// straight to `fstatat` instead of repeating a syscall that must fail.
fn describe(
  dir_fd: i32,
  cname: &CStr,
  d_type: u8,
  ino_hint: u64,
  use_statx: &mut bool,
) -> IoResult<BulkDirEntry> {
  let name = cname.to_bytes();
  if *use_statx {
    match describe_statx(dir_fd, cname, name, d_type, ino_hint) {
      Ok(entry) => return Ok(entry),
      Err(err) if err.raw_os_error() == Some(ENOSYS) => *use_statx = false,
      Err(err) => return Err(err),
    }
  }
  describe_fstatat(dir_fd, cname, name, d_type, ino_hint)
}

/// Describes one entry through `statx`, which also carries the birth time.
fn describe_statx(
  dir_fd: i32,
  cname: &CStr,
  name: &[u8],
  d_type: u8,
  ino_hint: u64,
) -> IoResult<BulkDirEntry> {
  let mut stx = MaybeUninit::<statx>::uninit();
  retry_eintr(|| {
    // SAFETY: `dir_fd` is an open directory descriptor, `cname` owns a
    // NUL-terminated buffer alive for the call, and `stx` is writable storage
    // for exactly one `statx`.
    unsafe {
      statx(
        dir_fd,
        cname.as_ptr(),
        AT_SYMLINK_NOFOLLOW,
        STATX_BASIC_STATS | STATX_BTIME,
        stx.as_mut_ptr(),
      )
    }
  })?;
  // SAFETY: the successful call initialized `stx`.
  let stx = unsafe { stx.assume_init() };
  let mode = u32::from(stx.stx_mode);
  let (is_file, is_dir, is_symlink) = entry_kind(mode, d_type);
  Ok(BulkDirEntry {
    name: entry_name(name),
    size: stx.stx_size,
    mtime_ns: to_ns(stx.stx_mtime.tv_sec, i64::from(stx.stx_mtime.tv_nsec)),
    birthtime_ns: (stx.stx_mask & STATX_BTIME != 0)
      .then(|| to_ns(stx.stx_btime.tv_sec, i64::from(stx.stx_btime.tv_nsec))),
    ino: if stx.stx_ino == 0 {
      ino_hint
    } else {
      stx.stx_ino
    },
    mode,
    is_file,
    is_dir,
    is_symlink,
  })
}

/// Describes one entry through `fstatat`, the pre-4.11 `statx` fallback.
///
/// Only the birth time is lost, which the portable metadata already models as
/// `None`.
fn describe_fstatat(
  dir_fd: i32,
  cname: &CStr,
  name: &[u8],
  d_type: u8,
  ino_hint: u64,
) -> IoResult<BulkDirEntry> {
  let mut st = MaybeUninit::<stat>::uninit();
  retry_eintr(|| {
    // SAFETY: `dir_fd` is open, `cname` is NUL-terminated for the call, and
    // `st` is writable storage for exactly one `stat`.
    unsafe { fstatat(dir_fd, cname.as_ptr(), st.as_mut_ptr(), AT_SYMLINK_NOFOLLOW) }
  })?;
  // SAFETY: the successful call initialized `st`.
  let st = unsafe { st.assume_init() };
  let mode = st.st_mode;
  let (is_file, is_dir, is_symlink) = entry_kind(mode, d_type);
  Ok(BulkDirEntry {
    name: entry_name(name),
    size: st.st_size as u64,
    mtime_ns: to_ns(
      widen::<_, i64>(st.st_mtime),
      widen::<_, i64>(st.st_mtime_nsec),
    ),
    birthtime_ns: None,
    ino: if st.st_ino == 0 {
      ino_hint
    } else {
      widen::<_, u64>(st.st_ino)
    },
    mode,
    is_file,
    is_dir,
    is_symlink,
  })
}

/// Resolves the three type flags from the mode, falling back to `d_type`.
#[inline]
fn entry_kind(mode: u32, d_type: u8) -> (bool, bool, bool) {
  let ftype = mode & S_IFMT;
  if ftype == 0 {
    return dirent_kind(d_type);
  }
  (ftype == S_IFREG, ftype == S_IFDIR, ftype == S_IFLNK)
}

/// Parses one `getdents64` batch into `out_li`.
///
/// An entry that disappeared between the directory read and its metadata call
/// is skipped: a concurrent deletion must not abort the rest of the scan.
fn parse_batch(
  dir_fd: i32,
  buf: &[u8],
  out_li: &mut Vec<BulkDirEntry>,
  use_statx: &mut bool,
) -> IoResult<()> {
  let mut off = 0usize;
  while off < buf.len() {
    // The shared decoder keeps the name copy-free: `cname` borrows the batch
    // bytes, so an entry costs one allocation only at the final `PathOwned`.
    let (ent, next) = dirent::decode(buf, off).ok_or_else(dirent_err)?;
    off = next;
    if ent.name.is_empty() || ent.name == b"." || ent.name == b".." {
      continue;
    }
    match describe(dir_fd, ent.cname, ent.d_type, ent.ino, use_statx) {
      Ok(entry) => out_li.push(entry),
      Err(err) if err.raw_os_error() == Some(ENOENT) => continue,
      Err(err) => return Err(err),
    }
  }
  Ok(())
}

/// Paged single-pass directory scanner.
///
/// Each [`Self::next_page`] call consumes one `getdents64` batch, so a caller
/// can stream a large directory without materializing every entry at once.
pub struct BulkDirReader {
  /// Open directory descriptor the scan reads and describes through.
  fd: OwnedFd,
  /// Whether `statx` is still assumed available for this scan.
  use_statx: bool,
  /// Whether the directory reached its end.
  done: bool,
}

impl BulkDirReader {
  /// Opens `path` as a directory scan cursor.
  pub fn open(path: &Path) -> IoResult<Self> {
    let cpath = path_to_cstring(path)?;
    let fd = retry_eintr(|| {
      // SAFETY: `cpath` owns a NUL-terminated buffer alive for the call.
      unsafe { open(cpath.as_ptr(), O_RDONLY | O_DIRECTORY | O_CLOEXEC) }
    })?;
    // SAFETY: the successful call returned a fresh descriptor owned here.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    Ok(Self {
      fd,
      use_statx: true,
      done: false,
    })
  }

  /// Appends the entries of one kernel batch to `out_li`.
  ///
  /// Returns `Ok(true)` while the directory may hold more entries and
  /// `Ok(false)` once the scan reached EOF.
  pub fn next_page(&mut self, out_li: &mut Vec<BulkDirEntry>) -> IoResult<bool> {
    if self.done {
      return Ok(false);
    }
    let dir_fd = self.fd.as_raw_fd();
    BULK_BUF.with(|cell| {
      let mut buf = cell.borrow_mut();
      if buf.is_empty() {
        buf.resize(BULK_BUF_BYTE, 0);
      }
      let n = getdents64(dir_fd, &mut buf)?;
      if n == 0 {
        self.done = true;
        return Ok(false);
      }
      // Only the prefix the kernel reported is parsed.
      parse_batch(dir_fd, &buf[..n], out_li, &mut self.use_statx)?;
      Ok(true)
    })
  }

  /// Whether the scan already consumed the final batch.
  #[inline]
  pub fn is_done(&self) -> bool {
    self.done
  }
}

/// Enumerates every entry of `path` with its metadata in one pass.
pub fn read_dir_bulk(path: &Path) -> IoResult<Vec<BulkDirEntry>> {
  let mut reader = BulkDirReader::open(path)?;
  let mut entry_li = Vec::new();
  while reader.next_page(&mut entry_li)? {}
  Ok(entry_li)
}

/// Queries the space geometry and case sensitivity of the volume at `path`.
pub fn volume_info(path: &Path) -> IoResult<VolumeInfo> {
  let cpath = path_to_cstring(path)?;
  volume_info_of(&cpath)
}

/// Implements [`hio_trait::FsBulkDirDriver`] for one Linux backend driver.
///
/// Both Linux loops hand the same scan and volume probe to their disk worker,
/// so one declarative expansion keeps the forwarding calls identical.
#[macro_export]
macro_rules! fs_bulk_driver_impl {
  ($driver:ty) => {
    impl ::hio_trait::FsBulkDirDriver for $driver {
      fn fs_read_dir_bulk<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<
        Output = ::hio_trait::IoResult<::std::vec::Vec<::hio_trait::BulkDirEntry>>,
      > + use<'a, 'b> {
        let path = path.to_path_buf();
        async move {
          let pool = self.fs_pool()?;
          pool
            .run_blocking(move || $crate::fs_bulk::read_dir_bulk(&path))
            .await
        }
      }

      fn fs_volume_info<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<::hio_trait::VolumeInfo>>
      + use<'a, 'b> {
        let path = path.to_path_buf();
        async move {
          let pool = self.fs_pool()?;
          pool
            .run_blocking(move || $crate::fs_bulk::volume_info(&path))
            .await
        }
      }
    }
  };
}
