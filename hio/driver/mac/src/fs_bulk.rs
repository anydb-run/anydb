#![cfg(all(target_os = "macos", feature = "fs"))]

//! Single-pass macOS bulk directory scan and mount properties ([`FsBulkDirDriver`]).
//!
//! Uses XNU's `getattrlistbulk` with `ATTR_CMN_RETURNED_ATTRS` on one directory
//! descriptor to collect name, file type, birthtime, mtime, POSIX mode, inode
//! and logical size across hundreds of entries per syscall, completely avoiding
//! N separate `stat` roundtrips. Parsed strictly on 4-byte Darwin boundaries via
//! unaligned byte-slice decoding (zero aligned pointer casts).

use std::{
  cell::RefCell,
  future::Future,
  io,
  mem::{MaybeUninit, size_of},
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
};

use hio_buf::page_round_up;
use hio_posix::{
  err::retry_eintr,
  fs::{path_to_cstring, to_ns},
};
use hio_trait::{
  BulkDirEntry, FsBulkDirDriver, IoError, IoResult, PathOwned, PathView, VolumeInfo, assert_size,
};
use libc::{
  ATTR_BIT_MAP_COUNT, ATTR_CMN_ACCESSMASK, ATTR_CMN_CRTIME, ATTR_CMN_FILEID, ATTR_CMN_MODTIME,
  ATTR_CMN_NAME, ATTR_CMN_OBJTYPE, ATTR_CMN_RETURNED_ATTRS, ATTR_FILE_DATALENGTH, O_CLOEXEC,
  O_DIRECTORY, O_RDONLY, S_IFDIR, S_IFLNK, S_IFMT, S_IFREG, attrlist, getattrlistbulk, open,
  statfs, timespec,
};

use crate::kqueue::MacDriver;

assert_size!(timespec, 16);
assert_size!(attrlist, 24);

/// Mirror of XNU `attribute_set_t` (`<sys/attr.h>`): one `attrgroup_t` word per
/// group, in the fixed order the kernel writes them.
///
/// Index 0 is `commonattr`, 1 `volattr`, 2 `dirattr`, 3 `fileattr` and 4
/// `forkattr`. The tuple form keeps the layout assert free of dead fields.
#[repr(C)]
struct AttributeSet([u32; 5]);

assert_size!(AttributeSet, 20);

/// Byte count of one `getattrlistbulk` entry header: the 4-byte entry length
/// followed by the attribute set the kernel reported.
const BULK_ENTRY_HEAD_BYTE: usize = size_of::<u32>() + size_of::<AttributeSet>();

/// Base scratch size for one `getattrlistbulk` batch read (64 KiB).
///
/// The vector handed to the kernel is rounded up to `hio_buf::page_byte()`, so a host
/// with a larger base page never passes a partially mapped tail.
const BULK_BUF_BYTE: usize = 64 * 1024;

thread_local! {
  /// Scratch buffer reused by the loop's single disk worker.
  ///
  /// Sized once on first use and never zeroed again: `getattrlistbulk` overwrites
  /// the prefix it reports, and only that prefix is parsed.
  static BULK_BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Enum vtype `VREG` from `<sys/vnode.h>`.
const VTYPE_REG: u32 = 1;
/// Enum vtype `VDIR` from `<sys/vnode.h>`.
const VTYPE_DIR: u32 = 2;
/// Enum vtype `VLNK` from `<sys/vnode.h>`.
const VTYPE_LNK: u32 = 5;

#[inline]
fn read_u32_ne(buf: &[u8], off: usize) -> Option<u32> {
  Some(u32::from_ne_bytes(buf.get(off..off + 4)?.try_into().ok()?))
}

#[inline]
fn read_i32_ne(buf: &[u8], off: usize) -> Option<i32> {
  Some(i32::from_ne_bytes(buf.get(off..off + 4)?.try_into().ok()?))
}

#[inline]
fn read_u64_ne(buf: &[u8], off: usize) -> Option<u64> {
  Some(u64::from_ne_bytes(buf.get(off..off + 8)?.try_into().ok()?))
}

#[inline]
fn read_i64_ne(buf: &[u8], off: usize) -> Option<i64> {
  Some(i64::from_ne_bytes(buf.get(off..off + 8)?.try_into().ok()?))
}

#[inline]
fn read_timespec_ns(buf: &[u8], off: usize) -> Option<i64> {
  // Darwin 64-bit `timespec` is 16 bytes (`tv_sec: i64`, `tv_nsec: i64`) aligned to 4 bytes inside attrBuf.
  let sec = read_i64_ne(buf, off)?;
  let nsec = read_i64_ne(buf, off + 8)?;
  Some(to_ns(sec, nsec))
}

fn parse_bulk_batch(buf: &[u8], count: usize, out_li: &mut Vec<BulkDirEntry>) -> IoResult<()> {
  let mut entry_off = 0usize;
  for _ in 0..count {
    let Some(entry_len_u32) = read_u32_ne(buf, entry_off) else {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::InvalidData,
        "truncated getattrlistbulk entry length",
      )));
    };
    let entry_len = entry_len_u32 as usize;
    if entry_len < BULK_ENTRY_HEAD_BYTE || entry_off.saturating_add(entry_len) > buf.len() {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid getattrlistbulk entry bounds",
      )));
    }
    let entry = &buf[entry_off..entry_off + entry_len];
    let (Some(ret_common), Some(ret_file)) = (read_u32_ne(entry, 4), read_u32_ne(entry, 16)) else {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::InvalidData,
        "truncated getattrlistbulk entry head",
      )));
    };
    let mut cur = BULK_ENTRY_HEAD_BYTE;

    // The name bytes land in their one heap allocation directly, so no
    // intermediate string owns them on the way to the entry.
    let mut name = PathOwned::default();
    let mut is_file = false;
    let mut is_dir = false;
    let mut is_symlink = false;
    let mut birthtime_ns = None;
    let mut mtime_ns = 0i64;
    let mut mode = 0u32;
    let mut ino = 0u64;
    let mut size = 0u64;

    if (ret_common & ATTR_CMN_NAME) != 0 {
      if let (Some(rel_off), Some(attr_len)) =
        (read_i32_ne(entry, cur), read_u32_ne(entry, cur + 4))
      {
        let str_start = (cur as isize).saturating_add(rel_off as isize);
        if str_start >= 0 {
          let s_off = str_start as usize;
          let s_len = attr_len as usize;
          if let Some(raw_bytes) = entry.get(s_off..s_off.saturating_add(s_len)) {
            let trimmed = match raw_bytes.iter().position(|&b| b == 0) {
              Some(nul) => &raw_bytes[..nul],
              None => raw_bytes,
            };
            name = PathOwned::from(trimmed.to_vec());
          }
        }
      }
      cur += 8;
    }

    if (ret_common & ATTR_CMN_OBJTYPE) != 0 {
      if let Some(vtype) = read_u32_ne(entry, cur) {
        is_file = vtype == VTYPE_REG;
        is_dir = vtype == VTYPE_DIR;
        is_symlink = vtype == VTYPE_LNK;
      }
      cur += 4;
    }

    if (ret_common & ATTR_CMN_CRTIME) != 0 {
      if let Some(ns) = read_timespec_ns(entry, cur)
        && ns > 0
      {
        birthtime_ns = Some(ns);
      }
      cur += 16;
    }

    if (ret_common & ATTR_CMN_MODTIME) != 0 {
      if let Some(ns) = read_timespec_ns(entry, cur) {
        mtime_ns = ns;
      }
      cur += 16;
    }

    if (ret_common & ATTR_CMN_ACCESSMASK) != 0 {
      if let Some(perm) = read_u32_ne(entry, cur) {
        mode = perm;
      }
      cur += 4;
    }

    if (ret_common & ATTR_CMN_FILEID) != 0 {
      if let Some(fid) = read_u64_ne(entry, cur) {
        ino = fid;
      }
      cur += 8;
    }

    if (ret_file & ATTR_FILE_DATALENGTH) != 0
      && let Some(len_i64) = read_i64_ne(entry, cur)
    {
      size = len_i64.max(0) as u64;
    }

    if (mode & (S_IFMT as u32)) == 0 {
      if is_dir {
        mode |= S_IFDIR as u32;
      } else if is_symlink {
        mode |= S_IFLNK as u32;
      } else if is_file {
        mode |= S_IFREG as u32;
      }
    }

    out_li.push(BulkDirEntry {
      name,
      size,
      mtime_ns,
      birthtime_ns,
      ino,
      mode,
      is_file,
      is_dir,
      is_symlink,
    });
    entry_off += entry_len;
  }
  Ok(())
}

impl FsBulkDirDriver for MacDriver {
  fn fs_read_dir_bulk<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<BulkDirEntry>>> + use<'a, 'b> {
    let cpath = path_to_cstring(path.as_path());
    async move {
      let cpath = cpath?;
      let pool = self.fs_pool()?;
      pool
        .run_blocking(move || {
          let fd = retry_eintr(|| {
            // SAFETY: `cpath` owns a NUL-terminated buffer valid for `open`.
            unsafe { open(cpath.as_ptr(), O_RDONLY | O_DIRECTORY | O_CLOEXEC) }
          })?;
          // SAFETY: `fd` is a newly opened directory descriptor owned here.
          let owned = unsafe { OwnedFd::from_raw_fd(fd) };
          let mut attr_list = attrlist {
            bitmapcount: ATTR_BIT_MAP_COUNT,
            reserved: 0,
            commonattr: ATTR_CMN_RETURNED_ATTRS
              | ATTR_CMN_NAME
              | ATTR_CMN_OBJTYPE
              | ATTR_CMN_CRTIME
              | ATTR_CMN_MODTIME
              | ATTR_CMN_ACCESSMASK
              | ATTR_CMN_FILEID,
            volattr: 0,
            dirattr: 0,
            fileattr: ATTR_FILE_DATALENGTH,
            forkattr: 0,
          };
          BULK_BUF.with(|cell| {
            let mut buf = cell.borrow_mut();
            if buf.is_empty() {
              buf.resize(page_round_up(BULK_BUF_BYTE), 0);
            }
            let mut out_li = Vec::new();
            loop {
              let cnt = retry_eintr(|| {
                // SAFETY: `owned` is an open directory fd, `attr_list` is valid,
                // and `buf` provides `buf.len()` writable bytes, at least
                // `page_round_up(BULK_BUF_BYTE)`.
                unsafe {
                  getattrlistbulk(
                    owned.as_raw_fd(),
                    (&raw mut attr_list).cast(),
                    buf.as_mut_ptr().cast(),
                    buf.len(),
                    0,
                  )
                }
              })?;
              if cnt == 0 {
                break;
              }
              parse_bulk_batch(&buf, cnt as usize, &mut out_li)?;
            }
            Ok(out_li)
          })
        })
        .await
    }
  }

  fn fs_volume_info<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<VolumeInfo>> + use<'a, 'b> {
    let cpath = path_to_cstring(path.as_path());
    async move {
      let cpath = cpath?;
      let pool = self.fs_pool()?;
      pool
        .run_blocking(move || {
          let mut st = MaybeUninit::<statfs>::uninit();
          retry_eintr(|| {
            // SAFETY: `cpath` is NUL-terminated and `st` points to writable `statfs`.
            unsafe { statfs(cpath.as_ptr(), st.as_mut_ptr()) }
          })?;
          // SAFETY: `statfs` succeeded and initialized `st`.
          let st = unsafe { st.assume_init() };
          Ok(super::volume::volume_info_of(&st, cpath.as_c_str()))
        })
        .await
    }
  }
}
