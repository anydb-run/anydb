#![cfg(all(target_os = "windows", feature = "fs"))]

//! Single-pass Windows bulk directory scan and volume properties
//! ([`FsBulkDirDriver`]).
//!
//! One directory handle opened with `FILE_LIST_DIRECTORY` is drained through
//! `GetFileInformationByHandleEx` with `FileIdBothDirectoryRestartInfo` and
//! `FileIdBothDirectoryInfo`, so a 64 KiB batch returns the name, file
//! identifier, attributes, reparse tag, size and three timestamps of hundreds of
//! entries per kernel call instead of one `stat` per entry.
//!
//! Every call parks on the driver's offload worker, the same single thread that
//! already handles the other blocking file calls, so a pure network loop keeps
//! its core free for the completion port. The batch buffer is one `Vec<u64>`
//! whose elements keep the 8-byte alignment `FILE_ID_BOTH_DIR_INFO` expects;
//! entries are decoded through unaligned reads and bounds-checked byte offsets.

use core::mem::{offset_of, size_of};
use std::{cell::RefCell, future::Future, io, os::windows::io::AsRawHandle, ptr, slice};

use hio_trait::{BulkDirEntry, DirEntry, FsBulkDirDriver, IoError, IoResult, PathView, VolumeInfo};
use windows_sys::Win32::{
  Foundation::{ERROR_FILE_NOT_FOUND, ERROR_NO_MORE_FILES, HANDLE},
  Storage::FileSystem::{
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_REPARSE_POINT,
    FILE_CASE_SENSITIVE_INFO, FILE_FLAG_BACKUP_SEMANTICS, FILE_ID_BOTH_DIR_INFO,
    FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES, FileCaseSensitiveInfo, FileIdBothDirectoryInfo,
    FileIdBothDirectoryRestartInfo, GetDiskFreeSpaceExW, GetFileInformationByHandleEx,
    GetVolumeInformationByHandleW, GetVolumePathNameW, OPEN_EXISTING, SYNCHRONIZE,
  },
};

use crate::{
  fs::tick_to_ns,
  handle::{MODE_DIR, MODE_FILE, MODE_FILE_READONLY, MODE_SYMLINK, block_size_byte, open_handle},
  iocp::WinDriver,
  path::{name_of_wide, path_view_to_wide},
};

/// Size of one batch read requested from the kernel (64 KiB).
const BULK_BUF_BYTE: usize = 64 * 1024;

/// Number of `u64` elements backing [`BULK_BUF_BYTE`], holding the alignment.
const BULK_BUF_U64_CNT: usize = BULK_BUF_BYTE / size_of::<u64>();

/// Length of the buffer `GetVolumePathNameW` fills.
///
/// The mount point prefix of any path is far shorter than this, and a longer
/// answer simply falls back to the queried path.
const ROOT_BUF_LEN: usize = 260;

thread_local! {
  /// 64 KiB batch buffer reused by every scan on the offload worker.
  static BULK_SCRATCH: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

/// UTF-16LE bytes of the `.` entry name.
const NAME_DOT: &[u8] = &[b'.', 0];

/// UTF-16LE bytes of the `..` entry name.
const NAME_DOT_DOT: &[u8] = &[b'.', 0, b'.', 0];

/// `FILE_CASE_SENSITIVE_SEARCH` from `Win32/System/SystemServices.h`.
///
/// The value is repeated here because the `SystemServices` feature is outside
/// the `fs` feature set, and importing the module would pull in a second Win32
/// surface for one constant.
const FILE_CASE_SENSITIVE_SEARCH: u32 = 1;

/// `FILE_CS_FLAG_CASE_SENSITIVE_DIR` from `Win32/Storage/FileSystem.h`.
const FILE_CS_FLAG_CASE_SENSITIVE_DIR: u32 = 1;

/// Reparse tag of a symbolic link (`IO_REPARSE_TAG_SYMLINK`).
const IO_REPARSE_TAG_SYMLINK: u32 = 0xA000_000C;

/// Reparse tag of a mount point (`IO_REPARSE_TAG_MOUNT_POINT`).
const IO_REPARSE_TAG_MOUNT_POINT: u32 = 0xA000_0003;

/// Bytes a record needs before its `FileName` starts.
///
/// The struct is 112 bytes because its trailing `FileName` field declares one
/// code unit, but the last record of a batch carries no tail alignment padding:
/// a one-unit name therefore ends after only 106 bytes.
const FIXED_INFO_SIZE: usize = offset_of!(FILE_ID_BOTH_DIR_INFO, FileName);

/// Message returned when a batch entry points outside the scratch buffer.
const TXT_BAD_ENTRY: &str = "directory entry outside the batch buffer";

/// Fixed fields of one `FILE_ID_BOTH_DIR_INFO` record the scan publishes.
///
/// Only these eight fields are read out of the batch, so a record never needs
/// its full 112-byte struct to be materialized and zero-initialized.
struct RawEntry {
  /// Creation time in 100 ns ticks since 1601.
  create_tick: i64,
  /// Last-write time in 100 ns ticks since 1601.
  write_tick: i64,
  /// File size in bytes.
  end_byte: i64,
  /// `FILE_ATTRIBUTE_*` flags.
  attr: u32,
  /// Reparse tag of a symlink or mount point.
  ea_size: u32,
  /// Volume file identifier.
  file_id: i64,
}

/// Builds one invalid-data error for a malformed kernel batch.
#[inline]
fn bad_entry() -> IoError {
  IoError::from(io::Error::new(io::ErrorKind::InvalidData, TXT_BAD_ENTRY))
}

/// Reads one record field without requiring the record's full 112-byte size.
///
/// # Safety
///
/// The caller must prove `base + field_off + size_of::<T>() <= buf.len()`.
#[inline]
unsafe fn read_field<T: Copy>(buf: &[u8], base: usize, field_off: usize) -> T {
  // SAFETY: the proof above keeps the read inside `buf`, and `read_unaligned`
  // accepts any byte alignment.
  unsafe { ptr::read_unaligned(buf.as_ptr().add(base + field_off).cast::<T>()) }
}

/// Whether `name_raw` names the current or the parent directory.
#[inline]
fn is_dot(name_raw: &[u8]) -> bool {
  name_raw == NAME_DOT || name_raw == NAME_DOT_DOT
}

/// Reads the fixed fields of the record at `off`.
///
/// # Safety
///
/// The caller must prove that `FIXED_INFO_SIZE` bytes are readable at `off`.
#[inline]
unsafe fn raw_entry(buf: &[u8], off: usize) -> RawEntry {
  // SAFETY: the caller proved the whole fixed prefix of this record fits.
  unsafe {
    RawEntry {
      create_tick: read_field(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, CreationTime)),
      write_tick: read_field(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, LastWriteTime)),
      end_byte: read_field(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, EndOfFile)),
      attr: read_field(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, FileAttributes)),
      ea_size: read_field(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, EaSize)),
      file_id: read_field(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, FileId)),
    }
  }
}

/// Builds one bulk entry from its record and raw name bytes.
#[inline]
fn entry_of(buf: &[u8], off: usize, name_raw: &[u8]) -> BulkDirEntry {
  // SAFETY: `parse_batch` verified the fixed prefix of this record.
  let raw = unsafe { raw_entry(buf, off) };
  let attr = raw.attr;
  let is_dir = attr & FILE_ATTRIBUTE_DIRECTORY != 0;
  let is_symlink = attr & FILE_ATTRIBUTE_REPARSE_POINT != 0
    && (raw.ea_size == IO_REPARSE_TAG_SYMLINK || raw.ea_size == IO_REPARSE_TAG_MOUNT_POINT);
  let is_file = !is_dir && !is_symlink;
  let mode = if is_dir {
    MODE_DIR
  } else if is_symlink {
    MODE_SYMLINK
  } else if attr & FILE_ATTRIBUTE_READONLY != 0 {
    MODE_FILE_READONLY
  } else {
    MODE_FILE
  };
  BulkDirEntry {
    name: name_of_wide(name_raw),
    size: if is_dir {
      0
    } else {
      raw.end_byte.max(0) as u64
    },
    mtime_ns: tick_to_ns(raw.write_tick),
    // A volume without creation times reports an all-zero tick count.
    birthtime_ns: (raw.create_tick > 0).then(|| tick_to_ns(raw.create_tick)),
    // `FileId` holds a 64-bit file reference, not a signed quantity: the high
    // 16 bits are the sequence number, so the bit pattern must be kept whole.
    ino: raw.file_id as u64,
    mode,
    is_file,
    is_dir,
    is_symlink,
  }
}

/// Builds one portable entry from its record without reading timestamps, size
/// or file identifier.
#[inline]
fn dir_entry_of(buf: &[u8], off: usize, name_raw: &[u8]) -> DirEntry {
  // SAFETY: `parse_batch` verified the fixed prefix of this record.
  let attr: u32 =
    unsafe { read_field(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, FileAttributes)) };
  let is_dir = attr & FILE_ATTRIBUTE_DIRECTORY != 0;
  let is_file = if is_dir {
    false
  } else if attr & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
    // Only a reparse point can hide a file behind a link or mount point.
    // SAFETY: `EaSize` is inside the fixed prefix `parse_batch` verified.
    let tag: u32 = unsafe { read_field(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, EaSize)) };
    tag != IO_REPARSE_TAG_SYMLINK && tag != IO_REPARSE_TAG_MOUNT_POINT
  } else {
    true
  };
  DirEntry {
    name: name_of_wide(name_raw),
    is_file,
    is_dir,
  }
}

/// Walks one kernel batch and appends every entry except `.` and `..`.
///
/// Entries are chained by `NextEntryOffset`, and the last one of a batch carries
/// zero there. Every name and every next offset is bounds-checked inside `buf`
/// before it is touched.
fn parse_batch<T>(
  buf: &[u8],
  out_li: &mut Vec<T>,
  map: &mut impl FnMut(&[u8], usize, &[u8]) -> T,
) -> IoResult<()> {
  let unit_byte = size_of::<u16>();
  let mut off = 0usize;
  loop {
    // Only the fixed prefix must be present: the last record of a batch can end
    // right after its name, before the struct's own tail padding.
    if buf.len().saturating_sub(off) < FIXED_INFO_SIZE {
      return Err(bad_entry());
    }
    // SAFETY: the length check above proves the fixed fields of this record
    // fit at `off`, and the mapper reads only fields inside that prefix.
    let (next_off, name_byte) = unsafe {
      (
        read_field::<u32>(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, NextEntryOffset)),
        read_field::<u32>(buf, off, offset_of!(FILE_ID_BOTH_DIR_INFO, FileNameLength)),
      )
    };
    let name_byte = name_byte as usize;
    if !name_byte.is_multiple_of(unit_byte) {
      return Err(bad_entry());
    }
    let name_start = off.checked_add(FIXED_INFO_SIZE).ok_or_else(bad_entry)?;
    let name_end = name_start.checked_add(name_byte).ok_or_else(bad_entry)?;
    if name_end > buf.len() {
      return Err(bad_entry());
    }
    let name_raw = &buf[name_start..name_end];
    if !is_dot(name_raw) {
      out_li.push(map(buf, off, name_raw));
    }
    let next_byte = next_off as usize;
    if next_byte == 0 {
      return Ok(());
    }
    off = off.checked_add(next_byte).ok_or_else(bad_entry)?;
    if off >= buf.len() {
      return Err(bad_entry());
    }
  }
}

/// Reads one directory batch and appends its entries.
///
/// `class` restarts the enumeration on the first call and continues it on every
/// later one. A batch that reports the end of the directory returns `false`.
fn read_dir_batch<T>(
  handle: HANDLE,
  class: i32,
  buf: &mut [u8],
  out_li: &mut Vec<T>,
  map: &mut impl FnMut(&[u8], usize, &[u8]) -> T,
) -> IoResult<bool> {
  // SAFETY: `handle` is an open directory handle, and `buf` owns `buf.len()`
  // writable bytes the kernel fills with whole entries.
  if unsafe {
    GetFileInformationByHandleEx(handle, class, buf.as_mut_ptr().cast(), buf.len() as u32)
  } == 0
  {
    let err = io::Error::last_os_error();
    return match err.raw_os_error() {
      // An empty directory and the batch after the last entry both end here.
      Some(code) if code == ERROR_NO_MORE_FILES as i32 || code == ERROR_FILE_NOT_FOUND as i32 => {
        Ok(false)
      }
      _ => Err(IoError::from(err)),
    };
  }
  parse_batch(buf, out_li, map)?;
  Ok(true)
}

/// Enumerates one directory and appends every mapped entry through a single
/// kernel handle and one reused batch buffer.
fn scan_dir_wide<T>(
  wide: &[u16],
  mut map: impl FnMut(&[u8], usize, &[u8]) -> T,
) -> IoResult<Vec<T>> {
  let owned = open_handle(
    wide,
    FILE_LIST_DIRECTORY | SYNCHRONIZE,
    OPEN_EXISTING,
    FILE_FLAG_BACKUP_SEMANTICS,
  )?;
  BULK_SCRATCH.with(|cell| {
    let mut scratch = cell.borrow_mut();
    if scratch.is_empty() {
      scratch.resize(BULK_BUF_U64_CNT, 0);
    }
    // SAFETY: `scratch` owns `BULK_BUF_BYTE` initialized bytes, so the byte view
    // covers the same allocation and stays valid for reads and writes.
    let buf =
      unsafe { slice::from_raw_parts_mut(scratch.as_mut_ptr().cast::<u8>(), BULK_BUF_BYTE) };
    let mut out_li = Vec::new();
    let mut class = FileIdBothDirectoryRestartInfo;
    while read_dir_batch(owned.as_raw_handle(), class, buf, &mut out_li, &mut map)? {
      class = FileIdBothDirectoryInfo;
    }
    Ok(out_li)
  })
}

/// Enumerates one directory into the full bulk record.
pub(crate) fn read_dir_wide(wide: &[u16]) -> IoResult<Vec<BulkDirEntry>> {
  scan_dir_wide(wide, entry_of)
}

/// Lists one directory as portable entries.
///
/// The same single kernel scan drives both listings, so the plain form never
/// materializes the full bulk record or reads timestamps and sizes it discards.
pub(crate) fn read_dir_entry_wide(wide: &[u16]) -> IoResult<Vec<DirEntry>> {
  scan_dir_wide(wide, dir_entry_of)
}

/// Queries case sensitivity, block size and capacity of the volume hosting
/// `wide`.
fn volume_info_wide(wide: &[u16]) -> IoResult<VolumeInfo> {
  let owned = open_handle(
    wide,
    FILE_READ_ATTRIBUTES,
    OPEN_EXISTING,
    FILE_FLAG_BACKUP_SEMANTICS,
  )?;
  let handle = owned.as_raw_handle();
  let mut serial = 0u32;
  let mut max_component = 0u32;
  let mut vol_flag = 0u32;
  // SAFETY: `handle` is live for the call, both name buffers are null with a
  // zero size, and every other out-parameter is one writable `u32`.
  if unsafe {
    GetVolumeInformationByHandleW(
      handle,
      ptr::null_mut(),
      0,
      &raw mut serial,
      &raw mut max_component,
      &raw mut vol_flag,
      ptr::null_mut(),
      0,
    )
  } == 0
  {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // Both capacity calls document a volume root, so the mount point is resolved
  // once and the queried path is used unchanged when that call refuses.
  let mut root = [0u16; ROOT_BUF_LEN];
  // SAFETY: `wide` is NUL-terminated, and `root` owns `ROOT_BUF_LEN` writable
  // units for the call.
  let root_wide =
    if unsafe { GetVolumePathNameW(wide.as_ptr(), root.as_mut_ptr(), ROOT_BUF_LEN as u32) } != 0 {
      &root[..]
    } else {
      wide
    };
  let mut avail_byte = 0u64;
  let mut total_byte = 0u64;
  let mut free_byte = 0u64;
  // SAFETY: `root_wide` is NUL-terminated, and every out-parameter is one
  // writable `u64` for the duration of the call.
  if unsafe {
    GetDiskFreeSpaceExW(
      root_wide.as_ptr(),
      &raw mut avail_byte,
      &raw mut total_byte,
      &raw mut free_byte,
    )
  } == 0
  {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  let mut case_info = FILE_CASE_SENSITIVE_INFO::default();
  // SAFETY: `handle` is live, and `case_info` is one writable record of the
  // size the call is told about.
  let case_ok = unsafe {
    GetFileInformationByHandleEx(
      handle,
      FileCaseSensitiveInfo,
      ptr::from_mut(&mut case_info).cast(),
      size_of::<FILE_CASE_SENSITIVE_INFO>() as u32,
    )
  } != 0;
  // A volume that cannot answer the per-directory query falls back to the
  // volume-wide capability flag.
  let case_insensitive = if case_ok {
    case_info.Flags & FILE_CS_FLAG_CASE_SENSITIVE_DIR == 0
  } else {
    vol_flag & FILE_CASE_SENSITIVE_SEARCH == 0
  };
  Ok(VolumeInfo {
    case_insensitive,
    block_size: block_size_byte(root_wide)?,
    total_byte,
    avail_byte,
  })
}

impl FsBulkDirDriver for WinDriver {
  fn fs_read_dir_bulk<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<BulkDirEntry>>> + use<'a, 'b> {
    let wide = path_view_to_wide(path);
    async move {
      let wide = wide?;
      let offload = self.offload()?;
      offload.run_blocking(move || read_dir_wide(&wide)).await
    }
  }

  fn fs_volume_info<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<VolumeInfo>> + use<'a, 'b> {
    let wide = path_view_to_wide(path);
    async move {
      let wide = wide?;
      let offload = self.offload()?;
      offload.run_blocking(move || volume_info_wide(&wide)).await
    }
  }
}
