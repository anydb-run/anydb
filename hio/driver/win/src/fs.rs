#![cfg(all(target_os = "windows", feature = "fs"))]

//! Windows file-system primitives on overlapped handles and an I/O ring.
//!
//! Positional transfers of a [`WinFile`] always use overlapped I/O on the
//! loop's private completion port: the handle is bound to that port, and an
//! `IoRing` read or write behaves like `ReadFileEx`, which rejects a port-bound
//! handle. The ring still carries file flushes and the fixed file/buffer entry
//! points, whose handles stay unbound. Both paths share one slot table,
//! so a cancellation always ends at the completion that releases the buffer and
//! the file handle the kernel may still reference.
//!
//! Calls that can park for a long time, such as opening a path on a network
//! share, resizing a file or listing a directory, run on one lazily started
//! offload thread. A pure network loop therefore owns neither a disk thread nor
//! a ring at all, and the first blocking file call creates the worker that the
//! loop later detaches during shutdown.
//!
//! Durability and allocation are expressed through
//! `SetFileInformationByHandle`, because Windows has no `ftruncate`/`fallocate`
//! analogue: `FileEndOfFileInfo` moves the logical length and
//! `FileAllocationInfo` reserves clusters without moving it. The latter sets the
//! allocation size exactly, so the implementation only raises a reservation that
//! is smaller than the requested end and never shrinks one.

use std::{
  cell::RefCell,
  fmt, io,
  marker::PhantomData,
  mem::{self, size_of},
  os::windows::io::{AsRawHandle, OwnedHandle, RawHandle},
  ptr,
  rc::{Rc, Weak},
  time::Duration,
};

use hio_trait::{FileStat, IoError, IoResult, OpenOpt, TXT_FILE_CLOSED};
use windows_sys::Win32::{
  Foundation::{
    ERROR_INVALID_PARAMETER, FILETIME, GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE,
  },
  Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CREATE_ALWAYS, CREATE_NEW, CreateDirectoryW, DeleteFileW,
    FILE_ALLOCATION_INFO, FILE_APPEND_DATA, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL,
    FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_BASIC_INFO, FILE_END_OF_FILE_INFO,
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_NO_BUFFERING, FILE_FLAG_OVERLAPPED, FILE_GENERIC_READ,
    FILE_STANDARD_INFO, FILE_WRITE_ATTRIBUTES, FileAllocationInfo, FileBasicInfo,
    FileEndOfFileInfo, FileStandardInfo, FlushFileBuffers, GetFileInformationByHandle,
    GetFileInformationByHandleEx, MOVEFILE_REPLACE_EXISTING, MoveFileExW, OPEN_ALWAYS,
    OPEN_EXISTING, RemoveDirectoryW, SYNCHRONIZE, SetFileInformationByHandle, TRUNCATE_EXISTING,
  },
  System::WindowsProgramming::{
    FILE_SKIP_COMPLETION_PORT_ON_SUCCESS, FILE_SKIP_SET_EVENT_ON_HANDLE,
  },
};

use crate::{
  handle::{MODE_DIR, MODE_FILE, MODE_FILE_READONLY, open_handle},
  iocp::DriverInner,
};

mod buf;
mod driver;
mod ov;

pub(crate) use buf::{FileOv, submit_file_ov};
pub use driver::FixedIoRef;

/// Message returned when the probed ring disappeared before an operation.
const TXT_RING_GONE: &str = "the I/O ring disappeared after it was probed";

/// Largest byte count one positional transfer offers the kernel.
///
/// Both `ReadFile`/`WriteFile` and the ring builders carry a 32-bit count, so a
/// wider buffer is submitted through its representable prefix and the caller
/// sees a short transfer.
pub(crate) const MAX_RW_LEN: usize = u32::MAX as usize;

/// Largest offset the signed file offset field can represent.
pub(crate) const MAX_OFF: u64 = i64::MAX as u64;

/// 100 ns ticks between 1601-01-01 and the Unix epoch.
pub(crate) const UNIX_EPOCH_TICK: i64 = 116_444_736_000_000_000;

/// Length of one `FILETIME` tick in nanoseconds.
pub(crate) const NS_PER_TICK: i128 = 100;

/// Completion notification modes of an overlapped file handle.
///
/// An inline success posts no port record, so the submission path reads the
/// transferred count from the overlay directly.
pub(crate) const NOTIFY_MODE: u8 =
  (FILE_SKIP_COMPLETION_PORT_ON_SUCCESS | FILE_SKIP_SET_EVENT_ON_HANDLE) as u8;

/// Longest inline open that still counts as a local lookup.
///
/// A local `CreateFileW` answers well below this bound, while a path that waits
/// on a redirector or a disconnected volume takes orders of magnitude longer.
pub(crate) const INLINE_OPEN_SLOW: Duration = Duration::from_micros(500);

/// Consecutive slow inline opens that retire the inline path of a loop.
///
/// One slow lookup may be a cold start; two in a row mean the loop is looking
/// at a path it must not wait on, so every later open of that loop uses the
/// offload worker.
pub(crate) const SLOW_OPEN_STREAK: u32 = 2;

/// File handle adopted by one loop.
///
/// The handle is shared through an `Rc` because every in-flight operation keeps
/// its own clone: a caller may cancel the future and drop this value while the
/// kernel still reads or writes the file, and the last clone closes the handle
/// only after the completion that releases it. The value is `!Send` because it
/// holds a weak reference to the loop that owns it.
pub struct WinFile {
  /// Handle the loop owns, taken away by a close.
  handle: Option<Rc<OwnedHandle>>,
  /// Whether every write is placed at the current end of the file.
  pub(crate) append: bool,
  /// Whether the handle was opened for unbuffered direct I/O.
  pub(crate) direct: bool,
  /// Whether an inline completion posts no record on the loop's port.
  pub(crate) skip_iocp: bool,
  /// Loop that adopted this handle.
  driver: Weak<RefCell<DriverInner>>,
  /// The value belongs to the thread of the loop that created it.
  _no_send: PhantomData<*mut ()>,
}

impl WinFile {
  /// Wraps one freshly opened handle under the ownership of `driver`.
  #[inline]
  pub(crate) fn new(
    handle: OwnedHandle,
    append: bool,
    direct: bool,
    skip_iocp: bool,
    driver: Weak<RefCell<DriverInner>>,
  ) -> Self {
    Self {
      handle: Some(Rc::new(handle)),
      append,
      direct,
      skip_iocp,
      driver,
      _no_send: PhantomData,
    }
  }

  /// Raw handle, or `INVALID_HANDLE_VALUE` once the handle was closed.
  #[inline]
  pub(crate) fn raw_handle(&self) -> HANDLE {
    self
      .handle
      .as_ref()
      .map_or(INVALID_HANDLE_VALUE, |handle| handle.as_raw_handle())
  }

  /// Whether this handle was adopted by `driver`.
  #[inline]
  fn belongs_to(&self, driver: &Rc<RefCell<DriverInner>>) -> bool {
    ptr::eq(self.driver.as_ptr(), Rc::as_ptr(driver))
  }

  /// Clones the handle this value still owns.
  #[inline]
  fn cloned_handle(&self) -> IoResult<Rc<OwnedHandle>> {
    self
      .handle
      .clone()
      .ok_or_else(|| invalid_input(TXT_FILE_CLOSED))
  }
}

impl AsRawHandle for WinFile {
  #[inline]
  fn as_raw_handle(&self) -> RawHandle {
    self.raw_handle()
  }
}

impl fmt::Debug for WinFile {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("WinFile")
      .field("handle", &self.raw_handle())
      .field("append", &self.append)
      .finish()
  }
}

impl Drop for WinFile {
  /// Every pending operation or offload job holds its own clone, so the handle
  /// closes with the last one instead of under a live kernel request.
  fn drop(&mut self) {
    drop(self.handle.take());
  }
}

/// Builds one invalid-input error for a rejected argument.
#[inline]
pub(crate) fn invalid_input(txt: &'static str) -> IoError {
  IoError::invalid_input(txt)
}

/// Builds the error the kernel reports for a range outside its offset field.
#[inline]
pub(crate) fn range_error() -> IoError {
  IoError::from(io::Error::from_raw_os_error(ERROR_INVALID_PARAMETER as i32))
}

/// Converts one 100 ns tick count since 1601 to signed nanoseconds.
#[inline]
pub(crate) fn tick_to_ns(tick: i64) -> i64 {
  let ns = (i128::from(tick) - i128::from(UNIX_EPOCH_TICK)) * NS_PER_TICK;
  ns.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

/// Converts one `FILETIME` value to signed nanoseconds.
#[inline]
fn filetime_to_ns(time: &FILETIME) -> i64 {
  let tick = (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime);
  tick_to_ns(i64::try_from(tick).unwrap_or(i64::MAX))
}

/// Reads the metadata of an open handle.
fn stat_handle(handle: HANDLE) -> IoResult<FileStat> {
  // SAFETY: `info` is a plain-old-data out-parameter that the successful call
  // below fills completely.
  let mut info = unsafe { mem::zeroed::<BY_HANDLE_FILE_INFORMATION>() };
  // SAFETY: `handle` is a live handle kept open by the caller or the offload
  // payload, and `info` is one writable record for the duration of the call.
  if unsafe { GetFileInformationByHandle(handle, &raw mut info) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // SAFETY: `basic` is a plain-old-data out-parameter that the successful call
  // below fills completely.
  let mut basic = unsafe { mem::zeroed::<FILE_BASIC_INFO>() };
  // SAFETY: `handle` is still live and `basic` is one writable record for the
  // duration of the call.
  let have_basic = unsafe {
    GetFileInformationByHandleEx(
      handle,
      FileBasicInfo,
      ptr::from_mut(&mut basic).cast(),
      size_of::<FILE_BASIC_INFO>() as u32,
    )
  } != 0;
  // A handle that refuses the newer query keeps the write time as the closest
  // available change time instead of failing the whole metadata request.
  let change_ns = if have_basic {
    tick_to_ns(basic.ChangeTime)
  } else {
    filetime_to_ns(&info.ftLastWriteTime)
  };
  let file_attr = info.dwFileAttributes;
  let is_dir = file_attr & FILE_ATTRIBUTE_DIRECTORY != 0;
  let readonly = file_attr & FILE_ATTRIBUTE_READONLY != 0;
  let mode = if is_dir {
    MODE_DIR
  } else if readonly {
    MODE_FILE_READONLY
  } else {
    MODE_FILE
  };
  // A file system without creation times reports an all-zero `FILETIME`, which
  // never names a real instant and is reported as unavailable.
  let creation_tick = (u64::from(info.ftCreationTime.dwHighDateTime) << 32)
    | u64::from(info.ftCreationTime.dwLowDateTime);
  Ok(FileStat {
    size: (u64::from(info.nFileSizeHigh) << 32) | u64::from(info.nFileSizeLow),
    is_file: !is_dir && file_attr & FILE_ATTRIBUTE_REPARSE_POINT == 0,
    is_dir,
    mtime_ns: filetime_to_ns(&info.ftLastWriteTime),
    birthtime_ns: (creation_tick != 0).then(|| filetime_to_ns(&info.ftCreationTime)),
    atime_ns: filetime_to_ns(&info.ftLastAccessTime),
    ctime_ns: change_ns,
    ino: (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    mode,
    nlink: u64::from(info.nNumberOfLinks),
  })
}

/// Access, disposition and attribute values of one `CreateFileW` call.
struct OpenParam {
  /// Requested access rights.
  access: u32,
  /// Creation disposition.
  disposition: u32,
  /// Flags and attributes of the new handle.
  file_attr: u32,
}

/// Validates `opt` and maps it onto `CreateFileW` arguments.
///
/// The access and disposition rules match `std::fs::OpenOptions`, so a caller
/// moving an open from the standard library keeps its validation behaviour.
fn open_param(opt: OpenOpt) -> IoResult<OpenParam> {
  opt.validate()?;
  let mut access = 0;
  if opt.read {
    access |= GENERIC_READ;
  }
  if opt.write {
    access |= GENERIC_WRITE;
  }
  // An appending handle must carry `FILE_APPEND_DATA`; a plain write right
  // would let a positional write overwrite the file, so read+append keeps only
  // the generic read right beside the append right.
  if opt.append {
    access = if opt.read {
      FILE_APPEND_DATA | FILE_GENERIC_READ
    } else {
      FILE_APPEND_DATA | FILE_WRITE_ATTRIBUTES | SYNCHRONIZE
    };
  }
  let disposition = match (opt.create, opt.truncate, opt.create_new) {
    (_, _, true) => CREATE_NEW,
    (false, false, false) => OPEN_EXISTING,
    (true, false, false) => OPEN_ALWAYS,
    (false, true, false) => TRUNCATE_EXISTING,
    (true, true, false) => CREATE_ALWAYS,
  };
  let mut file_attr = FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED;
  // `FILE_FLAG_NO_BUFFERING` requires sector-aligned buffers and offsets, so it
  // is only set for the explicit direct request; a bare cache hint keeps the
  // ordinary buffered path.
  if opt.direct {
    file_attr |= FILE_FLAG_NO_BUFFERING;
  }
  Ok(OpenParam {
    access,
    disposition,
    file_attr,
  })
}

/// Reads the metadata of a path without opening it as a file.
fn stat_path(wide: &[u16]) -> IoResult<FileStat> {
  // A zero access mask with backup semantics opens files and directories alike
  // for attribute queries and never requires read permission on the content.
  let owned = open_handle(wide, 0, OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS)?;
  stat_handle(owned.as_raw_handle())
}

/// Creates one directory.
fn mkdir_wide(wide: &[u16]) -> IoResult<()> {
  // SAFETY: `wide` owns a NUL-terminated buffer alive for the call and the
  // default security descriptor is requested with a null pointer.
  if unsafe { CreateDirectoryW(wide.as_ptr(), ptr::null()) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}

/// Removes one file.
fn unlink_wide(wide: &[u16]) -> IoResult<()> {
  // SAFETY: `wide` owns a NUL-terminated buffer alive for the call.
  if unsafe { DeleteFileW(wide.as_ptr()) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}

/// Removes one empty directory.
fn rmdir_wide(wide: &[u16]) -> IoResult<()> {
  // SAFETY: `wide` owns a NUL-terminated buffer alive for the call.
  if unsafe { RemoveDirectoryW(wide.as_ptr()) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}

/// Renames one entry, replacing an existing target.
fn rename_wide(src: &[u16], dst: &[u16]) -> IoResult<()> {
  // SAFETY: both buffers own NUL-terminated paths alive for the call.
  if unsafe { MoveFileExW(src.as_ptr(), dst.as_ptr(), MOVEFILE_REPLACE_EXISTING) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}

/// Flushes one directory entry table.
///
/// `FlushFileBuffers` only accepts a writable handle, so the directory is
/// reopened with `GENERIC_WRITE` and backup semantics; a directory the caller
/// may not write reports the access failure instead of pretending the entry
/// reached the device.
fn sync_dir_wide(wide: &[u16]) -> IoResult<()> {
  let owned = open_handle(
    wide,
    GENERIC_WRITE,
    OPEN_EXISTING,
    FILE_FLAG_BACKUP_SEMANTICS,
  )?;
  // SAFETY: `owned` is a live writable handle for the whole call.
  if unsafe { FlushFileBuffers(owned.as_raw_handle()) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}

/// Flushes one file handle through the device write cache.
fn sync_handle(handle: HANDLE) -> IoResult<()> {
  // SAFETY: the handle is kept open by the payload of the offload job for the
  // whole call and `FlushFileBuffers` reads no other argument.
  if unsafe { FlushFileBuffers(handle) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}

/// Reserves storage up to `end` without moving the logical length.
///
/// `FileAllocationInfo` sets the allocation size exactly, so the query below
/// protects a reservation that already outgrew `end` from being shrunk by a
/// later, smaller request.
fn alloc_handle(handle: HANDLE, end: u64) -> IoResult<()> {
  // SAFETY: `standard` is a plain-old-data out-parameter that the successful
  // call below fills completely.
  let mut standard = unsafe { mem::zeroed::<FILE_STANDARD_INFO>() };
  // SAFETY: `handle` is kept open by the payload and `standard` is one writable
  // record for the duration of the call.
  if unsafe {
    GetFileInformationByHandleEx(
      handle,
      FileStandardInfo,
      ptr::from_mut(&mut standard).cast(),
      size_of::<FILE_STANDARD_INFO>() as u32,
    )
  } == 0
  {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  if end <= u64::try_from(standard.AllocationSize).unwrap_or(0) {
    return Ok(());
  }
  // `end` was narrowed to the signed field before the job was submitted.
  let alloc = FILE_ALLOCATION_INFO {
    AllocationSize: end as i64,
  };
  // SAFETY: `handle` is kept open by the payload and `alloc` is one initialized
  // record the call only reads.
  if unsafe {
    SetFileInformationByHandle(
      handle,
      FileAllocationInfo,
      ptr::from_ref(&alloc).cast(),
      size_of::<FILE_ALLOCATION_INFO>() as u32,
    )
  } == 0
  {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}

/// Moves the logical end of `handle` to `len`.
fn set_len_handle(handle: HANDLE, len: u64) -> IoResult<()> {
  // `len` was narrowed to the signed field before the job was submitted.
  let info = FILE_END_OF_FILE_INFO {
    EndOfFile: len as i64,
  };
  // SAFETY: `handle` is kept open by the payload and `info` is one initialized
  // record the call only reads.
  if unsafe {
    SetFileInformationByHandle(
      handle,
      FileEndOfFileInfo,
      ptr::from_ref(&info).cast(),
      size_of::<FILE_END_OF_FILE_INFO>() as u32,
    )
  } == 0
  {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}
