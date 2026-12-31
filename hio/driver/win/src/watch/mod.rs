#![cfg(all(target_os = "windows", feature = "watch"))]

//! Windows directory, child-process and raw-descriptor watches ([`WatchDriver`]).
//!
//! Every watch routes its kernel notification through a wait completion packet
//! bound to the completion port of [`WinDriver`], so no background thread ever
//! polls a handle. A directory watch issues overlapping
//! `ReadDirectoryChangesW` requests on the loop's port; a process or descriptor
//! watch associates a packet with the waitable object. Cancelling a future
//! removes the association first, so the kernel never writes through storage
//! that is already gone.

use core::ffi::c_void;
use std::{
  any::Any,
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  io,
  mem::{forget, offset_of, replace},
  os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle},
  pin::Pin,
  ptr::{self, without_provenance_mut},
  rc::{Rc, Weak},
  task::{Context, Poll, Waker},
};

use hio_slab::GenSlab;
use hio_trait::{
  DirEvent, IoError, IoResult, PathView, ProcExitStatus, RawPollKind, RawPollReady,
  TXT_FOREIGN_WATCH, WatchDriver, WatchFilter,
};
use windows_sys::Win32::{
  Foundation::{
    ERROR_BROKEN_PIPE, ERROR_GEN_FAILURE, ERROR_IO_INCOMPLETE, ERROR_IO_PENDING,
    ERROR_NOTIFY_ENUM_DIR, ERROR_PIPE_NOT_CONNECTED, GENERIC_READ, GENERIC_WRITE, HANDLE,
    INVALID_HANDLE_VALUE, STATUS_SUCCESS,
  },
  Storage::FileSystem::{
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OVERLAPPED, FILE_LIST_DIRECTORY, FILE_NOTIFY_INFORMATION,
    FILE_TYPE_PIPE, GetFileType, OPEN_EXISTING, ReadDirectoryChangesW, ReadFile, SYNCHRONIZE,
  },
  System::{
    IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED},
    Threading::{GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION},
  },
};

use crate::{
  error::{input_error, invalid_handle, ntstatus_error},
  iocp::{CancelTarget, DriverInner, OverlappedFuture, WinDriver, submit_ov_state},
  key::{SLOT_COMPLETION_KEY, WAIT_PACKET_KEY},
  wait_packet::{NtWaitApi, nt_wait_api},
};

mod dir;
mod driver;
mod packet;

pub use dir::WinDirWatch;
pub(crate) use packet::{WaitPacketTable, drain_defer_wait};

/// Message returned when a path or filter cannot be used.
const TXT_INVALID_WATCH: &str = "invalid Windows directory watch";
/// Message returned when a watch was opened with an empty filter.
const TXT_EMPTY_FILTER: &str = "dir watch filter selects no event class";
/// Message returned when `ntdll` exposes no wait completion packet call.
const TXT_NO_NT_WAIT: &str = "ntdll.dll exposes no wait completion packet call";
/// Message returned when a pipe handle cannot arm an overlapped wait.
const TXT_SYNC_PIPE: &str =
  "a synchronous pipe handle cannot be watched; open it with FILE_FLAG_OVERLAPPED";
/// Message returned when a wait asks a pipe for writability.
const TXT_PIPE_WRITE_WAIT: &str = "a Windows pipe has no waitable writable state";

/// Bytes one directory read buffer holds.
const DIR_BUF_SIZE: usize = 4096;

/// Read buffers a watch rotates between.
const DIR_BUF_CNT: usize = 2;

/// Byte offset of the file name inside [`FILE_NOTIFY_INFORMATION`].
///
/// The trailing `FileName` field already declares one code unit, so this is the
/// header width a record needs before its name starts.
const NOTIFY_NAME_OFF: usize = offset_of!(FILE_NOTIFY_INFORMATION, FileName);

/// Builds the error reported when a kernel call yields a null handle.
#[inline]
fn gen_failure() -> IoError {
  IoError::from(io::Error::from_raw_os_error(ERROR_GEN_FAILURE as i32))
}

/// Whether `err` reports a pipe whose peer closed.
#[inline]
fn is_pipe_gone(err: &io::Error) -> bool {
  matches!(
    err.raw_os_error(),
    Some(code) if code == ERROR_BROKEN_PIPE as i32 || code == ERROR_PIPE_NOT_CONNECTED as i32
  )
}
