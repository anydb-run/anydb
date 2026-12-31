//! Directory watch decoding and pipe readiness.

use hio_trait::{DirEventKind, PathOwned};
use windows_sys::Win32::{
  Foundation::GetHandleInformation,
  Storage::FileSystem::{
    FILE_ACTION_ADDED, FILE_ACTION_MODIFIED, FILE_ACTION_REMOVED, FILE_ACTION_RENAMED_NEW_NAME,
    FILE_ACTION_RENAMED_OLD_NAME, FILE_NOTIFY_CHANGE_ATTRIBUTES, FILE_NOTIFY_CHANGE_CREATION,
    FILE_NOTIFY_CHANGE_DIR_NAME, FILE_NOTIFY_CHANGE_FILE_NAME, FILE_NOTIFY_CHANGE_LAST_WRITE,
    FILE_NOTIFY_CHANGE_SIZE,
  },
  System::{Pipes::PeekNamedPipe, Threading::CreateEventW},
};

use super::*;
use crate::path::name_of_wide;

// ---------------------------------------------------------------------------
// Directory watch
// ---------------------------------------------------------------------------

/// One in-flight directory read and the objects it references.
pub(super) struct DirReadState {
  /// Buffer the kernel writes change records into.
  pub(super) buf: Vec<u8>,
  /// Directory handle the read belongs to; held only to keep it open.
  pub(super) _dir: Rc<OwnedHandle>,
}

/// Directory watch handle managed by one [`WinDriver`].
pub struct WinDirWatch {
  /// Open directory handle, shared with a pending read payload.
  pub(super) dir: Rc<OwnedHandle>,
  /// Event classes requested by the caller.
  pub(super) filter: WatchFilter,
  /// Windows notification mask derived from `filter`.
  pub(super) mask: u32,
  /// Idempotent close flag.
  pub(super) closed: Cell<bool>,
  /// Loop this watch belongs to.
  pub(super) driver: Weak<RefCell<DriverInner>>,
  /// Two buffers rotated so a completed read is parsed while the next request
  /// can already use the other one.
  pub(super) buf_pair: RefCell<[Option<Vec<u8>>; DIR_BUF_CNT]>,
  /// Index of the buffer the next read uses.
  pub(super) active_idx: Cell<usize>,
}

impl WinDirWatch {
  /// Aborts any pending read and marks the watch closed exactly once.
  pub(super) fn close_inner(&self) {
    if self.closed.replace(true) {
      return;
    }
    // SAFETY: the directory handle is live and a null overlapped pointer asks
    // the kernel to cancel every pending read of that handle.
    unsafe { CancelIoEx(self.dir.as_raw_handle(), ptr::null()) };
  }
}

impl Drop for WinDirWatch {
  fn drop(&mut self) {
    self.close_inner();
  }
}

/// Maps a [`WatchFilter`] onto the Windows notification mask.
pub(super) const fn filter_mask(filter: WatchFilter) -> u32 {
  let mut mask = 0u32;
  if filter.contains_create() || filter.contains_remove() || filter.contains_rename() {
    mask |= FILE_NOTIFY_CHANGE_FILE_NAME | FILE_NOTIFY_CHANGE_DIR_NAME;
  }
  if filter.contains_write() {
    mask |= FILE_NOTIFY_CHANGE_SIZE | FILE_NOTIFY_CHANGE_LAST_WRITE;
  }
  if filter.contains_attrib() {
    mask |= FILE_NOTIFY_CHANGE_ATTRIBUTES | FILE_NOTIFY_CHANGE_CREATION;
  }
  mask
}

/// Builds an overflow event that asks the caller to re-scan the directory.
#[inline]
pub(super) fn overflow_event() -> DirEvent {
  DirEvent {
    kind: DirEventKind::Overflow,
    name: PathOwned::default(),
  }
}

/// Reads one little-endian `u32` from `byte_li` at `off`.
///
/// # Safety
///
/// The caller must prove `off + 4 <= byte_li.len()`.
#[inline]
unsafe fn read_u32(byte_li: &[u8], off: usize) -> u32 {
  // SAFETY: the proof above makes the four-byte read stay inside `byte_li`, and
  // `read_unaligned` accepts the buffer's byte alignment.
  unsafe { byte_li.as_ptr().add(off).cast::<u32>().read_unaligned() }
}

/// Maps one `FILE_ACTION` onto the contract event class.
fn action_kind(action: u32, filter: WatchFilter) -> Option<DirEventKind> {
  match action {
    FILE_ACTION_ADDED => Some(DirEventKind::Create),
    FILE_ACTION_REMOVED => Some(DirEventKind::Remove),
    FILE_ACTION_RENAMED_OLD_NAME => Some(DirEventKind::RenameFrom),
    FILE_ACTION_RENAMED_NEW_NAME => Some(DirEventKind::RenameTo),
    // `MODIFIED` covers both data and metadata, so an attribute-only filter
    // reports it as an attribute change.
    FILE_ACTION_MODIFIED if filter.contains_attrib() && !filter.contains_write() => {
      Some(DirEventKind::Attrib)
    }
    FILE_ACTION_MODIFIED => Some(DirEventKind::Write),
    _ => None,
  }
}

/// Parses the `FILE_NOTIFY_INFORMATION` chain of one completed directory read.
pub(super) fn parse_notify(byte_li: &[u8], filter: WatchFilter, out_li: &mut Vec<DirEvent>) {
  let mut off = 0usize;
  while off + NOTIFY_NAME_OFF <= byte_li.len() {
    // SAFETY: the loop condition proves the 12-byte header of this record fits.
    let (next, action, name_len) = unsafe {
      (
        read_u32(byte_li, off),
        read_u32(byte_li, off + 4),
        read_u32(byte_li, off + 8) as usize,
      )
    };
    let name_off = off + NOTIFY_NAME_OFF;
    // A record whose name crosses the end of the buffer is malformed and ends
    // the chain instead of being partially decoded.
    let Some(name_end) = name_off.checked_add(name_len) else {
      break;
    };
    if name_len & 1 != 0 || name_end > byte_li.len() {
      break;
    }
    let name = name_of_wide(&byte_li[name_off..name_end]);
    if let Some(kind) = action_kind(action, filter) {
      out_li.push(DirEvent { kind, name });
    }
    if next == 0 {
      break;
    }
    let Some(next_off) = off.checked_add(next as usize) else {
      break;
    };
    // A forward-only chain cannot loop; a zero or backward step ends it.
    if next_off <= off {
      break;
    }
    off = next_off;
  }
}

// ---------------------------------------------------------------------------
// Raw descriptor helpers
// ---------------------------------------------------------------------------

/// Rejects a null, sentinel or unprobeable handle.
pub(super) fn check_handle(handle: RawHandle) -> IoResult<()> {
  if handle.is_null() || handle == INVALID_HANDLE_VALUE {
    return Err(input_error(TXT_INVALID_WATCH));
  }
  let mut flag = 0u32;
  // SAFETY: `flag` is writable storage for one flag word, and probing a handle
  // only reads its flags without taking ownership.
  if unsafe { GetHandleInformation(handle, &raw mut flag) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}

/// Queries how many bytes a pipe holds without consuming them.
pub(super) fn probe_pipe(handle: HANDLE) -> io::Result<u32> {
  let mut avail = 0u32;
  // SAFETY: `handle` is a live pipe, and a null buffer with a zero size asks
  // only for the available byte count, which `avail` receives.
  let ok = unsafe {
    PeekNamedPipe(
      handle,
      ptr::null_mut(),
      0,
      ptr::null_mut(),
      &raw mut avail,
      ptr::null_mut(),
    )
  };
  if ok == 0 {
    Err(io::Error::last_os_error())
  } else {
    Ok(avail)
  }
}

/// Classifies a read probe, or asks the caller to wait for more data.
pub(super) fn pipe_ready(probe: io::Result<u32>) -> io::Result<Option<RawPollReady>> {
  match probe {
    Err(err) if is_pipe_gone(&err) => Ok(Some(RawPollReady {
      readable: true,
      writable: false,
      hup: true,
      err: false,
    })),
    Err(err) => Err(err),
    Ok(avail) if avail > 0 => Ok(Some(RawPollReady {
      readable: true,
      writable: false,
      hup: false,
      err: false,
    })),
    Ok(_) => Ok(None),
  }
}

/// Creates a private auto-reset event used as the wait target of a pipe read.
pub(super) fn create_event() -> IoResult<OwnedHandle> {
  // SAFETY: a null attribute and name request a private auto-reset event.
  let raw = unsafe { CreateEventW(ptr::null(), 0, 0, ptr::null()) };
  if raw.is_null() {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // SAFETY: the event handle is fresh and adopted exactly once.
  Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}
