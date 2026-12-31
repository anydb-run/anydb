//! `inotify` mask mapping and event record stream parser.

use std::{ffi::OsStr, mem::size_of, os::unix::ffi::OsStrExt, ptr};

use hio_trait::{DirEvent, DirEventKind, PathOwned, WatchFilter};
use libc::{
  IN_ATTRIB, IN_CREATE, IN_DELETE, IN_DELETE_SELF, IN_IGNORED, IN_MODIFY, IN_MOVED_FROM,
  IN_MOVED_TO, IN_Q_OVERFLOW, inotify_event,
};

/// Maps a [`WatchFilter`] to the `inotify` masks it requests.
pub(super) const fn filter_to_inotify(filter: WatchFilter) -> u32 {
  let mut mask = 0u32;
  if filter.contains_create() {
    mask |= IN_CREATE;
  }
  if filter.contains_write() {
    mask |= IN_MODIFY;
  }
  if filter.contains_remove() {
    mask |= IN_DELETE | IN_DELETE_SELF;
  }
  if filter.contains_rename() {
    mask |= IN_MOVED_FROM | IN_MOVED_TO;
  }
  if filter.contains_attrib() {
    mask |= IN_ATTRIB;
  }
  mask
}

/// Walks every valid `inotify_event` record in `buf`, invoking
/// `on_record(wd, raw_mask, Some(event))` for a routable change and
/// `on_record(wd, raw_mask, None)` for a watch the kernel removed itself.
///
/// `IN_IGNORED` arrives when a watch disappears without userspace asking, for
/// example when the watched directory is removed or its file system unmounted.
/// The kernel reuses the watch descriptor afterwards, so the caller must drop it
/// from every routing table: a stale mapping would route a later watch's events
/// to the old handle.
pub(super) fn parse_inotify_each(
  buf: &[u8],
  mut on_record: impl FnMut(i32, u32, Option<DirEvent>),
) {
  const EV_HDR: usize = size_of::<inotify_event>();
  let mut off = 0usize;
  while buf.len().saturating_sub(off) >= EV_HDR {
    // SAFETY: the length check above proves `EV_HDR` bytes are readable at
    // `off`, and `read_unaligned` accepts an unaligned record address.
    let ev = unsafe { ptr::read_unaligned(buf.as_ptr().add(off).cast::<inotify_event>()) };
    let name_start = off + EV_HDR;
    let Some(name_end) = name_start
      .checked_add(ev.len as usize)
      .filter(|&end| end <= buf.len())
    else {
      break;
    };
    if (ev.mask & IN_IGNORED) != 0 {
      on_record(ev.wd, ev.mask, None);
      off = name_end;
      continue;
    }
    let kind = if (ev.mask & IN_Q_OVERFLOW) != 0 {
      DirEventKind::Overflow
    } else if (ev.mask & IN_MOVED_FROM) != 0 {
      DirEventKind::RenameFrom
    } else if (ev.mask & IN_MOVED_TO) != 0 {
      DirEventKind::RenameTo
    } else if (ev.mask & IN_CREATE) != 0 {
      DirEventKind::Create
    } else if (ev.mask & IN_MODIFY) != 0 {
      DirEventKind::Write
    } else if (ev.mask & IN_ATTRIB) != 0 {
      DirEventKind::Attrib
    } else if (ev.mask & (IN_DELETE | IN_DELETE_SELF)) != 0 {
      DirEventKind::Remove
    } else {
      off = name_end;
      continue;
    };
    let name = if kind == DirEventKind::Overflow {
      PathOwned::default()
    } else {
      let raw_name = &buf[name_start..name_end];
      let end = raw_name
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(raw_name.len());
      PathOwned::from(OsStr::from_bytes(&raw_name[..end]))
    };
    on_record(ev.wd, ev.mask, Some(DirEvent { kind, name }));
    off = name_end;
  }
}
