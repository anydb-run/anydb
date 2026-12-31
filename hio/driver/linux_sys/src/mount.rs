#![cfg(all(target_os = "linux", feature = "watch"))]

//! Linux `/proc/self/mountinfo` snapshot, sorted diff and watch handle.
//!
//! The kernel appends one line per mount to `/proc/self/mountinfo` and reports
//! `POLLPRI` on an open descriptor whenever that table changes, so the owning
//! event loop waits on [`LinuxMountWatch::fd_rc`] without a polling thread.
//!
//! Every wake re-reads the table, parses it, and merges the result against the
//! previous snapshot. Both snapshots are sorted by raw mount-point bytes, so the
//! diff is one linear sorted merge and keeps no hash table at all.
//!
//! This module deliberately does not depend on the `fs` feature: volume
//! geometry comes straight from `statfs`, and case folding is probed with
//! `FS_IOC_GETFLAGS` only on filesystems that define the attribute.

use std::{
  borrow::Cow,
  cell::{Cell, RefCell},
  ffi::{CStr, OsStr},
  fs,
  os::{
    fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    unix::ffi::OsStrExt,
  },
  rc::Rc,
};

use hio_posix::err::retry_eintr;
use hio_trait::{
  IoError, IoResult, MountEvent, MountEventKind, PathOwned, VolumeInfo, diff_mount_li,
};
use libc::{ENOENT, O_CLOEXEC, O_RDONLY, open};

use crate::volume::volume_info_of_byte;

/// Path of the kernel mount table, shared by the snapshot reader and the
/// pollable `open`.
const MOUNTINFO_CSTR: &CStr = c"/proc/self/mountinfo";

/// One raw record parsed from `/proc/self/mountinfo`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountInfoEntry {
  /// Mount point with the kernel octal escapes decoded.
  pub mount_point: PathOwned,
  /// Kernel filesystem type name (for example `ext4` or `overlay`).
  pub fs_type: String,
  /// Mount source device or synthetic name with escapes decoded.
  pub source: PathOwned,
}

/// Decodes exactly three octal digits into one byte.
fn octal_byte(digit_li: &[u8]) -> Option<u8> {
  let mut val = 0u16;
  for &digit in digit_li {
    if !(b'0'..=b'7').contains(&digit) {
      return None;
    }
    val = val * 8 + u16::from(digit - b'0');
  }
  u8::try_from(val).ok()
}

/// Decodes the kernel's octal escape form for whitespace and backslashes.
///
/// `proc(5)` emits `\040` for a space, `\011` for a tab, `\012` for a newline
/// and `\134` for a backslash; the same three-digit escape encodes any other
/// byte the kernel needs to hide. A backslash that is not followed by three
/// octal digits is kept literally. The input stays a byte slice so a mount
/// point holding non-UTF-8 bytes survives the walk unchanged.
///
/// A field without a backslash borrows the caller's bytes, so the common case
/// (nearly every mount point) makes no temporary allocation.
fn unescape_octal(field: &[u8]) -> Cow<'_, [u8]> {
  if !field.contains(&b'\\') {
    return Cow::Borrowed(field);
  }
  let mut out = Vec::with_capacity(field.len());
  let mut idx = 0usize;
  while idx < field.len() {
    if field[idx] == b'\\'
      && let Some(byte) = field.get(idx + 1..idx + 4).and_then(octal_byte)
    {
      out.push(byte);
      idx += 4;
      continue;
    }
    out.push(field[idx]);
    idx += 1;
  }
  Cow::Owned(out)
}

/// Parses one `/proc/self/mountinfo` line.
///
/// Kernel format: `mount_id parent_id major:minor root mount_point options
/// [optional_field...] - fs_type source super_options`. Fields are separated by
/// exactly one ASCII space, so splitting on a single space keeps an empty field
/// in place instead of letting `split_ascii_whitespace` shift it. Any number of
/// optional fields may precede the ` - ` separator; a line without one is
/// malformed.
fn parse_mountinfo_line(line: &[u8]) -> Option<MountInfoEntry> {
  let mut token_li = line.split(|&byte| byte == b' ');
  // Mount id, parent id, major:minor and root.
  for _ in 0..4 {
    token_li.next()?;
  }
  let mount_point = token_li.next()?;
  // Mount options.
  token_li.next()?;
  loop {
    if token_li.next()? == b"-" {
      break;
    }
  }
  let fs_type = token_li.next()?;
  let source = token_li.next()?;
  let mount_point = unescape_octal(mount_point);
  let source = unescape_octal(source);
  Some(MountInfoEntry {
    mount_point: PathOwned::from(OsStr::from_bytes(&mount_point)),
    fs_type: String::from_utf8_lossy(fs_type).into_owned(),
    source: PathOwned::from(OsStr::from_bytes(&source)),
  })
}

/// Parses the kernel mount table bytes, dropping malformed lines.
///
/// The result is sorted by raw mount-point bytes and carries one record per
/// mount point. A mount point can appear several times when mounts are stacked;
/// the last record wins because it is the visible mount. Deduplication compacts
/// the sorted vector in place, so no second allocation is made.
pub fn parse_mountinfo(raw: &[u8]) -> Vec<MountInfoEntry> {
  let mut entry_li = Vec::new();
  for raw_line in raw.split(|&byte| byte == b'\n') {
    let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
    if let Some(entry) = parse_mountinfo_line(line) {
      entry_li.push(entry);
    }
  }
  entry_li.sort_by(|a, b| a.mount_point.as_bytes().cmp(b.mount_point.as_bytes()));
  // The later stacked mount is the visible one, so deduplicating the reversed
  // vector drops the earlier records of each run before it is reversed back.
  entry_li.reverse();
  entry_li.dedup_by(|a, b| a.mount_point.as_bytes() == b.mount_point.as_bytes());
  entry_li.reverse();
  entry_li
}

/// Reads the live kernel mount table and describes every mount point.
pub fn snapshot_mount_li() -> IoResult<Vec<MountEvent>> {
  let raw = fs::read(OsStr::from_bytes(MOUNTINFO_CSTR.to_bytes())).map_err(IoError::from)?;
  // The table is parsed as bytes so a mount point holding non-UTF-8 bytes keeps
  // them intact instead of decaying into replacement characters.
  let entry_li = parse_mountinfo(&raw);
  let mut out_li = Vec::with_capacity(entry_li.len());
  for entry in entry_li {
    let vol_info = match volume_info_of_byte(entry.mount_point.as_bytes()) {
      Ok(vol_info) => vol_info,
      // A mount that vanished between the table read and `statfs` simply leaves
      // this snapshot; the next diff reports it unmounted.
      Err(err) if err.raw_os_error() == Some(ENOENT) => continue,
      // A FUSE or restricted mount can refuse `statfs`; it is still mounted, so
      // report it with default geometry instead of dropping the whole snapshot.
      Err(_) => VolumeInfo::default(),
    };
    out_li.push(MountEvent {
      kind: MountEventKind::Mounted,
      mount_point: entry.mount_point,
      fs_type: entry.fs_type,
      vol_info,
    });
  }
  Ok(out_li)
}

/// Mount table watch backed by one pollable `/proc/self/mountinfo` descriptor.
///
/// The descriptor is reference counted so the owning event loop can poll it
/// while this handle stays alive; closing the handle only flips a flag and the
/// kernel descriptor follows the last reference.
pub struct LinuxMountWatch {
  /// Descriptor the owning loop polls for `POLLPRI` mount table changes.
  fd: Rc<OwnedFd>,
  /// Snapshot produced by the previous poll.
  prev_li: RefCell<Vec<MountEvent>>,
  /// Whether the watch was closed explicitly or by drop.
  closed: Cell<bool>,
}

impl LinuxMountWatch {
  /// Opens the kernel mount table for polling.
  ///
  /// The first snapshot is applied by the owning loop, which can run the
  /// blocking table read and `statfs` queries on its disk worker.
  pub fn open() -> IoResult<Self> {
    let raw = retry_eintr(|| {
      // SAFETY: the constant is a NUL-terminated path and a successful call
      // returns a fresh descriptor that no other owner holds.
      unsafe { open(MOUNTINFO_CSTR.as_ptr(), O_RDONLY | O_CLOEXEC) }
    })?;
    // SAFETY: `raw` is a fresh descriptor and this value is its only owner.
    let fd = Rc::new(unsafe { OwnedFd::from_raw_fd(raw) });
    Ok(Self {
      fd,
      prev_li: RefCell::new(Vec::new()),
      closed: Cell::new(false),
    })
  }

  /// Descriptor the owning loop polls for readability or priority changes.
  #[inline]
  pub fn fd_rc(&self) -> Rc<OwnedFd> {
    Rc::clone(&self.fd)
  }

  /// Raw descriptor the owning loop polls.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    self.fd.as_raw_fd()
  }

  /// Whether the watch was closed.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.closed.get()
  }

  /// Re-reads the mount table, appends the changes into `out_li` and reports
  /// how many events were added.
  pub fn poll_and_diff(&self, out_li: &mut Vec<MountEvent>) -> IoResult<usize> {
    if self.closed.get() {
      return Err(IoError::closed());
    }
    let cur_li = snapshot_mount_li()?;
    self.apply_snapshot(cur_li, out_li)
  }

  /// Folds a snapshot taken elsewhere into the stored baseline.
  ///
  /// Callers with a blocking pool take [`snapshot_mount_li`] off the event
  /// loop and hand the result here, so the diff stays on the loop thread. The
  /// first snapshot diffs against an empty baseline and therefore reports every
  /// mount as mounted.
  pub fn apply_snapshot(
    &self,
    cur_li: Vec<MountEvent>,
    out_li: &mut Vec<MountEvent>,
  ) -> IoResult<usize> {
    if self.closed.get() {
      return Err(IoError::closed());
    }
    let mut prev_li = self.prev_li.borrow_mut();
    let added = diff_mount_li(&prev_li, &cur_li, out_li);
    *prev_li = cur_li;
    Ok(added)
  }

  /// Marks the watch closed and is idempotent.
  ///
  /// The descriptor stays alive while the owning loop holds an
  /// [`Self::fd_rc`] clone and is released with the last reference.
  pub fn close(&self) {
    self.closed.set(true);
  }
}

impl Drop for LinuxMountWatch {
  fn drop(&mut self) {
    self.close();
  }
}
