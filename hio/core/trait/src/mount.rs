//! Asynchronous filesystem mount and unmount event watch contracts.
//!
//! Avoids dedicated polling threads by routing OS-level mount notifications
//! (`EVFILT_FS`, `/proc/self/mountinfo`, volume device notifications) through [`IoDriver`].

use alloc::{string::String, vec::Vec};
use core::{cmp::Ordering, future::Future, mem::swap};

use crate::{IoDriver, IoResult, PathOwned, VolumeInfo};

/// Kind of filesystem mount change delivered by [`MountWatchDriver::mount_watch_next`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MountEventKind {
  /// A filesystem or drive became mounted and visible.
  Mounted,
  /// A previously mounted filesystem or drive was unmounted.
  Unmounted,
  /// Mount attributes, filesystem type or volume metadata changed in place.
  Remounted,
  /// Kernel notification queue overflowed; callers must re-read [`MountWatchDriver::mount_list`].
  Overflow,
}

/// One filesystem mount snapshot or change notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountEvent {
  /// Mount event classification (set to `Mounted` for [`MountWatchDriver::mount_list`]).
  pub kind: MountEventKind,
  /// Mount point path or drive root.
  pub mount_point: PathOwned,
  /// Host filesystem type name (for example `apfs`, `ext4`, `NTFS`).
  pub fs_type: String,
  /// Volume capacity and case-sensitivity capabilities at snapshot time.
  pub vol_info: VolumeInfo,
}

/// Notification that the kernel dropped mount events and the caller must
/// re-read [`MountWatchDriver::mount_list`].
#[inline]
pub fn overflow_event() -> MountEvent {
  MountEvent {
    kind: MountEventKind::Overflow,
    mount_point: PathOwned::default(),
    fs_type: String::new(),
    vol_info: VolumeInfo::default(),
  }
}

/// Whether two snapshots of one mount point describe a remount.
///
/// Capacity is deliberately ignored: `avail_byte` moves on every write and
/// `total_byte` moves on resize, so comparing either would turn ordinary file
/// activity into remount events.
#[inline]
fn mount_changed(prev: &MountEvent, cur: &MountEvent) -> bool {
  prev.fs_type != cur.fs_type
    || prev.vol_info.case_insensitive != cur.vol_info.case_insensitive
    || prev.vol_info.block_size != cur.vol_info.block_size
}

/// Builds the event describing `entry` after its kind changed.
fn rekindled(entry: &MountEvent, kind: MountEventKind) -> MountEvent {
  MountEvent {
    kind,
    ..entry.clone()
  }
}

/// Merges two mount snapshots sorted by raw mount-point bytes.
///
/// Appends `Unmounted` for records only in `prev_li`, `Mounted` for records
/// only in `cur_li`, and `Remounted` when a mount point keeps its identity but
/// changes filesystem type or structural volume attributes. Free-space churn
/// alone does not remount a volume. The merged stream stays sorted because both
/// inputs are, and no hash table is touched.
///
/// Returns how many events were appended to `out_li`.
pub fn diff_mount_li(
  prev_li: &[MountEvent],
  cur_li: &[MountEvent],
  out_li: &mut Vec<MountEvent>,
) -> usize {
  debug_assert!(prev_li.is_sorted_by(|a, b| a.mount_point.as_bytes() < b.mount_point.as_bytes()));
  debug_assert!(cur_li.is_sorted_by(|a, b| a.mount_point.as_bytes() < b.mount_point.as_bytes()));
  let before = out_li.len();
  let mut prev_idx = 0usize;
  let mut cur_idx = 0usize;
  while prev_idx < prev_li.len() && cur_idx < cur_li.len() {
    let prev = &prev_li[prev_idx];
    let cur = &cur_li[cur_idx];
    match prev.mount_point.as_bytes().cmp(cur.mount_point.as_bytes()) {
      Ordering::Less => {
        out_li.push(rekindled(prev, MountEventKind::Unmounted));
        prev_idx += 1;
      }
      Ordering::Greater => {
        out_li.push(rekindled(cur, MountEventKind::Mounted));
        cur_idx += 1;
      }
      Ordering::Equal => {
        if mount_changed(prev, cur) {
          out_li.push(rekindled(cur, MountEventKind::Remounted));
        }
        prev_idx += 1;
        cur_idx += 1;
      }
    }
  }
  for prev in &prev_li[prev_idx..] {
    out_li.push(rekindled(prev, MountEventKind::Unmounted));
  }
  for cur in &cur_li[cur_idx..] {
    out_li.push(rekindled(cur, MountEventKind::Mounted));
  }
  out_li.len() - before
}

/// Sorts a mount snapshot by raw mount-point bytes and keeps one record per point.
///
/// A mount point can appear several times when mounts are stacked; the last
/// record wins because it is the visible mount. The sort is stable so records
/// sharing one mount point keep the kernel's enumeration order for any slice
/// length. `dedup_by` passes the later, about-to-be-removed record first and
/// the earlier kept record second, so swapping them moves the later record into
/// the kept position before the displaced older record is dropped.
pub fn sort_mount_li(entry_li: &mut Vec<MountEvent>) {
  entry_li.sort_by(|a, b| a.mount_point.as_bytes().cmp(b.mount_point.as_bytes()));
  entry_li.dedup_by(|cur, kept| {
    if cur.mount_point.as_bytes() == kept.mount_point.as_bytes() {
      swap(cur, kept);
      true
    } else {
      false
    }
  });
}

/// Folds one fresh snapshot into the event stream of a mount watch.
///
/// Pushes [`overflow_event`] first when notifications were lost, appends the
/// diff of `prev_li` against `cur_li`, and stores `cur_li` as the new baseline.
/// Returns how many events were appended to `out_li`.
pub fn diff_mount_snapshot(
  prev_li: &mut Vec<MountEvent>,
  cur_li: Vec<MountEvent>,
  missed: bool,
  out_li: &mut Vec<MountEvent>,
) -> usize {
  let before = out_li.len();
  if missed {
    out_li.push(overflow_event());
  }
  diff_mount_li(prev_li, &cur_li, out_li);
  *prev_li = cur_li;
  out_li.len() - before
}

/// Asynchronous OS mount-table watch and snapshot contract.
pub trait MountWatchDriver: IoDriver + Sized {
  /// Open mount watch handle managed by this driver.
  type MountWatch: 'static;

  /// Opens an event-loop-integrated mount table watcher.
  fn mount_watch_open(&self) -> IoResult<Self::MountWatch>;

  /// Waits for and appends pending mount change events into `out_li`.
  fn mount_watch_next<'a>(
    &'a self,
    watch: &'a Self::MountWatch,
    out_li: &'a mut Vec<MountEvent>,
  ) -> impl Future<Output = IoResult<usize>> + use<'a, Self>;

  /// Closes a mount watch handle idempotently.
  fn mount_watch_close(&self, watch: Self::MountWatch) -> IoResult<()>;

  /// Queries a full snapshot of currently mounted filesystems.
  fn mount_list<'a>(&'a self) -> impl Future<Output = IoResult<Vec<MountEvent>>> + use<'a, Self>;
}
