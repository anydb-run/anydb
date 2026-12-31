#![cfg(all(target_os = "linux", feature = "watch"))]
#![cfg(not(miri))]

//! Integration tests for the `/proc/self/mountinfo` parser, sorted diff and
//! pollable watch handle in `hio_linux_sys::mount`.

use std::{os::fd::AsRawFd, slice::from_ref};

use hio_linux_sys::mount::{LinuxMountWatch, MountInfoEntry, parse_mountinfo, snapshot_mount_li};
use hio_trait::{MountEvent, MountEventKind, PathOwned, VolumeInfo, diff_mount_li};
use libc::EBADF;

/// Builds one sorted-test snapshot record.
fn event(kind: MountEventKind, mount_point: &[u8], fs_type: &str, block_size: u64) -> MountEvent {
  MountEvent {
    kind,
    mount_point: PathOwned::from(mount_point),
    fs_type: fs_type.into(),
    vol_info: VolumeInfo {
      case_insensitive: false,
      block_size,
      total_byte: 1024,
      avail_byte: 512,
    },
  }
}

/// Finds the record for `mount_point` in a parsed table.
fn find<'a>(entry_li: &'a [MountInfoEntry], mount_point: &[u8]) -> &'a MountInfoEntry {
  entry_li
    .iter()
    .find(|entry| entry.mount_point.as_bytes() == mount_point)
    .expect("mount point was missing from the parsed table")
}

#[test]
fn parse_mountinfo_optional_field_and_escape() {
  let text = concat!(
    "36 35 98:0 /mnt1 /mnt2 rw,noatime master:1 - ext3 /dev/root rw,errors=continue\n",
    // Two optional fields before the separator and an escaped space.
    "37 35 0:42 / /media/My\\040Disk rw shared:1 master:2 - ext4 /dev/sdb1 rw\n",
    // The same mount point stacked later must win over the ext4 record.
    "38 35 0:43 / /media/My\\040Disk rw - tmpfs tmpfs rw\n",
    // Tab and backslash escapes.
    "39 35 0:44 / /esc\\011tab rw - tmpfs tmpfs rw\n",
    "40 35 0:45 / /esc\\134slash rw - tmpfs tmpfs rw\n",
    // A line without the ` - ` separator is malformed and must be skipped.
    "41 35 0:46 / /broken rw shared:1\n",
    "\n",
  );
  let entry_li = parse_mountinfo(text.as_bytes());
  assert_eq!(entry_li.len(), 4);
  assert!(
    entry_li.is_sorted_by(|a, b| a.mount_point.as_bytes() <= b.mount_point.as_bytes()),
    "parsed table must stay sorted by raw mount-point bytes"
  );

  let disk = find(&entry_li, b"/media/My Disk");
  assert_eq!(disk.fs_type, "tmpfs");
  assert_eq!(disk.source.as_bytes(), b"tmpfs");

  let root = find(&entry_li, b"/mnt2");
  assert_eq!(root.fs_type, "ext3");
  assert_eq!(root.source.as_bytes(), b"/dev/root");

  assert_eq!(
    find(&entry_li, b"/esc\ttab").mount_point.as_bytes(),
    b"/esc\ttab"
  );
  assert_eq!(
    find(&entry_li, b"/esc\\slash").mount_point.as_bytes(),
    b"/esc\\slash"
  );
}

#[test]
fn parse_mountinfo_non_utf8_mount_point() {
  // A mount point holding bytes that are not valid UTF-8 must survive parsing
  // byte for byte instead of decaying into replacement characters.
  let line = b"36 35 98:0 / /mnt/raw_\xff\xfe rw - ext4 /dev/sda1 rw\n";
  let entry_li = parse_mountinfo(line);
  assert_eq!(entry_li.len(), 1);
  assert_eq!(entry_li[0].mount_point.as_bytes(), b"/mnt/raw_\xff\xfe");
  assert_eq!(entry_li[0].fs_type, "ext4");
}

#[test]
fn parse_mountinfo_empty_source_field() {
  // The source between the filesystem type and its super options may be empty;
  // splitting on a single space keeps that empty field in place.
  let line = b"36 35 8:1 / /mnt/empty rw - tmpfs  rw\n";
  let entry_li = parse_mountinfo(line);
  assert_eq!(entry_li.len(), 1);
  assert_eq!(entry_li[0].mount_point.as_bytes(), b"/mnt/empty");
  assert_eq!(entry_li[0].fs_type, "tmpfs");
  assert!(entry_li[0].source.is_empty());
}

#[test]
fn diff_mount_li_reports_mounted_unmounted_and_remounted() {
  // Both sides are sorted by mount-point bytes.
  let prev_li = [
    event(MountEventKind::Mounted, b"/", "ext4", 4096),
    event(MountEventKind::Mounted, b"/boot", "ext4", 4096),
    event(MountEventKind::Mounted, b"/old", "tmpfs", 4096),
  ];
  let cur_li = [
    event(MountEventKind::Mounted, b"/", "ext4", 4096),
    // Filesystem type changed in place.
    event(MountEventKind::Mounted, b"/boot", "vfat", 4096),
    // Volume information changed in place.
    event(MountEventKind::Mounted, b"/data", "ext4", 8192),
    event(MountEventKind::Mounted, b"/new", "tmpfs", 4096),
  ];

  let mut out_li = Vec::new();
  let added = diff_mount_li(&prev_li, &cur_li, &mut out_li);
  assert_eq!(added, 4);
  assert_eq!(out_li.len(), 4);

  // The merge keeps the mount-point byte order: /boot, /data and /new are
  // emitted while the walk advances, then the leftover /old unmount follows.
  let boot = &out_li[0];
  assert_eq!(boot.kind, MountEventKind::Remounted);
  assert_eq!(boot.mount_point.as_bytes(), b"/boot");
  assert_eq!(boot.fs_type, "vfat");

  let data = &out_li[1];
  assert_eq!(data.kind, MountEventKind::Mounted);
  assert_eq!(data.mount_point.as_bytes(), b"/data");
  assert_eq!(data.vol_info.block_size, 8192);

  let new = &out_li[2];
  assert_eq!(new.kind, MountEventKind::Mounted);
  assert_eq!(new.mount_point.as_bytes(), b"/new");

  // `/old` sorts after `/new`, so the unmount is emitted last.
  let old = &out_li[3];
  assert_eq!(old.kind, MountEventKind::Unmounted);
  assert_eq!(old.mount_point.as_bytes(), b"/old");
  assert_eq!(old.fs_type, "tmpfs");
}

#[test]
fn diff_mount_li_emits_nothing_for_unchanged_table() {
  let prev_li = [
    event(MountEventKind::Mounted, b"/", "ext4", 4096),
    event(MountEventKind::Mounted, b"/proc", "proc", 4096),
  ];
  let cur_li = prev_li.clone();
  let mut out_li = Vec::new();
  assert_eq!(diff_mount_li(&prev_li, &cur_li, &mut out_li), 0);
  assert!(out_li.is_empty());
}

#[test]
fn diff_mount_li_skip_capacity_fluctuation() {
  // Free space moves whenever any process writes and total space moves on a
  // resize, so neither alone may be reported as a remount.
  let prev = event(MountEventKind::Mounted, b"/data", "ext4", 4096);
  let mut avail_cur = prev.clone();
  avail_cur.vol_info.avail_byte = prev.vol_info.avail_byte.saturating_add(4096);
  let mut total_cur = prev.clone();
  total_cur.vol_info.total_byte = prev.vol_info.total_byte.saturating_add(4096);
  let prev_li = from_ref(&prev);
  for cur in [avail_cur, total_cur] {
    let mut out_li = Vec::new();
    assert_eq!(diff_mount_li(prev_li, &[cur], &mut out_li), 0);
    assert!(out_li.is_empty());
  }
}

#[test]
fn diff_mount_li_remount_on_volume_info_change() {
  let base = event(MountEventKind::Mounted, b"/data", "ext4", 4096);

  let mut case_cur = base.clone();
  case_cur.vol_info.case_insensitive = true;
  let mut block_cur = base.clone();
  block_cur.vol_info.block_size = 8192;
  let mut fs_cur = base.clone();
  fs_cur.fs_type = "vfat".into();

  let prev_li = [base];
  for cur in [case_cur, block_cur, fs_cur] {
    let cur_li = [cur];
    let mut out_li = Vec::new();
    assert_eq!(diff_mount_li(&prev_li, &cur_li, &mut out_li), 1);
    assert_eq!(out_li[0].kind, MountEventKind::Remounted);
  }
}

#[test]
fn snapshot_contains_root_mount() {
  let out_li = snapshot_mount_li().expect("read /proc/self/mountinfo");
  assert!(!out_li.is_empty());
  assert!(
    out_li
      .iter()
      .any(|entry| entry.mount_point.as_bytes() == b"/"),
    "the root mount must appear in a live snapshot"
  );
  assert!(
    out_li
      .iter()
      .all(|entry| entry.kind == MountEventKind::Mounted),
    "snapshot records are always mounted"
  );
  assert!(
    out_li.is_sorted_by(|a, b| a.mount_point.as_bytes() <= b.mount_point.as_bytes()),
    "snapshot must be sorted by raw mount-point bytes"
  );
}

#[test]
fn watch_open_poll_and_close_is_idempotent() {
  let watch = LinuxMountWatch::open().expect("open mount watch");
  assert!(!watch.is_closed());
  assert!(watch.raw_fd() >= 0);
  let fd_rc = watch.fd_rc();
  assert_eq!(fd_rc.as_raw_fd(), watch.raw_fd());

  let mut out_li = Vec::new();
  let added = watch.poll_and_diff(&mut out_li).expect("poll mount table");
  assert_eq!(added, out_li.len());

  watch.close();
  watch.close();
  assert!(watch.is_closed());
  let err = watch
    .poll_and_diff(&mut out_li)
    .expect_err("a closed watch must reject polling");
  assert_eq!(err.raw_os_error(), Some(EBADF));
}

#[test]
fn apply_snapshot_diffs_against_the_previous_baseline() {
  let watch = LinuxMountWatch::open().expect("open mount watch");
  let cur_li = vec![
    event(MountEventKind::Mounted, b"/", "ext4", 4096),
    event(MountEventKind::Mounted, b"/data", "ext4", 4096),
  ];
  let mut out_li = Vec::new();
  assert_eq!(
    watch
      .apply_snapshot(cur_li.clone(), &mut out_li)
      .expect("apply the first snapshot"),
    2
  );
  assert!(
    out_li
      .iter()
      .all(|entry| entry.kind == MountEventKind::Mounted),
    "the first snapshot must report every mount as mounted"
  );

  out_li.clear();
  assert_eq!(
    watch
      .apply_snapshot(cur_li.clone(), &mut out_li)
      .expect("apply the unchanged snapshot"),
    0
  );
  assert!(out_li.is_empty());

  let changed_li = vec![
    event(MountEventKind::Mounted, b"/", "ext4", 4096),
    event(MountEventKind::Mounted, b"/data", "vfat", 4096),
  ];
  assert_eq!(
    watch
      .apply_snapshot(changed_li, &mut out_li)
      .expect("apply the changed snapshot"),
    1
  );
  assert_eq!(out_li[0].kind, MountEventKind::Remounted);
  assert_eq!(out_li[0].mount_point.as_bytes(), b"/data");

  watch.close();
  let err = watch
    .apply_snapshot(cur_li, &mut out_li)
    .expect_err("a closed watch must reject a snapshot");
  assert_eq!(err.raw_os_error(), Some(EBADF));
}
