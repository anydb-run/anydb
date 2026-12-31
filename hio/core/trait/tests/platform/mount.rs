//! Mount snapshot diff covers mounts, unmounts, remounts and free-space churn.

use hio_trait::{MountEvent, MountEventKind, VolumeInfo, diff_mount_li, sort_mount_li};

/// Snapshot entry of one mount point with an explicit volume identity.
fn event(mount_point: &str, fs_type: &str, total_byte: u64, avail_byte: u64) -> MountEvent {
  MountEvent {
    kind: MountEventKind::Mounted,
    mount_point: mount_point.into(),
    fs_type: fs_type.into(),
    vol_info: VolumeInfo {
      case_insensitive: false,
      block_size: 4096,
      total_byte,
      avail_byte,
    },
  }
}

#[test]
fn diff_reports_mounted_unmounted_and_remounted() {
  let prev_li = [
    event("/a", "ext4", 100, 50),
    event("/b", "ext4", 100, 50),
    event("/c", "ext4", 100, 50),
  ];
  let cur_li = [
    event("/a", "ext4", 100, 50),
    event("/c", "xfs", 100, 50),
    event("/d", "ext4", 100, 50),
  ];
  let mut out_li = Vec::new();
  let added = diff_mount_li(&prev_li, &cur_li, &mut out_li);
  assert_eq!(added, 3, "one event per changed mount point");
  assert_eq!(
    out_li.iter().map(|event| event.kind).collect::<Vec<_>>(),
    [
      MountEventKind::Unmounted,
      MountEventKind::Remounted,
      MountEventKind::Mounted,
    ],
    "the merged stream stays sorted by mount point"
  );
  assert_eq!(out_li[0].mount_point.as_bytes(), b"/b");
  assert_eq!(out_li[1].mount_point.as_bytes(), b"/c");
  assert_eq!(out_li[2].mount_point.as_bytes(), b"/d");
}

#[test]
fn diff_ignores_free_space_churn() {
  let prev = [event("/a", "ext4", 100, 50)];
  let cur = [event("/a", "ext4", 200, 10)];
  let mut out_li = Vec::new();
  assert_eq!(
    diff_mount_li(&prev, &cur, &mut out_li),
    0,
    "resize and write activity must not look like a remount"
  );
  assert!(out_li.is_empty());
}

#[test]
fn sort_keeps_last_record_of_stacked_mount() {
  let mut entry_li = vec![
    event("/v", "hfs", 100, 10),
    event("/w", "apfs", 200, 20),
    event("/v", "apfs", 300, 30),
  ];
  sort_mount_li(&mut entry_li);
  assert_eq!(entry_li.len(), 2, "one record per mount point");
  assert_eq!(entry_li[0].mount_point.as_bytes(), b"/v");
  assert_eq!(entry_li[0].fs_type, "apfs");
  assert_eq!(entry_li[0].vol_info.total_byte, 300);
  assert_eq!(entry_li[1].mount_point.as_bytes(), b"/w");
  assert!(
    entry_li.is_sorted_by(|a, b| a.mount_point.as_bytes() < b.mount_point.as_bytes()),
    "the snapshot stays strictly increasing: {entry_li:?}"
  );
}
