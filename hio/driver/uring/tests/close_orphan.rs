#![cfg(all(
  target_os = "linux",
  any(feature = "net", feature = "fs"),
  feature = "test-support"
))]
#![cfg(not(miri))]

//! White-box cases of the orphan-close table indexed by in-flight slot.
//!
//! Abandoned closes are recorded at their slot index, so completion order must
//! not affect lookup, a successful close must not close the descriptor twice,
//! a recoverable failure must close it exactly once, and a stale generation
//! must leave a newer slot's record untouched.

use std::{
  fs::File,
  os::fd::{FromRawFd, IntoRawFd, OwnedFd, RawFd},
};

use hio_uring::{__reclaim_close_orphan, __take_close_orphan, __track_close_orphan};

/// Orphan-close records indexed by slot number and guarded by generation.
type CloseOrphan = Vec<Option<(u32, RawFd)>>;

/// Slot index and generation pair used by one test record.
type Key = (u32, u32);

/// Opens one descriptor the tests can close and inspect.
fn open_null_fd() -> RawFd {
  File::open("/dev/null")
    .expect("open /dev/null")
    .into_raw_fd()
}

/// Reports whether `fd` still names an open descriptor.
fn fd_is_open(fd: RawFd) -> bool {
  // SAFETY: `fcntl` only queries the descriptor number.
  unsafe { libc::fcntl(fd, libc::F_GETFD) != -1 }
}

/// Releases a descriptor the test still owns.
fn close_raw(fd: RawFd) {
  // SAFETY: the caller still owns `fd` and releases it exactly once.
  unsafe { drop(OwnedFd::from_raw_fd(fd)) };
}

/// Records `fd` at the slot index and generation named by `key`.
fn track(table: &mut CloseOrphan, live_cnt: &mut usize, key: Key, fd: RawFd) {
  __track_close_orphan(table, live_cnt, key.0, key.1, fd);
}

/// Takes the descriptor recorded for `key` when its generation matches.
fn take(table: &mut CloseOrphan, live_cnt: &mut usize, key: Key) -> Option<RawFd> {
  __take_close_orphan(table, live_cnt, key.0, key.1)
}

/// Reclaims one abandoned close completion for `key`.
fn reclaim(table: &mut CloseOrphan, live_cnt: &mut usize, key: Key, res: i32) {
  __reclaim_close_orphan(table, live_cnt, key.0, key.1, res);
}

#[test]
fn orphan_close_records_clear_in_every_completion_order() {
  for count in [256usize, 1024] {
    let mut crossing = Vec::with_capacity(count);
    let mut low = 0usize;
    let mut high = count;
    while low < high {
      low += 1;
      crossing.push(low - 1);
      if low < high {
        high -= 1;
        crossing.push(high);
      }
    }
    let orders = [
      (0..count).collect::<Vec<_>>(),
      (0..count).rev().collect::<Vec<_>>(),
      (0..count)
        .step_by(2)
        .chain((1..count).step_by(2))
        .collect::<Vec<_>>(),
      crossing,
    ];
    for order in orders {
      let mut table = CloseOrphan::new();
      let mut live_cnt = 0usize;
      let keys = (0..count).map(|idx| (idx as u32, 1u32)).collect::<Vec<_>>();
      for (idx, key) in keys.iter().enumerate() {
        track(&mut table, &mut live_cnt, *key, idx as RawFd);
      }
      assert_eq!(live_cnt, count, "every in-flight close must be counted");
      assert_eq!(
        table.iter().filter(|entry| entry.is_some()).count(),
        count,
        "every in-flight close must have one record"
      );
      let mut located = 0usize;
      for idx in order {
        let key = keys[idx];
        assert_eq!(take(&mut table, &mut live_cnt, key), Some(idx as RawFd));
        assert_eq!(
          take(&mut table, &mut live_cnt, key),
          None,
          "a record must be taken once"
        );
        located += 1;
      }
      assert_eq!(located, count, "one direct lookup per completion");
      assert_eq!(live_cnt, 0, "every record must clear after completion");
      assert!(
        table.is_empty(),
        "the table must empty after the last close"
      );
    }
  }
}

#[test]
fn abandoned_close_only_recloses_on_recoverable_failure() {
  let mut table = CloseOrphan::new();
  let mut live_cnt = 0usize;
  let success_key = (0, 3);
  let success_fd = open_null_fd();
  let fail_key = (1, 3);
  let fail_fd = open_null_fd();
  track(&mut table, &mut live_cnt, success_key, success_fd);
  track(&mut table, &mut live_cnt, fail_key, fail_fd);

  reclaim(&mut table, &mut live_cnt, success_key, 0);
  assert!(
    fd_is_open(success_fd),
    "a successful close must not be closed twice"
  );
  assert!(
    table[0].is_none(),
    "the success record must leave the table"
  );

  reclaim(&mut table, &mut live_cnt, fail_key, -libc::EINVAL);
  assert!(
    !fd_is_open(fail_fd),
    "a recoverable error must close the descriptor"
  );
  assert_eq!(live_cnt, 0, "the failure record must leave the table");
  assert!(
    table.is_empty(),
    "the table must empty after the last close"
  );

  // A repeated completion for the same record must find nothing and leave the
  // already closed descriptor alone.
  reclaim(&mut table, &mut live_cnt, fail_key, -libc::EINVAL);
  assert_eq!(
    live_cnt, 0,
    "a repeated failure completion must not change the count"
  );
  assert!(
    table.is_empty(),
    "a repeated failure completion must leave the table empty"
  );
  assert!(
    !fd_is_open(fail_fd),
    "a repeated failure completion must not reopen the descriptor"
  );

  close_raw(success_fd);
}

#[test]
fn stale_generation_completion_leaves_newer_slot_record() {
  let mut table = CloseOrphan::new();
  let mut live_cnt = 0usize;
  let old_key = (4, 2);
  let old_fd = open_null_fd();
  track(&mut table, &mut live_cnt, old_key, old_fd);
  assert_eq!(take(&mut table, &mut live_cnt, old_key), Some(old_fd));
  close_raw(old_fd);

  let new_key = (4, 3);
  let new_fd = open_null_fd();
  track(&mut table, &mut live_cnt, new_key, new_fd);
  assert_eq!(
    take(&mut table, &mut live_cnt, old_key),
    None,
    "an older generation must not take the newer record"
  );
  reclaim(&mut table, &mut live_cnt, old_key, -libc::EINVAL);
  assert!(
    fd_is_open(new_fd),
    "a stale completion must not close the newer descriptor"
  );
  assert_eq!(take(&mut table, &mut live_cnt, new_key), Some(new_fd));
  assert_eq!(live_cnt, 0);
  assert!(table.is_empty());
  close_raw(new_fd);
}
