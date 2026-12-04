//! Foreground OLTP and background scheduling groups on one core.

use core::cell::Cell;
use std::rc::Rc;

use anydb_grpc::sched::{
  BACKGROUND_GROUP, BACKGROUND_GROUP_ID, BACKGROUND_SHARE, OLTP_GROUP, OLTP_GROUP_ID, OLTP_SHARE,
  install_default_share,
};
use hio::{
  MockRuntime,
  rt::tuning::{group_share, sched_group},
  spawn_local_in,
};

#[test]
fn spawned_task_reports_its_group() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let seen = Rc::new(Cell::new(None));
    let slot = Rc::clone(&seen);
    let handle = spawn_local_in(OLTP_GROUP, async move {
      slot.set(Some(sched_group().as_u8()));
    });
    handle.await.expect("oltp task");
    assert_eq!(seen.get(), Some(OLTP_GROUP_ID));

    let slot = Rc::clone(&seen);
    let handle = spawn_local_in(BACKGROUND_GROUP, async move {
      slot.set(Some(sched_group().as_u8()));
    });
    handle.await.expect("background task");
    assert_eq!(seen.get(), Some(BACKGROUND_GROUP_ID));
  });
}

#[test]
fn default_share_prioritizes_oltp_over_background() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    assert!(install_default_share(), "an entered core has an executor");
    assert_eq!(group_share(OLTP_GROUP), OLTP_SHARE);
    assert_eq!(group_share(BACKGROUND_GROUP), BACKGROUND_SHARE);
  });
}
