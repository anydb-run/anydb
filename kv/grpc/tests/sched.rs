//! Foreground OLTP and background scheduling groups on one core.

use core::cell::Cell;
use std::{error::Error as StdError, rc::Rc};

use anydb_grpc::sched::{BACKGROUND_GROUP, OLTP_GROUP, install_default_share};
use hio::{
  MockRuntime,
  rt::tuning::{DEFAULT_SHARE, SchedGroup, group_share, sched_group},
  spawn_local_in,
};

#[test]
fn spawned_task_reports_its_group() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let seen = Rc::new(Cell::new(None));
    let slot = Rc::clone(&seen);
    let handle = spawn_local_in(OLTP_GROUP, async move {
      slot.set(Some(sched_group().as_u8()));
    });
    handle.await.map_err(|_| "oltp task failed")?;
    assert_eq!(seen.get(), Some(OLTP_GROUP.as_u8()));

    let slot = Rc::clone(&seen);
    let handle = spawn_local_in(BACKGROUND_GROUP, async move {
      slot.set(Some(sched_group().as_u8()));
    });
    handle.await.map_err(|_| "background task failed")?;
    assert_eq!(seen.get(), Some(BACKGROUND_GROUP.as_u8()));
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}

#[test]
fn default_share_keeps_oltp_ahead_of_background() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    assert!(install_default_share(), "an entered core has an executor");
    assert_eq!(OLTP_GROUP.as_u8(), 1);
    assert_eq!(BACKGROUND_GROUP.as_u8(), 2);
    assert_eq!(group_share(OLTP_GROUP), 4_000);
    assert_eq!(group_share(BACKGROUND_GROUP), 1_000);
    assert!(group_share(OLTP_GROUP) > group_share(BACKGROUND_GROUP));
    // Per-organization WFQ slots `3..=7` stay untouched at DEFAULT_SHARE.
    for raw_id in 3_u8..=7 {
      if let Some(org_group) = SchedGroup::from_raw(raw_id) {
        assert_eq!(group_share(org_group), DEFAULT_SHARE);
      }
    }
  });
  Ok(())
}
