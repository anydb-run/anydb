//! Foreground OLTP and background scheduling groups on one core.

use core::cell::Cell;
use std::{error::Error as StdError, rc::Rc};

use anydb_grpc::sched::{BACKGROUND_GROUP, OLTP_GROUP, install_default_share};
use hio::{
  MockRuntime,
  rt::tuning::{group_share, sched_group},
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
    assert!(group_share(OLTP_GROUP) > group_share(BACKGROUND_GROUP));
  });
  Ok(())
}
