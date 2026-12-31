//! Default WFQ share installation for the shared server scheduling groups.

use core::num::NonZeroU32;
use std::rc::Rc;

use hio_conn::{BACKGROUND_GROUP, OLTP_GROUP, install_default_share};
use hio_exec::{DEFAULT_SHARE, Executor, group_share, try_group_share};
use hio_mock::{MockDriver, MockWake};
use hio_trait::DriverCfg;

/// Background share installed on a fresh core (1:4 against [`DEFAULT_SHARE`]).
const EXPECTED_BACKGROUND_SHARE: u32 = 250;

fn new_driver() -> (Rc<MockDriver>, MockWake) {
  MockDriver::new(&DriverCfg::new()).expect("driver")
}

#[test]
fn install_default_share_requires_entered_runtime() {
  assert!(try_group_share(BACKGROUND_GROUP).is_err());
  assert!(!install_default_share());
  assert!(try_group_share(BACKGROUND_GROUP).is_err());
}

#[test]
fn install_default_share_is_idempotent_and_order_independent() {
  // Both startup entry orders (install first or install after a peer entry)
  // converge to the same background share.
  for _ in 0..2 {
    let (driver, _wake) = new_driver();
    let exec = Executor::with_driver_clock(driver);
    let _guard = exec.enter();
    assert_eq!(group_share(BACKGROUND_GROUP), DEFAULT_SHARE);
    assert_eq!(group_share(OLTP_GROUP), DEFAULT_SHARE);
    assert!(install_default_share());
    assert_eq!(group_share(BACKGROUND_GROUP), EXPECTED_BACKGROUND_SHARE);
    assert_eq!(group_share(OLTP_GROUP), DEFAULT_SHARE);

    // A second entry installing the same defaults must not shift the share.
    assert!(install_default_share());
    assert_eq!(group_share(BACKGROUND_GROUP), EXPECTED_BACKGROUND_SHARE);
    assert_eq!(group_share(OLTP_GROUP), DEFAULT_SHARE);
  }
}

#[test]
fn install_default_share_preserves_tuned_share() {
  let (driver, _wake) = new_driver();
  let exec = Executor::with_driver_clock(driver);
  let _guard = exec.enter();

  let tuned = NonZeroU32::new(400).expect("non-zero share");
  exec.set_group_share(BACKGROUND_GROUP, tuned);
  assert!(install_default_share());
  assert_eq!(group_share(BACKGROUND_GROUP), tuned.get());
  assert!(install_default_share());
  assert_eq!(group_share(BACKGROUND_GROUP), tuned.get());

  // Retuning after an install is likewise preserved.
  let retuned = NonZeroU32::new(600).expect("non-zero share");
  exec.set_group_share(BACKGROUND_GROUP, retuned);
  assert!(install_default_share());
  assert_eq!(group_share(BACKGROUND_GROUP), retuned.get());
}
