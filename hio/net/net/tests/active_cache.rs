//! Shared thread-local network-core cache: one core per active driver and
//! explicit release before the driver drops.

use core::any::Any;
use std::{num::NonZeroU32, rc::Rc};

use hio_exec::swap_current_driver;
use hio_mock::MockDriver;
use hio_net::{
  NetBufPoolCfg, ensure_active_net_core_cache, release_active_net_core, try_current_net_core,
};
use hio_trait::DriverCfg;

#[test]
fn active_driver_shares_one_net_core() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver starts");
  let weak = Rc::downgrade(&driver);
  let prev = swap_current_driver(Some(Rc::clone(&driver) as Rc<dyn Any>));

  let first = try_current_net_core::<MockDriver>().expect("active driver builds a core");
  let second = try_current_net_core::<MockDriver>().expect("second lookup reuses the core");
  assert!(Rc::ptr_eq(first.driver_rc(), second.driver_rc()));
  assert!(Rc::ptr_eq(first.pool_rc(), second.pool_rc()));

  release_active_net_core(&driver);
  let fresh = try_current_net_core::<MockDriver>().expect("released cache rebuilds lazily");
  assert!(!Rc::ptr_eq(first.pool_rc(), fresh.pool_rc()));

  release_active_net_core(&driver);
  drop((first, second, fresh));
  let _ = swap_current_driver(prev);
  drop(driver);
  assert_eq!(
    weak.strong_count(),
    0,
    "releasing the cache must let the driver drop"
  );
}

#[test]
fn ensure_active_net_core_applies_pool_cfg() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver starts");
  let weak = Rc::downgrade(&driver);
  let prev = swap_current_driver(Some(Rc::clone(&driver) as Rc<dyn Any>));
  let cfg = NetBufPoolCfg::new().with_driver_buf_len(NonZeroU32::new(2048).expect("non-zero"));

  ensure_active_net_core_cache::<MockDriver>(Some(cfg));
  let core = try_current_net_core::<MockDriver>().expect("active driver builds a core");
  assert_eq!(core.pool().cfg(), cfg);

  release_active_net_core(&driver);
  drop(core);
  let _ = swap_current_driver(prev);
  drop(driver);
  assert_eq!(weak.strong_count(), 0);
}
