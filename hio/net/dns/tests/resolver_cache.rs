//! Shared thread-local resolver cache: one resolver per active driver wrapping
//! the same net core, released before the driver drops.

use core::any::Any;
use std::rc::Rc;

use hio_exec::swap_current_driver;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

#[test]
fn active_driver_shares_one_resolver() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver starts");
  let weak = Rc::downgrade(&driver);
  let prev = swap_current_driver(Some(Rc::clone(&driver) as Rc<dyn Any>));

  let core = hio_net::try_current_net_core::<MockDriver>().expect("active driver builds a core");
  let first =
    hio_dns::try_current_resolver::<MockDriver>().expect("active driver builds a resolver");
  let second =
    hio_dns::try_current_resolver::<MockDriver>().expect("second lookup reuses the resolver");
  assert!(Rc::ptr_eq(first.core().pool_rc(), core.pool_rc()));
  assert!(Rc::ptr_eq(first.core().pool_rc(), second.core().pool_rc()));

  hio_dns::release_active_resolver(&driver);
  hio_net::release_active_net_core(&driver);
  let fresh =
    hio_dns::try_current_resolver::<MockDriver>().expect("released cache rebuilds lazily");
  assert!(!Rc::ptr_eq(first.core().pool_rc(), fresh.core().pool_rc()));

  hio_dns::release_active_resolver(&driver);
  hio_net::release_active_net_core(&driver);
  drop((core, first, second, fresh));
  let _ = swap_current_driver(prev);
  drop(driver);
  assert_eq!(
    weak.strong_count(),
    0,
    "releasing the caches must let the driver drop"
  );
}
