//! Shared network-core and resolver caches for the PostgreSQL transport helpers.

use core::any::Any;
use std::rc::Rc;

use hio_dns::{release_active_resolver, try_current_resolver};
use hio_exec::swap_current_driver;
#[cfg(target_os = "linux")]
use hio_linux::{LinuxDriver as PlatDriver, LinuxPlatform as PlatPlatform};
#[cfg(target_os = "macos")]
use hio_mac::{MacDriver as PlatDriver, MacPlatform as PlatPlatform};
use hio_net::{release_active_net_core, try_current_net_core};
use hio_trait::{DriverCfg, Platform};
#[cfg(target_os = "windows")]
use hio_win::{WinDriver as PlatDriver, WinPlatform as PlatPlatform};

#[test]
fn rt_helpers_use_shared_base_caches() {
  let (driver, _wake) = PlatPlatform::new_driver(&DriverCfg::new()).expect("platform driver");
  let weak = Rc::downgrade(&driver);
  let prev = swap_current_driver(Some(Rc::clone(&driver) as Rc<dyn Any>));

  let core = try_current_net_core::<PlatDriver>().expect("pg net core");
  let base_core = try_current_net_core::<PlatDriver>().expect("base net core");
  assert!(Rc::ptr_eq(core.pool_rc(), base_core.pool_rc()));
  let resolver = try_current_resolver::<PlatDriver>().expect("pg resolver");
  let base_resolver = try_current_resolver::<PlatDriver>().expect("base resolver");
  assert!(Rc::ptr_eq(resolver.core().pool_rc(), core.pool_rc()));
  assert!(Rc::ptr_eq(
    resolver.core().pool_rc(),
    base_resolver.core().pool_rc()
  ));

  drop((core, base_core, resolver, base_resolver));
  release_active_net_core(&driver);
  release_active_resolver(&driver);
  let _ = swap_current_driver(prev);
  drop(driver);
  assert_eq!(weak.strong_count(), 0);
}
