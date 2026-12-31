//! Thread-local driver cache ownership across `DriverGuard` lifetimes.

use hio_trait::{DriverCfg, Platform};

use super::*;

#[cfg(feature = "mesh")]
#[test]
fn scoped_guard_releases_driver_cache_on_drop() {
  let (driver, _wake) = PlatPlatform::new_driver(&DriverCfg::new()).expect("driver");
  let weak = Rc::downgrade(&driver);
  let guard = DriverGuard::enter_scoped(Rc::clone(&driver));
  // Build the lazy cache so it owns a driver reference of its own.
  drop(current_net_core());
  drop(driver);
  // Reference holders: the guard, the active slot, the cache, the exec guard,
  // and the fs guard when the fs feature is enabled.
  let expected = 3 + 1 + usize::from(cfg!(feature = "fs"));
  assert_eq!(
    weak.strong_count(),
    expected,
    "the guard, the active slot, the cache and the nested driver guards hold references"
  );
  drop(guard);
  assert_eq!(
    weak.strong_count(),
    0,
    "a scoped guard must drop its cache synchronously, not in TLS teardown"
  );
}

#[test]
fn top_level_guard_keeps_driver_cache_for_reuse() {
  let (driver, _wake) = PlatPlatform::new_driver(&DriverCfg::new()).expect("driver");
  let weak = Rc::downgrade(&driver);
  let guard = DriverGuard::enter(Rc::clone(&driver), None);
  drop(current_net_core());
  drop(driver);
  drop(guard);
  assert_eq!(
    weak.strong_count(),
    1,
    "a top-level guard keeps the cache so block_on can reuse it"
  );
  let driver = weak.upgrade().expect("driver kept alive by the cache");
  release_driver_cache(&driver);
  assert_eq!(
    weak.strong_count(),
    1,
    "the explicit release handle is still alive inside this call"
  );
  drop(driver);
  assert_eq!(
    weak.strong_count(),
    0,
    "an explicit release drops the cached driver"
  );
}

#[cfg(feature = "net")]
#[test]
fn hio_accessors_use_the_shared_base_caches() {
  let (driver, _wake) = PlatPlatform::new_driver(&DriverCfg::new()).expect("driver");
  let weak = Rc::downgrade(&driver);
  let guard = DriverGuard::enter(Rc::clone(&driver), None);

  let core = current_net_core();
  let base = hio_net::try_current_net_core::<PlatDriver>().expect("base net core");
  assert!(Rc::ptr_eq(core.pool_rc(), base.pool_rc()));

  #[cfg(feature = "dns")]
  let resolver = current_resolver();
  #[cfg(feature = "dns")]
  {
    let base_resolver = hio_dns::try_current_resolver::<PlatDriver>().expect("base resolver");
    assert!(Rc::ptr_eq(resolver.core().pool_rc(), core.pool_rc()));
    assert!(Rc::ptr_eq(
      resolver.core().pool_rc(),
      base_resolver.core().pool_rc()
    ));
    drop(base_resolver);
    drop(resolver);
  }

  drop(base);
  drop(core);
  release_driver_cache(&driver);
  drop(guard);
  drop(driver);
  assert_eq!(
    weak.strong_count(),
    0,
    "the shared base caches are released with the runtime cache"
  );
}
