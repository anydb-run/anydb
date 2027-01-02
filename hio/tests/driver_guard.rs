//! Thread-local driver cache ownership across runtime and scoped worker lifetimes.

#![cfg(all(feature = "net", not(miri)))]

use std::rc::Rc;

#[cfg(feature = "dns")]
use hio::rt::current_resolver;
use hio::{
  Runtime,
  rt::{PlatDriver, current_net_core, try_current_driver},
};
#[cfg(feature = "dns")]
use hio_dns::try_current_resolver;
use hio_net::try_current_net_core;

#[cfg(feature = "mesh")]
#[test]
fn scoped_worker_releases_driver_cache_on_exit() {
  use hio::rt::run_each_unpinned_with;

  run_each_unpinned_with(
    1,
    |_idx, _cpu, builder| builder,
    |ctx| async move {
      let core = current_net_core();
      let base = try_current_net_core::<PlatDriver>().expect("base net core");
      assert!(Rc::ptr_eq(core.pool_rc(), base.pool_rc()));
      assert!(
        Rc::ptr_eq(
          ctx.driver(),
          &try_current_driver().expect("active scoped driver")
        ),
        "worker closure observes the scoped driver"
      );
    },
  )
  .expect("run_each_unpinned_with");
  assert!(
    try_current_driver().is_none(),
    "scoped worker must not leak driver context onto caller thread"
  );
  assert!(
    try_current_net_core::<PlatDriver>().is_none(),
    "scoped worker must not leak net core cache onto caller thread"
  );
}

#[test]
fn runtime_keeps_driver_cache_for_reuse_and_releases_on_drop() {
  let rt = Runtime::new().expect("runtime");
  let weak = Rc::downgrade(rt.driver());
  let first_pool = rt.block_on(async { Rc::clone(current_net_core().pool_rc()) });
  assert!(
    weak.strong_count() > 2,
    "runtime, io_ctx, and reusable thread-local cache retain references between block_on calls"
  );
  let second_pool = rt.block_on(async { Rc::clone(current_net_core().pool_rc()) });
  assert!(
    Rc::ptr_eq(&first_pool, &second_pool),
    "sequential block_on calls reuse the cached net core pool"
  );
  drop((first_pool, second_pool));
  drop(rt);
  assert_eq!(
    weak.strong_count(),
    0,
    "dropping Runtime releases the cached driver synchronously"
  );
}

#[test]
fn hio_accessors_use_the_shared_base_caches() {
  let rt = Runtime::new().expect("runtime");
  let weak = Rc::downgrade(rt.driver());

  rt.block_on(async {
    let core = current_net_core();
    let base = try_current_net_core::<PlatDriver>().expect("base net core");
    assert!(Rc::ptr_eq(core.pool_rc(), base.pool_rc()));

    #[cfg(feature = "dns")]
    {
      let resolver = current_resolver();
      let base_resolver = try_current_resolver::<PlatDriver>().expect("base resolver");
      assert!(Rc::ptr_eq(resolver.core().pool_rc(), core.pool_rc()));
      assert!(Rc::ptr_eq(
        resolver.core().pool_rc(),
        base_resolver.core().pool_rc()
      ));
    }
  });

  drop(rt);
  assert_eq!(
    weak.strong_count(),
    0,
    "the shared base caches are released with the runtime"
  );
}
