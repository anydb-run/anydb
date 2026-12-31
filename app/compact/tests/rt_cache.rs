//! Shared network-core cache across the compaction runtime and the hio facade.

use std::rc::Rc;

use anydb_compact::CompactRuntime;
use hio_exec::try_current_driver;
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::try_current_net_core;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

#[test]
fn compact_runtime_shares_base_cache_and_releases_on_drop() {
  let runtime = CompactRuntime::new().expect("compact runtime");
  let (weak, shares_base) = runtime.block_on(async {
    let driver = try_current_driver::<PlatDriver>().expect("active compact driver");
    let weak = Rc::downgrade(&driver);
    drop(driver);
    let core = hio::current_net_core();
    let base = try_current_net_core::<PlatDriver>().expect("base net core");
    (weak, Rc::ptr_eq(core.pool_rc(), base.pool_rc()))
  });
  assert!(
    shares_base,
    "compact runtime must use the shared net core cache"
  );
  drop(runtime);
  assert_eq!(
    weak.strong_count(),
    0,
    "dropping the runtime must release the cached net core"
  );
}
