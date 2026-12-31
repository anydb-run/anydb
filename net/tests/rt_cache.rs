//! Shared network-core cache used by the network crate runtime helpers.

use core::any::Any;
use std::{io, rc::Rc};

use anydb_net::IdleConnPool;
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, NetResult};
use hio_exec::swap_current_driver;
#[cfg(target_os = "linux")]
use hio_linux::{LinuxDriver as PlatDriver, LinuxPlatform as PlatPlatform};
#[cfg(target_os = "macos")]
use hio_mac::{MacDriver as PlatDriver, MacPlatform as PlatPlatform};
use hio_net::{release_active_net_core, try_current_net_core};
use hio_trait::{DriverCfg, Platform};
#[cfg(target_os = "windows")]
use hio_win::{WinDriver as PlatDriver, WinPlatform as PlatPlatform};

struct StubSession {
  idle_timeout_ms: u64,
}

impl IdleSessionSpi for StubSession {
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }
}

#[test]
fn rt_helper_uses_shared_base_cache() {
  let (driver, _wake) = PlatPlatform::new_driver(&DriverCfg::new()).expect("platform driver");
  let weak = Rc::downgrade(&driver);
  let prev = swap_current_driver(Some(Rc::clone(&driver) as Rc<dyn Any>));

  let core = try_current_net_core::<PlatDriver>().expect("net core");
  let base_core = try_current_net_core::<PlatDriver>().expect("base net core");
  assert!(Rc::ptr_eq(core.pool_rc(), base_core.pool_rc()));

  drop((core, base_core));
  release_active_net_core(&driver);
  let _ = swap_current_driver(prev);
  drop(driver);
  assert_eq!(weak.strong_count(), 0);
}

#[hio::test]
async fn idle_pool_builds_on_shared_base_cache() -> io::Result<()> {
  let core = hio::current_net_core();
  let base_core = try_current_net_core::<PlatDriver>().expect("base net core");
  assert!(Rc::ptr_eq(core.pool_rc(), base_core.pool_rc()));
  let pool = IdleConnPool::<StubSession>::new(4).map_err(io::Error::other)?;
  assert!(pool.is_empty());
  Ok(())
}
