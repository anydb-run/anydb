//! Shared tenant-plane bootstrap and assertion helpers for S3 gateway tests.

use core::{
  fmt::Debug,
  hint::{black_box, spin_loop},
};

use anydb_mock_kv::MemKvStore;
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;

pub fn ok_or_fail<T, E: Debug>(res: Result<T, E>, msg: &str) -> T {
  match res {
    Ok(val) => val,
    Err(err) => {
      assert!(black_box(false), "{msg}: {err:?}");
      loop {
        spin_loop();
      }
    }
  }
}

pub async fn init_plane(kv: MemKvStore) -> TenantPlane<MemKvStore> {
  let plane = ok_or_fail(TenantPlane::new(kv), "tenant plane");
  ok_or_fail(
    plane.bootstrap_root(EngineMask::ALL).await,
    "bootstrap root",
  );
  plane
}
