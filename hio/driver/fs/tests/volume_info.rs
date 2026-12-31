//! Coverage of the asynchronous volume-info wrapper over the bulk directory
//! driver contract.

use std::future::Future;

use hio_fs::{create_dir_all, volume_info};
use hio_mock::MockDriver;
use hio_test_support::block_on_steps;
use hio_trait::{DriverCfg, VolumeInfo};

/// Drives `fut` to completion by polling it between mock loop steps.
fn block_on_mock<F: Future>(driver: &MockDriver, fut: F) -> F::Output {
  block_on_steps(fut, || {
    let _ = driver.tick();
  })
}

#[test]
fn volume_info_forwards_to_the_bulk_directory_driver() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("create the mock driver");
  block_on_mock(&driver, create_dir_all(&*driver, "/w")).expect("create the mock root");
  let expected = VolumeInfo {
    case_insensitive: true,
    block_size: 4096,
    total_byte: 1024 * 1024 * 1024,
    avail_byte: 512 * 1024 * 1024,
  };
  driver.set_volume_info(expected);

  let info = block_on_mock(&driver, volume_info(&*driver, "/w")).expect("query volume info");
  assert_eq!(
    info, expected,
    "the wrapper must return the driver's volume"
  );
}
