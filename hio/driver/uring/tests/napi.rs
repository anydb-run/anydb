#![cfg(all(target_os = "linux", feature = "net"))]
#![cfg(not(miri))]

//! Opt-in `IORING_REGISTER_NAPI` lifecycle.
//!
//! Registration must succeed explicitly when NAPI busy polling is requested on
//! Linux io_uring hosts, keeping `driver.cap().napi` and `net_busy_poll_us`
//! consistent across construction and idempotent registration.

use std::{thread, time::Duration};

use hio_trait::{DriverCfg, IoDriver};
use hio_uring::UringDriver;

/// A requested NAPI registration is attempted strictly at construction and
/// activates both `cfg.napi` and `cap().napi`.
#[test]
fn a_construction_request_reports_the_effective_napi_flag() {
  let cfg = DriverCfg::new().with_napi(true).with_net_busy_poll_us(20);
  let (driver, _wake) =
    UringDriver::new(&cfg).expect("UringDriver must enable NAPI when requested");
  let cfg = driver.cfg();
  assert!(cfg.napi, "strict NAPI construction must keep cfg.napi=true");
  assert!(
    driver.cap().napi,
    "strict NAPI construction must report cap.napi=true"
  );
  assert_eq!(
    cfg.net_busy_poll_us, 20,
    "active NAPI registration must keep requested busy poll budget"
  );
}

#[test]
fn napi_registration_is_opt_in_and_idempotent() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("default UringDriver");
  assert!(
    !driver.cap().napi,
    "NAPI must remain opt-in at construction"
  );
  assert_eq!(driver.cfg().net_busy_poll_us, 0);

  let enabled = driver
    .register_napi(50)
    .expect("IORING_REGISTER_NAPI must not fail on capable Linux");
  assert!(
    enabled,
    "IORING_REGISTER_NAPI must enable busy polling instead of silent Ok(false)"
  );
  assert!(driver.cap().napi);
  assert!(driver.cfg().napi);
  assert_eq!(driver.cfg().net_busy_poll_us, 50);

  // A second request keeps the existing registration instead of stacking
  // another one, and the drop of the driver unregisters it.
  assert!(driver.register_napi(50).expect("second registration"));
  assert_eq!(driver.cfg().net_busy_poll_us, 50);

  thread::sleep(Duration::from_millis(1));
  drop(driver);
}
