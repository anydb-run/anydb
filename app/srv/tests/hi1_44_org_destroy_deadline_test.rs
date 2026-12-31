//! Regression tests for `HI1_44`: tenant-retire recovery deadlines stay in the
//! monotonic runtime clock domain and saturate instead of wrapping.
#![cfg(feature = "role-sql")]

use anydb_spi_type::DeadlineMs;
use anydb_srv::server::pg::{
  ORG_DESTROY_RESUME_PASS_TIMEOUT_MS, deadline_after_ms, recovery_deadline,
};
use hio::Runtime;
use hio_exec::try_now_ms;

#[test]
fn deadline_after_ms_saturates() {
  assert_eq!(deadline_after_ms(100, 25), DeadlineMs::new(125));
  assert_eq!(
    deadline_after_ms(u64::MAX - 3, 10),
    DeadlineMs::new(u64::MAX)
  );
}

#[test]
fn recovery_deadline_uses_monotonic_clock_domain() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let before = try_now_ms().expect("monotonic clock");
    let deadline = recovery_deadline().expect("monotonic deadline");
    let after = try_now_ms().expect("monotonic clock");
    assert!(
      deadline.get() >= before.saturating_add(ORG_DESTROY_RESUME_PASS_TIMEOUT_MS),
      "deadline must be anchored in the monotonic runtime domain"
    );
    assert!(
      deadline.get() <= after.saturating_add(ORG_DESTROY_RESUME_PASS_TIMEOUT_MS),
      "deadline must not drift beyond the bounded pass timeout"
    );
  }));
}
