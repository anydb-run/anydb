//! Shared mock driver fixture.

use std::future::Future;

use hio_mock::MockDriver;

/// Drives `fut` to completion by polling it between mock loop steps.
pub fn block_on_mock<F: Future>(driver: &MockDriver, fut: F) -> F::Output {
  hio_test_support::block_on_steps(fut, || {
    let _ = driver.tick();
  })
}
