//! Poll operations with each suite's own deadline and wait slice.

use std::{future::Future, time::Instant};

use hio_test_support::block_on_steps;
use hio_trait::IoDriver;

use super::{OP_TIMEOUT, UringDriver, WAIT_SLICE};

/// Runs the kernel between polls, preserving the test's wall-clock deadline.
pub fn block_on<F: Future>(driver: &UringDriver, fut: F) -> F::Output {
  let deadline = Instant::now() + OP_TIMEOUT;
  block_on_steps(fut, || {
    assert!(Instant::now() < deadline, "operation did not complete");
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
  })
}
