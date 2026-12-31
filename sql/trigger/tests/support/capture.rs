//! Transition capture helper used only by the transition and spill tests.

use anydb_trigger::{Error, ReplRole, RowImage, TransitionCapture};

use crate::support::{Fixture, TestError, block_on};

impl Fixture {
  pub fn capture_row(
    &mut self,
    capture: &mut TransitionCapture,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), Error<TestError>> {
    block_on(Box::pin(
      self.runner(ReplRole::Origin).capture_row(capture, old, new),
    ))
  }
}
