//! `AFTER` row and statement helpers shared by the dispatch and transition tests.

use anydb_base::ColId;
use anydb_trigger::{Error, Event, ReplRole, RowImage, Timing, TransitionCapture};

use crate::support::{Fixture, TestError, block_on};

impl Fixture {
  pub fn after_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    target_col_li: &[ColId],
    capture: Option<&TransitionCapture>,
  ) -> Result<(), Error<TestError>> {
    block_on(Box::pin(self.runner(ReplRole::Origin).after_row(
      event,
      old,
      new,
      target_col_li,
      capture,
    )))
  }

  pub fn fire_statement(
    &mut self,
    timing: Timing,
    event: Event,
    changed_col_li: &[ColId],
    capture: Option<&TransitionCapture>,
  ) -> Result<(), Error<TestError>> {
    block_on(Box::pin(self.runner(ReplRole::Origin).fire_statement(
      timing,
      event,
      changed_col_li,
      capture,
    )))
  }
}
