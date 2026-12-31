//! Row dispatch helpers used only by the dispatch tests.

use anydb_base::ColId;
use anydb_trigger::{Action, Error, Event, ReplRole, RowImage};

use crate::support::{Fixture, TestError, block_on};

impl Fixture {
  pub fn before_row_as(
    &mut self,
    role: ReplRole,
    event: Event,
    old: Option<&RowImage>,
    new: RowImage,
    changed_col_li: &[ColId],
  ) -> Result<Action, Error<TestError>> {
    block_on(Box::pin(self.runner(role).before_row(
      event,
      old,
      new,
      changed_col_li,
    )))
  }

  pub fn before_delete(&mut self, old: &RowImage) -> Result<Action, Error<TestError>> {
    block_on(Box::pin(self.runner(ReplRole::Origin).before_delete(old)))
  }

  pub fn instead_of_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: Option<RowImage>,
  ) -> Result<Action, Error<TestError>> {
    block_on(Box::pin(
      self
        .runner(ReplRole::Origin)
        .instead_of_row(event, old, new),
    ))
  }
}
