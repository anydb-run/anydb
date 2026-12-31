//! `BEFORE` row helper shared by the dispatch and rewrite tests.

use anydb_base::ColId;
use anydb_trigger::{Action, Error, Event, ReplRole, RowImage};

use crate::support::{Fixture, TestError, block_on};

impl Fixture {
  pub fn before_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: RowImage,
    changed_col_li: &[ColId],
  ) -> Result<Action, Error<TestError>> {
    block_on(Box::pin(self.runner(ReplRole::Origin).before_row(
      event,
      old,
      new,
      changed_col_li,
    )))
  }
}
