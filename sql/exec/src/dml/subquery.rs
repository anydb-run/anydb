use crate::{
  eval::{OuterRowCell, SubqueryCell},
  operator::{CorrelatedSubqueryPlan, eval_correlated_plan_li},
};

/// Correlated subqueries re-evaluated against each locked data-modification
/// row.
///
/// A DML clause may reference the target row through a subquery, for example
/// `UPDATE t SET s = (SELECT max(x) FROM other WHERE other.k = t.k)`. The
/// target columns are bound as depth-1 `OuterRef`s, so the subqueries must run
/// per row against the freshly locked row rather than once before the
/// statement.
pub struct DmlCorrelatedSubquery<B: KvClient = TiKvClient> {
  /// Plans evaluated for every outer row.
  plan_li: Vec<CorrelatedSubqueryPlan<B>>,
  /// Enclosing-row stack read by inner [`crate::eval::Slot::OuterRef`] slots.
  outer: OuterRowCell,
  /// Shared results read by [`crate::eval::Slot::Subquery`] slots.
  subquery_shared: SubqueryCell,
}

impl<B: KvClient> DmlCorrelatedSubquery<B> {
  /// Builds the per-row correlated plan set.
  pub fn new(
    plan_li: Vec<CorrelatedSubqueryPlan<B>>,
    outer: OuterRowCell,
    subquery_shared: SubqueryCell,
  ) -> Self {
    Self {
      plan_li,
      outer,
      subquery_shared,
    }
  }

  /// Shared cell the per-row results are published into.
  ///
  /// A leaf builder that compiles its own DML expressions against subquery
  /// slots reuses this cell so the executor's refresh and those expressions
  /// agree.
  #[inline]
  pub const fn subquery_shared(&self) -> &SubqueryCell {
    &self.subquery_shared
  }

  /// Runs every correlated plan against `row` and publishes the results.
  pub(crate) async fn refresh<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    row: &[OwnedDatum],
  ) -> Result<()> {
    eval_correlated_plan_li(
      &mut self.plan_li,
      &self.outer,
      None,
      &self.subquery_shared,
      row,
      ctx,
    )
    .await
  }
}
