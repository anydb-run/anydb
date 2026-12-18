// Pre-executed scalar and membership subqueries.
/// One pre-bound subquery executed before the enclosing plan emits rows.
pub struct SubqueryPlan<B: KvClient = TiKvClient> {
  /// Evaluation kind.
  pub kind: SubqueryKind,
  /// Left operands of an `IN` / row-`IN` test.
  pub left_li: Vec<ScalarExpr>,
  /// Element type collected by an `ARRAY(SELECT ...)` subquery.
  pub elem_ty: SqlType,
  /// Subquery plan.
  pub child: Box<PhysExec<B>>,
  /// Index into [`SlotValue::subquery_li`], the plan identifier.
  pub index: usize,
}

/// Publishes scalar subquery results into the cell shared by every bound
/// expression, then streams the wrapped plan unchanged.
pub struct SubqueryExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  plan_li: Vec<SubqueryPlan<B>>,
  subquery: SubqueryCell,
  initialized: bool,
}

impl<B: KvClient> SubqueryExec<B> {
  /// Creates the operator.
  pub fn new(
    input: Box<PhysExec<B>>,
    plan_li: Vec<SubqueryPlan<B>>,
    subquery: SubqueryCell,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      input,
      plan_li,
      subquery,
      initialized: false,
    }
  }

  /// Restarts the input and every pre-executed subquery plan.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    for plan in &mut self.plan_li {
      plan.child.reset()?;
    }
    self.subquery.borrow_mut().clear();
    self.initialized = false;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialized = true;
      // Scalar and EXISTS results are published before any `IN` comparison so
      // `(SELECT expr) IN (SELECT ...)` sees the already-evaluated left value.
      // Update the shared cell in place per slot so nested `SubqueryExec` nodes
      // sharing `self.subquery` do not have their populated slots overwritten.
      for in_pass in [false, true] {
        for plan in &mut self.plan_li {
          let is_probe = matches!(
            plan.kind,
            SubqueryKind::In | SubqueryKind::Quantified { .. }
          );
          if is_probe != in_pass {
            continue;
          }
          ctx.checkpoint().await?;
          let value = match plan.kind {
            SubqueryKind::Scalar => {
              let row_li = collect_bounded_async(&mut plan.child, ctx, 2).await?;
              if row_li.len() > 1 {
                return Err(Error::CardinalityViolation(
                  "more than one row returned by a subquery used as an expression",
                ));
              }
              row_li
                .first()
                .and_then(|row| row.first())
                .cloned()
                .unwrap_or(OwnedDatum::Null)
            }
            SubqueryKind::Exists => {
              let row_li = collect_bounded_async(&mut plan.child, ctx, 1).await?;
              OwnedDatum::Bool(!row_li.is_empty())
            }
            SubqueryKind::In => match plan.left_li.first() {
              // A correlated `IN` operand depends on the outer row, which this
              // pre-pass cannot see; it stays `NULL` instead of guessing.
              Some(left) => {
                let left_value = left.eval_in(&[], ctx)?;
                in_probe_async(&left_value, &mut plan.child, ctx).await?
              }
              None => OwnedDatum::Null,
            },
            SubqueryKind::RowIn => {
              row_in_probe_async(&plan.left_li, &[], &mut plan.child, ctx).await?
            }
            SubqueryKind::Array => {
              // The array payload is the one shape that must materialize;
              // charge every row so an oversized set fails fast.
              let row_li = collect_work_mem_async(&mut plan.child, ctx, ctx.work_mem).await?;
              array_value(plan.elem_ty, &row_li, ctx)?
            }
            SubqueryKind::Quantified { op_code, all } => match plan.left_li.first() {
              Some(left) => {
                let left_value = left.eval_in(&[], ctx)?;
                quantified_probe_async(
                  &left_value,
                  op_code,
                  all,
                  plan.elem_ty,
                  &mut plan.child,
                  ctx,
                )
                .await?
              }
              None => OwnedDatum::Null,
            },
          };
          let mut shared = self.subquery.borrow_mut();
          if shared.len() <= plan.index {
            shared.resize(plan.index.saturating_add(1), OwnedDatum::Null);
          }
          if let Some(slot) = shared.get_mut(plan.index) {
            *slot = value;
          }
        }
      }
    }
    // Same type-recursive hand-off as every parent-child pull.
    Box::pin(self.input.next_chunk(ctx)).await
  }
}

impl<B: KvClient> ExecutorMeta for SubqueryExec<B> {
  fn name(&self) -> &'static str {
    "Subquery"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
