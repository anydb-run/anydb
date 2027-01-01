//! `PlanIr` pool builders and range helpers.

use core::ops::Range;

use anydb_base::ColId;
use anydb_expr::ExprId;

use super::*;
use crate::{Error, Result};

impl PlanIr {
  /// Stores one side-table position, growing the index to fit `id`.
  fn set_side_index(slot_li: &mut Vec<Option<u32>>, id: PlanId, slot: Option<u32>) {
    let len = id.index() + 1;
    if slot_li.len() < len {
      slot_li.resize(len, None);
    }
    slot_li[id.index()] = slot;
  }

  /// Records that `setop` is the `UNION` of recursive CTE `reference`.
  pub fn mark_recursive_cte(&mut self, setop: PlanId, reference: PlanId) {
    let _ = self.try_mark_recursive_cte(setop, reference);
  }

  /// Records that `setop` is the `UNION` of recursive CTE `reference`, failing on overflow.
  pub fn try_mark_recursive_cte(&mut self, setop: PlanId, reference: PlanId) -> Result<()> {
    if self.recursive_cte_li.contains(&(setop, reference)) {
      return Ok(());
    }
    let slot = u32::try_from(self.recursive_cte_li.len())
      .map_err(|_| Error::Internal("recursive CTE count exceeds u32"))?;
    self.recursive_cte_li.push((setop, reference));
    if self
      .recursive_cte_index
      .get(setop.index())
      .is_none_or(Option::is_none)
    {
      Self::set_side_index(&mut self.recursive_cte_index, setop, Some(slot));
    }
    Ok(())
  }

  /// Appends one non-recursive CTE definition and returns its table index.
  pub fn push_cte_plan(&mut self, plan: CtePlan) -> Result<u32> {
    let id = u32::try_from(self.cte_li.len())
      .map_err(|_| Error::Internal("CTE plan count exceeds u32"))?;
    self.cte_li.push(plan);
    Ok(id)
  }

  /// Records one hierarchical plan on its carrier node.
  pub fn push_hierarchy(&mut self, carrier: PlanId, plan: HierarchyPlan) {
    let _ = self.try_push_hierarchy(carrier, plan);
  }

  /// Records one hierarchical plan on its carrier node, failing on overflow.
  pub fn try_push_hierarchy(&mut self, carrier: PlanId, plan: HierarchyPlan) -> Result<()> {
    let slot = u32::try_from(self.hierarchy_li.len())
      .map_err(|_| Error::Internal("hierarchy plan count exceeds u32"))?;
    self.hierarchy_li.push((carrier, plan));
    if self
      .hierarchy_index
      .get(carrier.index())
      .is_none_or(Option::is_none)
    {
      Self::set_side_index(&mut self.hierarchy_index, carrier, Some(slot));
    }
    Ok(())
  }

  /// Records one sequence projection on its carrier node.
  pub fn push_sequence(&mut self, carrier: PlanId, plan: SequencePlan) {
    let _ = self.try_push_sequence(carrier, plan);
  }

  /// Records one sequence projection on its carrier node, failing on overflow.
  pub fn try_push_sequence(&mut self, carrier: PlanId, plan: SequencePlan) -> Result<()> {
    let slot = u32::try_from(self.sequence_li.len())
      .map_err(|_| Error::Internal("sequence plan count exceeds u32"))?;
    self.sequence_li.push((carrier, plan));
    if self
      .sequence_index
      .get(carrier.index())
      .is_none_or(Option::is_none)
    {
      Self::set_side_index(&mut self.sequence_index, carrier, Some(slot));
    }
    Ok(())
  }

  /// Records one multi-index `OR` union plan on its carrier scan node.
  pub fn push_index_merge(&mut self, carrier: PlanId, plan: IndexMergePlan) {
    let _ = self.try_push_index_merge(carrier, plan);
  }

  /// Records one multi-index `OR` union plan on its carrier scan node, failing on overflow.
  pub fn try_push_index_merge(&mut self, carrier: PlanId, plan: IndexMergePlan) -> Result<()> {
    let slot = u32::try_from(self.index_merge_li.len())
      .map_err(|_| Error::Internal("index merge plan count exceeds u32"))?;
    self.index_merge_li.push((carrier, plan));
    Self::set_side_index(&mut self.index_merge_index, carrier, Some(slot));
    Ok(())
  }

  /// Records one HNSW ANN plan on its carrier index scan node.
  pub fn push_hnsw_ann(&mut self, carrier: PlanId, plan: HnswAnnPlan) {
    let _ = self.try_push_hnsw_ann(carrier, plan);
  }

  /// Records one HNSW ANN plan on its carrier index scan node, failing on overflow.
  pub fn try_push_hnsw_ann(&mut self, carrier: PlanId, plan: HnswAnnPlan) -> Result<()> {
    let slot = u32::try_from(self.hnsw_li.len())
      .map_err(|_| Error::Internal("HNSW plan count exceeds u32"))?;
    self.hnsw_li.push((carrier, plan));
    Self::set_side_index(&mut self.hnsw_index, carrier, Some(slot));
    Ok(())
  }

  /// Records one `TABLESAMPLE` plan on its carrier scan node.
  pub fn push_sample(&mut self, carrier: PlanId, plan: TableSamplePlan) {
    let _ = self.try_push_sample(carrier, plan);
  }

  /// Records one `TABLESAMPLE` plan on its carrier scan node, failing on overflow.
  pub fn try_push_sample(&mut self, carrier: PlanId, plan: TableSamplePlan) -> Result<()> {
    let slot = u32::try_from(self.sample_li.len())
      .map_err(|_| Error::Internal("TABLESAMPLE plan count exceeds u32"))?;
    self.sample_li.push((carrier, plan));
    Self::set_side_index(&mut self.sample_index, carrier, Some(slot));
    Ok(())
  }

  /// Records the sequence pseudocolumns of one DML node.
  pub fn push_dml_sequence(&mut self, node: PlanId, plan: DmlSequencePlan) {
    let _ = self.try_push_dml_sequence(node, plan);
  }

  /// Records the sequence pseudocolumns of one DML node, failing on overflow.
  pub fn try_push_dml_sequence(&mut self, node: PlanId, plan: DmlSequencePlan) -> Result<()> {
    let slot = u32::try_from(self.dml_sequence_li.len())
      .map_err(|_| Error::Internal("DML sequence plan count exceeds u32"))?;
    self.dml_sequence_li.push((node, plan));
    if self
      .dml_sequence_index
      .get(node.index())
      .is_none_or(Option::is_none)
    {
      Self::set_side_index(&mut self.dml_sequence_index, node, Some(slot));
    }
    Ok(())
  }

  /// Records the post-update `DELETE WHERE` predicate of one `MERGE` arm.
  pub fn push_merge_delete_where(&mut self, node: PlanId, when_index: u32, expr: ExprId) {
    let _ = self.try_push_merge_delete_where(node, when_index, expr);
  }

  /// Records the post-update `DELETE WHERE` predicate of one `MERGE` arm, failing on overflow.
  pub fn try_push_merge_delete_where(
    &mut self,
    node: PlanId,
    when_index: u32,
    expr: ExprId,
  ) -> Result<()> {
    let prev = self
      .merge_delete_where_index
      .get(node.index())
      .copied()
      .flatten();
    let slot = u32::try_from(self.merge_delete_where_li.len())
      .map_err(|_| Error::Internal("MERGE DELETE WHERE count exceeds u32"))?;
    self.merge_delete_where_li.push((node, when_index, expr));
    self.merge_delete_where_chain_li.push(prev);
    Self::set_side_index(&mut self.merge_delete_where_index, node, Some(slot));
    Ok(())
  }

  /// Records the `ROWNUM` row limit of one `UPDATE` or `DELETE`.
  pub fn push_dml_rownum_limit(&mut self, node: PlanId, limit: u64) {
    let _ = self.try_push_dml_rownum_limit(node, limit);
  }

  /// Records the `ROWNUM` row limit of one `UPDATE` or `DELETE`, failing on overflow.
  pub fn try_push_dml_rownum_limit(&mut self, node: PlanId, limit: u64) -> Result<()> {
    let slot = u32::try_from(self.dml_rownum_limit_li.len())
      .map_err(|_| Error::Internal("DML ROWNUM limit count exceeds u32"))?;
    self.dml_rownum_limit_li.push((node, limit));
    if self
      .dml_rownum_limit_index
      .get(node.index())
      .is_none_or(Option::is_none)
    {
      Self::set_side_index(&mut self.dml_rownum_limit_index, node, Some(slot));
    }
    Ok(())
  }

  /// Records one row-locking request.
  pub fn push_lock(&mut self, lock: LockSpec) {
    if !self.lock_li.contains(&lock) {
      self.lock_li.push(lock);
    }
  }

  /// Records that `id` carries a row-security `USING` predicate in its filter.
  pub fn mark_rls_scan(&mut self, id: PlanId) {
    if !self.rls_scan_li.contains(&id) {
      self.rls_scan_li.push(id);
    }
    let len = id.index() + 1;
    if self.rls_scan_flag.len() < len {
      self.rls_scan_flag.resize(len, false);
    }
    self.rls_scan_flag[id.index()] = true;
  }

  /// Appends one plan node.
  pub fn push_node(&mut self, node: PlanNode) -> Result<PlanId> {
    let id = PlanId(
      u32::try_from(self.node_li.len())
        .map_err(|_| Error::Internal("plan node count exceeds u32"))?,
    );
    self.node_li.push(node);
    Ok(id)
  }

  /// Appends one expression node and its type.
  pub fn push_expr(&mut self, node: ExprNode, ty: ExprTy) -> Result<ExprId> {
    let id = ExprId(
      u32::try_from(self.expr_node_li.len())
        .map_err(|_| Error::Internal("expression count exceeds u32"))?,
    );
    self.expr_node_li.push(node);
    self.expr_ty_li.push(ty);
    self.func_name_index.push(None);
    self.expr_set_returning_li.push(false);
    Ok(id)
  }

  /// Marks a function call as set-returning so projection spreads its result.
  pub fn mark_set_returning(&mut self, expr: ExprId) -> Result<()> {
    let slot = self
      .expr_set_returning_li
      .get_mut(expr.index())
      .ok_or(Error::Internal("function expression vanished"))?;
    *slot = true;
    Ok(())
  }

  /// Records the canonical `pg_catalog` name of a function call.
  pub fn set_func_name(&mut self, expr: ExprId, name: &str) -> Result<()> {
    let name_id = u32::try_from(self.func_name_li.len())
      .map_err(|_| Error::Internal("function name count exceeds u32"))?;
    self.func_name_li.push(Name::from(name));
    let slot = self
      .func_name_index
      .get_mut(expr.index())
      .ok_or(Error::Internal("function expression vanished"))?;
    *slot = Some(name_id);
    Ok(())
  }

  /// Appends one runtime-resolved leaf.
  pub fn push_slot(&mut self, slot: Slot) -> Result<u32> {
    let id =
      u32::try_from(self.slot_li.len()).map_err(|_| Error::Internal("slot count exceeds u32"))?;
    self.slot_li.push(slot);
    Ok(id)
  }

  /// Appends one name.
  pub fn push_name(&mut self, text: &str) -> Result<u32> {
    let id =
      u32::try_from(self.name_li.len()).map_err(|_| Error::Internal("name count exceeds u32"))?;
    self.name_li.push(Name::from(text));
    Ok(id)
  }

  /// Appends one explicit expression reference.
  pub fn push_expr_ref(&mut self, expr: ExprId) -> Result<u32> {
    let id = u32::try_from(self.expr_ref_li.len())
      .map_err(|_| Error::Internal("expression reference count exceeds u32"))?;
    self.expr_ref_li.push(expr);
    Ok(id)
  }

  /// Appends one function-call argument expression.
  ///
  /// `ExprNode::FuncCall::arg_li` indexes this pool, not [`PlanIr::expr_ref_li`].
  pub fn push_expr_arg(&mut self, expr: ExprId) -> Result<u32> {
    let id = u32::try_from(self.expr_arg_li.len())
      .map_err(|_| Error::Internal("function argument count exceeds u32"))?;
    self.expr_arg_li.push(expr);
    Ok(id)
  }

  /// Appends one plan reference.
  pub fn push_plan_ref(&mut self, plan: PlanId) -> Result<u32> {
    let id = u32::try_from(self.plan_ref_li.len())
      .map_err(|_| Error::Internal("plan reference count exceeds u32"))?;
    self.plan_ref_li.push(plan);
    Ok(id)
  }

  /// Appends one column reference.
  pub fn push_col_ref(&mut self, col: ColId) -> Result<u32> {
    let id = u32::try_from(self.col_ref_li.len())
      .map_err(|_| Error::Internal("column reference count exceeds u32"))?;
    self.col_ref_li.push(col);
    Ok(id)
  }

  /// Appends one projection item.
  pub fn push_project_item(&mut self, item: ProjectItem) -> Result<u32> {
    let id = u32::try_from(self.project_item_li.len())
      .map_err(|_| Error::Internal("project item count exceeds u32"))?;
    self.project_item_li.push(item);
    Ok(id)
  }

  /// Appends one sort key.
  pub fn push_sort_key(&mut self, key: SortKey) -> Result<u32> {
    let id = u32::try_from(self.sort_key_li.len())
      .map_err(|_| Error::Internal("sort key count exceeds u32"))?;
    self.sort_key_li.push(key);
    Ok(id)
  }

  /// Appends one aggregate item and returns its index.
  pub fn push_agg_item(&mut self, item: AggItem) -> Result<u32> {
    let id = u32::try_from(self.agg_item_li.len())
      .map_err(|_| Error::Internal("aggregate count exceeds u32"))?;
    self.agg_item_li.push(item);
    Ok(id)
  }

  /// Appends one aggregate reference.
  pub fn push_agg_ref(&mut self, index: u32) -> Result<u32> {
    let id = u32::try_from(self.agg_ref_li.len())
      .map_err(|_| Error::Internal("aggregate reference count exceeds u32"))?;
    self.agg_ref_li.push(index);
    Ok(id)
  }

  /// Appends one window item and returns its index.
  pub fn push_window_item(&mut self, item: WindowItem) -> Result<u32> {
    let id = u32::try_from(self.window_item_li.len())
      .map_err(|_| Error::Internal("window item count exceeds u32"))?;
    self.window_item_li.push(item);
    Ok(id)
  }

  /// Appends one window reference.
  pub fn push_window_ref(&mut self, index: u32) -> Result<u32> {
    let id = u32::try_from(self.window_ref_li.len())
      .map_err(|_| Error::Internal("window reference count exceeds u32"))?;
    self.window_ref_li.push(index);
    Ok(id)
  }

  /// Appends one assignment.
  pub fn push_assignment(&mut self, assignment: Assignment) -> Result<u32> {
    let id = u32::try_from(self.assignment_li.len())
      .map_err(|_| Error::Internal("assignment count exceeds u32"))?;
    self.assignment_li.push(assignment);
    Ok(id)
  }

  /// Appends one `MERGE` clause.
  pub fn push_merge_when(&mut self, when: MergeWhenPlan) -> Result<u32> {
    let id = u32::try_from(self.merge_when_li.len())
      .map_err(|_| Error::Internal("MERGE clause count exceeds u32"))?;
    self.merge_when_li.push(when);
    Ok(id)
  }

  /// Appends one output column.
  pub fn push_output(&mut self, col: OutputCol) {
    self.output_li.push(col);
  }

  /// Appends one pinned source, skipping an identical entry.
  pub fn push_source(&mut self, source: SourceRef) {
    if !self.source_li.contains(&source) {
      self.source_li.push(source);
    }
  }

  /// Marks the current length of the expression reference list.
  #[inline]
  pub fn mark_expr_ref(&self) -> usize {
    self.expr_ref_li.len()
  }

  /// Marks the current length of the function-call argument list.
  #[inline]
  pub fn mark_expr_arg(&self) -> usize {
    self.expr_arg_li.len()
  }

  /// Marks the current length of the plan reference list.
  #[inline]
  pub fn mark_plan_ref(&self) -> usize {
    self.plan_ref_li.len()
  }

  /// Marks the current length of the column reference list.
  #[inline]
  pub fn mark_col_ref(&self) -> usize {
    self.col_ref_li.len()
  }

  /// Marks the current length of the sort key list.
  #[inline]
  pub fn mark_sort_key(&self) -> usize {
    self.sort_key_li.len()
  }

  /// Marks the current length of the aggregate reference list.
  #[inline]
  pub fn mark_agg_ref(&self) -> usize {
    self.agg_ref_li.len()
  }

  /// Marks the current length of the window reference list.
  #[inline]
  pub fn mark_window_ref(&self) -> usize {
    self.window_ref_li.len()
  }

  /// Marks the current length of the project item list.
  #[inline]
  pub fn mark_project_item(&self) -> usize {
    self.project_item_li.len()
  }

  /// Marks the current length of the assignment list.
  #[inline]
  pub fn mark_assignment(&self) -> usize {
    self.assignment_li.len()
  }

  /// Marks the current length of the `MERGE` clause list.
  #[inline]
  pub fn mark_merge_when(&self) -> usize {
    self.merge_when_li.len()
  }

  /// Converts a marked start index into a `u32` range ending at `end`.
  pub fn range_to(&self, start: usize, end: usize) -> Result<Range<u32>> {
    Ok(
      u32::try_from(start).map_err(|_| Error::Internal("range start exceeds u32"))?
        ..u32::try_from(end).map_err(|_| Error::Internal("range end exceeds u32"))?,
    )
  }

  /// Converts a marked start index into a range ending at the expression tail.
  pub fn range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.expr_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the function-argument tail.
  pub fn expr_arg_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.expr_arg_li.len())
  }

  /// Converts a marked start index into a range ending at the plan reference tail.
  pub fn plan_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.plan_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the column reference tail.
  pub fn col_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.col_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the sort key tail.
  pub fn sort_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.sort_key_li.len())
  }

  /// Converts a marked start index into a range ending at the aggregate reference tail.
  pub fn agg_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.agg_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the window reference tail.
  pub fn window_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.window_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the project item tail.
  pub fn project_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.project_item_li.len())
  }

  /// Converts a marked start index into a range ending at the assignment tail.
  pub fn assignment_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.assignment_li.len())
  }

  /// Converts a marked start index into a range ending at the `MERGE` clause tail.
  pub fn merge_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.merge_when_li.len())
  }
}
