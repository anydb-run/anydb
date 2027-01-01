//! Flat logical plan IR and its borrowed static-capable view.
//!
//! Every node sits in one [`PlanIr::node_li`] slice and is addressed by a
//! [`PlanId`]. Expressions use [`anydb_expr::ExprIr`] over the same flat
//! representation, so a generated plan needs no `Box<dyn ...>` tree.

use core::mem::size_of;

use anydb_base::ColId;
use anydb_expr::{ExprId, ExprIr, ExprNode, FuncId};
use anydb_spi_type::SqlType;

use crate::{Error, Result};

mod agg;
mod builder;
mod dml;
mod hnsw;
mod index_merge;
mod node;
mod oracle;
mod slot;

pub use agg::*;
pub use dml::*;
pub use hnsw::*;
pub use index_merge::*;
pub use node::*;
pub use oracle::*;
pub use slot::*;

/// Canonical function name of the lowered composite row constructor.
///
/// The PostgreSQL binder encodes `ROW(...)` as a system function call so the
/// session host can attach the dialect wire type OIDs.
pub const ROW_CONSTRUCTOR_FUNC: &str = "pg_catalog.row_constructor";

/// Canonical function name of a composite record field read.
///
/// The arguments are the encoded record payload and the zero-based `int4`
/// field index; the dialect host decodes the field because only it knows the
/// wire layout of the payload.
pub const RECORD_FIELD_FUNC: &str = "pg_catalog.record_field";

/// Heap bytes of one vector buffer behind `vec`.
pub(crate) fn vec_heap_bytes<T>(vec: &Vec<T>) -> usize {
  vec.capacity() * size_of::<T>()
}

/// One non-recursive CTE definition and its materialization decision.
#[derive(Debug, Clone, PartialEq)]
pub struct CtePlan {
  /// Root plan node of the CTE body.
  pub body: PlanId,
  /// Output column types produced by the body.
  pub out_ty: Vec<SqlType>,
  /// Whether references replay one shared materialized row buffer.
  pub materialized: bool,
}

/// Owned flat plan produced by the binder.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PlanIr {
  pub node_li: Vec<PlanNode>,
  pub expr_node_li: Vec<ExprNode>,
  pub expr_arg_li: Vec<ExprId>,
  pub expr_ty_li: Vec<ExprTy>,
  pub expr_ref_li: Vec<ExprId>,
  pub plan_ref_li: Vec<PlanId>,
  pub project_item_li: Vec<ProjectItem>,
  pub sort_key_li: Vec<SortKey>,
  pub agg_item_li: Vec<AggItem>,
  pub agg_ref_li: Vec<u32>,
  pub window_item_li: Vec<WindowItem>,
  pub window_ref_li: Vec<u32>,
  pub assignment_li: Vec<Assignment>,
  pub col_ref_li: Vec<ColId>,
  pub merge_when_li: Vec<MergeWhenPlan>,
  pub slot_li: Vec<Slot>,
  pub param_li: Vec<ParamInfo>,
  pub output_li: Vec<OutputCol>,
  pub source_li: Vec<SourceRef>,
  /// Plan nodes whose filter is a row-security `USING` predicate.
  pub rls_scan_li: Vec<PlanId>,
  /// Row-locking requests of the statement.
  pub lock_li: Vec<LockSpec>,
  /// `(UNION set operation, recursive CTE reference)` pairs.
  pub recursive_cte_li: Vec<(PlanId, PlanId)>,
  /// Data-modifying CTE roots executed once before the main query.
  pub dml_cte_li: Vec<(PlanId, Vec<SqlType>)>,
  /// Non-recursive CTE definitions and their materialization decisions.
  pub cte_li: Vec<CtePlan>,
  /// Hierarchical plans keyed by their carrier node.
  pub hierarchy_li: Vec<(PlanId, HierarchyPlan)>,
  /// Sequence projections keyed by their carrier node.
  pub sequence_li: Vec<(PlanId, SequencePlan)>,
  /// Multi-index `OR` union plans keyed by their carrier scan node.
  pub index_merge_li: Vec<(PlanId, IndexMergePlan)>,
  /// HNSW approximate nearest-neighbor scans keyed by their carrier index scan.
  pub hnsw_li: Vec<(PlanId, HnswAnnPlan)>,
  /// `TABLESAMPLE` plans keyed by their carrier scan node.
  pub sample_li: Vec<(PlanId, TableSamplePlan)>,
  /// Sequence pseudocolumns evaluated by a DML executor, keyed by DML node.
  pub dml_sequence_li: Vec<(PlanId, DmlSequencePlan)>,
  /// Post-update `MERGE ... DELETE WHERE` predicates keyed by DML node and
  /// the zero-based `WHEN` clause that owns them.
  pub merge_delete_where_li: Vec<(PlanId, u32, ExprId)>,
  /// `ROWNUM` row limits of `UPDATE` / `DELETE`, keyed by DML node.
  pub dml_rownum_limit_li: Vec<(PlanId, u64)>,
  /// [`PlanIr::hierarchy_li`] position by carrier node (`PlanId::index`).
  pub hierarchy_index: Vec<Option<u32>>,
  /// [`PlanIr::sequence_li`] position by carrier node.
  pub sequence_index: Vec<Option<u32>>,
  /// [`PlanIr::index_merge_li`] position by carrier node.
  pub index_merge_index: Vec<Option<u32>>,
  /// [`PlanIr::hnsw_li`] position by carrier index scan node.
  pub hnsw_index: Vec<Option<u32>>,
  /// [`PlanIr::sample_li`] position by carrier scan node.
  pub sample_index: Vec<Option<u32>>,
  /// [`PlanIr::dml_sequence_li`] position by DML node.
  pub dml_sequence_index: Vec<Option<u32>>,
  /// [`PlanIr::dml_rownum_limit_li`] position by DML node.
  pub dml_rownum_limit_index: Vec<Option<u32>>,
  /// Most recent [`PlanIr::merge_delete_where_li`] position by DML node.
  pub merge_delete_where_index: Vec<Option<u32>>,
  /// Previous entry of the same DML node, chaining one node's `WHEN` arms.
  pub merge_delete_where_chain_li: Vec<Option<u32>>,
  /// [`PlanIr::recursive_cte_li`] position by `UNION` set-operation node.
  pub recursive_cte_index: Vec<Option<u32>>,
  /// Row-security flag by plan node, mirroring [`PlanIr::rls_scan_li`].
  pub rls_scan_flag: Vec<bool>,
  pub name_li: Vec<Name>,
  pub func_name_li: Vec<Name>,
  pub func_name_index: Vec<Option<u32>>,
  /// Set-returning flag by [`ExprId`], set by the binder for target-list calls.
  pub expr_set_returning_li: Vec<bool>,
  pub root: PlanId,
  pub stmt_kind: StmtKind,
}

impl PlanIr {
  /// Empty plan.
  pub fn new() -> Self {
    Self::default()
  }

  /// Root node.
  #[inline]
  pub const fn root(&self) -> PlanId {
    self.root
  }

  /// Sets the root node.
  #[inline]
  pub fn with_root(mut self, root: PlanId) -> Self {
    self.root = root;
    self
  }

  /// Final output columns.
  #[inline]
  pub fn output_li(&self) -> &[OutputCol] {
    &self.output_li
  }

  /// Tables whose schema signature the plan pins.
  #[inline]
  pub fn source_li(&self) -> &[SourceRef] {
    &self.source_li
  }

  /// Inferred query parameters.
  #[inline]
  pub fn param_li(&self) -> &[ParamInfo] {
    &self.param_li
  }

  /// Runtime-resolved expression leaves.
  #[inline]
  pub fn slot_li(&self) -> &[Slot] {
    &self.slot_li
  }

  /// Names referenced by output and project items.
  #[inline]
  pub fn name_li(&self) -> &[Name] {
    &self.name_li
  }

  /// Canonical `pg_catalog` names of bound function calls.
  #[inline]
  pub fn func_name_li(&self) -> &[Name] {
    &self.func_name_li
  }

  /// Statement family.
  #[inline]
  pub const fn stmt_kind(&self) -> StmtKind {
    self.stmt_kind
  }

  /// Hierarchical plan carried by `id`, if any.
  #[inline]
  pub fn hierarchy_of(&self, id: PlanId) -> Option<&HierarchyPlan> {
    let slot = (*self.hierarchy_index.get(id.index())?)?;
    self.hierarchy_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// Sequence projection carried by `id`, if any.
  #[inline]
  pub fn sequence_of(&self, id: PlanId) -> Option<&SequencePlan> {
    let slot = (*self.sequence_index.get(id.index())?)?;
    self.sequence_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// Multi-index `OR` union plan carried by `id`, if any.
  #[inline]
  pub fn index_merge_of(&self, id: PlanId) -> Option<&IndexMergePlan> {
    let slot = (*self.index_merge_index.get(id.index())?)?;
    self.index_merge_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// HNSW approximate nearest-neighbor plan carried by `id`, if any.
  #[inline]
  pub fn hnsw_ann_of(&self, id: PlanId) -> Option<&HnswAnnPlan> {
    let slot = (*self.hnsw_index.get(id.index())?)?;
    self.hnsw_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// `TABLESAMPLE` plan carried by `id`, if any.
  #[inline]
  pub fn sample_of(&self, id: PlanId) -> Option<&TableSamplePlan> {
    let slot = (*self.sample_index.get(id.index())?)?;
    self.sample_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// Sequence pseudocolumns the DML executor of `id` must evaluate per row.
  #[inline]
  pub fn dml_sequence_of(&self, id: PlanId) -> Option<&DmlSequencePlan> {
    let slot = (*self.dml_sequence_index.get(id.index())?)?;
    self
      .dml_sequence_li
      .get(slot as usize)
      .map(|(_, plan)| plan)
  }

  /// Post-update `MERGE ... DELETE WHERE` predicate of one `WHEN` clause.
  #[inline]
  pub fn merge_delete_where_of(&self, id: PlanId, when_index: u32) -> Option<ExprId> {
    let mut slot = *self.merge_delete_where_index.get(id.index())?;
    while let Some(index) = slot {
      let (carrier, saved_when, expr) = *self.merge_delete_where_li.get(index as usize)?;
      if carrier == id && saved_when == when_index {
        return Some(expr);
      }
      slot = *self.merge_delete_where_chain_li.get(index as usize)?;
    }
    None
  }

  /// `ROWNUM` row limit of one `UPDATE` or `DELETE`.
  #[inline]
  pub fn dml_rownum_limit_of(&self, id: PlanId) -> Option<u64> {
    let slot = (*self.dml_rownum_limit_index.get(id.index())?)?;
    self
      .dml_rownum_limit_li
      .get(slot as usize)
      .map(|(_, limit)| *limit)
  }

  /// Non-recursive CTE definition whose body root is `body`.
  #[inline]
  pub fn cte_of(&self, body: PlanId) -> Option<&CtePlan> {
    self.cte_li.iter().find(|cte| cte.body == body)
  }

  /// Whether the plan contains a materialized CTE body.
  #[inline]
  pub fn has_materialized_cte(&self) -> bool {
    self.cte_li.iter().any(|cte| cte.materialized)
  }

  /// Recursive CTE reference of a `UNION` set operation, if any.
  #[inline]
  pub fn recursive_cte_ref(&self, id: PlanId) -> Option<PlanId> {
    let slot = (*self.recursive_cte_index.get(id.index())?)?;
    self
      .recursive_cte_li
      .get(slot as usize)
      .map(|(_, reference)| *reference)
  }

  /// Whether `id` is a scan whose filter is a row-security predicate.
  #[inline]
  pub fn is_rls_scan(&self, id: PlanId) -> bool {
    self.rls_scan_flag.get(id.index()).copied().unwrap_or(false)
  }

  /// Borrows a plan node.
  #[inline]
  pub fn node(&self, id: PlanId) -> Option<&PlanNode> {
    self.node_li.get(id.index())
  }

  /// Mutably borrows a plan node.
  #[inline]
  pub fn node_mut(&mut self, id: PlanId) -> Option<&mut PlanNode> {
    self.node_li.get_mut(id.index())
  }

  /// Static type recorded for an expression.
  #[inline]
  pub fn expr_ty(&self, id: ExprId) -> ExprTy {
    self
      .expr_ty_li
      .get(id.index())
      .copied()
      .unwrap_or(ExprTy::UNKNOWN)
  }

  /// Static type recorded for an expression, rejecting out-of-bounds ids.
  #[inline]
  pub fn try_expr_ty(&self, id: ExprId) -> Result<ExprTy> {
    self
      .expr_ty_li
      .get(id.index())
      .copied()
      .ok_or(Error::InvalidPlan("expression id out of bounds"))
  }

  /// Resolves a name table entry, rejecting out-of-bounds ids.
  #[inline]
  pub fn try_name(&self, name_id: u32) -> Result<&str> {
    self
      .name_li
      .get(name_id as usize)
      .map(Name::as_str)
      .ok_or(Error::InvalidPlan("name id out of bounds"))
  }

  /// Builds the borrowed expression IR.
  #[inline]
  pub fn expr_ir(&self) -> ExprIr<'_> {
    ExprIr::new(&self.expr_node_li, &self.expr_arg_li)
  }

  /// Canonical name recorded for a function call expression.
  #[inline]
  pub fn func_name(&self, id: ExprId) -> Option<&str> {
    let index = (*self.func_name_index.get(id.index())?)?;
    self.func_name_li.get(index as usize).map(Name::as_str)
  }

  /// Borrows the complete plan as a static-capable view.
  #[inline]
  pub fn as_ref(&self) -> PlanRef<'_> {
    PlanRef {
      node_li: &self.node_li,
      expr: self.expr_ir(),
      expr_ty_li: &self.expr_ty_li,
      expr_ref_li: &self.expr_ref_li,
      plan_ref_li: &self.plan_ref_li,
      project_item_li: &self.project_item_li,
      sort_key_li: &self.sort_key_li,
      agg_item_li: &self.agg_item_li,
      agg_ref_li: &self.agg_ref_li,
      window_item_li: &self.window_item_li,
      window_ref_li: &self.window_ref_li,
      assignment_li: &self.assignment_li,
      col_ref_li: &self.col_ref_li,
      merge_when_li: &self.merge_when_li,
      slot_li: &self.slot_li,
      param_li: &self.param_li,
      output_li: &self.output_li,
      source_li: &self.source_li,
      rls_scan_li: &self.rls_scan_li,
      lock_li: &self.lock_li,
      recursive_cte_li: &self.recursive_cte_li,
      dml_cte_li: &self.dml_cte_li,
      cte_li: &self.cte_li,
      hierarchy_li: &self.hierarchy_li,
      sequence_li: &self.sequence_li,
      index_merge_li: &self.index_merge_li,
      hnsw_li: &self.hnsw_li,
      sample_li: &self.sample_li,
      dml_sequence_li: &self.dml_sequence_li,
      merge_delete_where_li: &self.merge_delete_where_li,
      dml_rownum_limit_li: &self.dml_rownum_limit_li,
      hierarchy_index: &self.hierarchy_index,
      sequence_index: &self.sequence_index,
      index_merge_index: &self.index_merge_index,
      hnsw_index: &self.hnsw_index,
      sample_index: &self.sample_index,
      dml_sequence_index: &self.dml_sequence_index,
      dml_rownum_limit_index: &self.dml_rownum_limit_index,
      merge_delete_where_index: &self.merge_delete_where_index,
      merge_delete_where_chain_li: &self.merge_delete_where_chain_li,
      recursive_cte_index: &self.recursive_cte_index,
      rls_scan_flag: &self.rls_scan_flag,
      name_li: &self.name_li,
      func_name_index: &self.func_name_index,
      func_name_li: &self.func_name_li,
      expr_set_returning_li: &self.expr_set_returning_li,
      root: self.root,
      stmt_kind: self.stmt_kind,
    }
  }
}

/// Borrowed plan view; all slices may come from read-only data.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PlanRef<'a> {
  /// Flat plan nodes.
  pub node_li: &'a [PlanNode],
  /// Flat expression nodes and arguments.
  pub expr: ExprIr<'a>,
  /// Expression types indexed by [`ExprId`].
  pub expr_ty_li: &'a [ExprTy],
  /// Explicit expression references used by plan nodes.
  pub expr_ref_li: &'a [ExprId],
  /// Plan references used by DML nodes.
  pub plan_ref_li: &'a [PlanId],
  /// Projection items.
  pub project_item_li: &'a [ProjectItem],
  /// Sort keys.
  pub sort_key_li: &'a [SortKey],
  /// Aggregate items.
  pub agg_item_li: &'a [AggItem],
  /// Aggregate references.
  pub agg_ref_li: &'a [u32],
  /// Window items.
  pub window_item_li: &'a [WindowItem],
  /// Window references.
  pub window_ref_li: &'a [u32],
  /// Assignments.
  pub assignment_li: &'a [Assignment],
  /// Column references.
  pub col_ref_li: &'a [ColId],
  /// `MERGE` clauses.
  pub merge_when_li: &'a [MergeWhenPlan],
  /// Runtime-resolved expression leaves.
  pub slot_li: &'a [Slot],
  /// Inferred parameters.
  pub param_li: &'a [ParamInfo],
  /// Final output columns.
  pub output_li: &'a [OutputCol],
  /// Pinned table versions.
  pub source_li: &'a [SourceRef],
  /// Plan nodes protected by a row-security `USING` barrier.
  pub rls_scan_li: &'a [PlanId],
  /// Row-locking requests attached to base-table scans.
  pub lock_li: &'a [LockSpec],
  /// `(UNION set operation, recursive CTE reference)` pairs.
  pub recursive_cte_li: &'a [(PlanId, PlanId)],
  /// Data-modifying CTE roots executed once before the main query.
  pub dml_cte_li: &'a [(PlanId, Vec<SqlType>)],
  /// Non-recursive CTE definitions and their materialization decisions.
  pub cte_li: &'a [CtePlan],
  /// Hierarchical plans keyed by their carrier node.
  pub hierarchy_li: &'a [(PlanId, HierarchyPlan)],
  /// Sequence projections keyed by their carrier node.
  pub sequence_li: &'a [(PlanId, SequencePlan)],
  /// Multi-index `OR` union plans keyed by their carrier scan node.
  pub index_merge_li: &'a [(PlanId, IndexMergePlan)],
  /// HNSW approximate nearest-neighbor scans by carrier index scan.
  pub hnsw_li: &'a [(PlanId, HnswAnnPlan)],
  /// `TABLESAMPLE` plans keyed by their carrier scan node.
  pub sample_li: &'a [(PlanId, TableSamplePlan)],
  /// Sequence pseudocolumns evaluated by a DML executor.
  pub dml_sequence_li: &'a [(PlanId, DmlSequencePlan)],
  /// Post-update `MERGE ... DELETE WHERE` predicates.
  pub merge_delete_where_li: &'a [(PlanId, u32, ExprId)],
  /// `ROWNUM` row limits of `UPDATE` / `DELETE`.
  pub dml_rownum_limit_li: &'a [(PlanId, u64)],
  /// Hierarchical plans by carrier node.
  pub hierarchy_index: &'a [Option<u32>],
  /// Sequence projections by carrier node.
  pub sequence_index: &'a [Option<u32>],
  /// Multi-index `OR` union plans by carrier scan node.
  pub index_merge_index: &'a [Option<u32>],
  /// HNSW approximate nearest-neighbor plans by carrier index scan node.
  pub hnsw_index: &'a [Option<u32>],
  /// `TABLESAMPLE` plans by carrier scan node.
  pub sample_index: &'a [Option<u32>],
  /// DML sequence projections by node.
  pub dml_sequence_index: &'a [Option<u32>],
  /// `ROWNUM` row limits by node.
  pub dml_rownum_limit_index: &'a [Option<u32>],
  /// Most recent `MERGE ... DELETE WHERE` entry by node.
  pub merge_delete_where_index: &'a [Option<u32>],
  /// Previous entry of the same node in `merge_delete_where_li`.
  pub merge_delete_where_chain_li: &'a [Option<u32>],
  /// Recursive CTE references by `UNION` set-operation node.
  pub recursive_cte_index: &'a [Option<u32>],
  /// Row-security flag by node.
  pub rls_scan_flag: &'a [bool],
  /// Name table.
  pub name_li: &'a [Name],
  /// Mapping from [`ExprId`] to canonical function name slot.
  pub func_name_index: &'a [Option<u32>],
  /// Canonical function name table.
  pub func_name_li: &'a [Name],
  /// Set-returning flag by [`ExprId`].
  pub expr_set_returning_li: &'a [bool],
  /// Root node.
  pub root: PlanId,
  /// Statement family.
  pub stmt_kind: StmtKind,
}

impl<'a> PlanRef<'a> {
  /// Whether `id` is a set-returning call whose result must be spread.
  #[inline]
  pub fn is_set_returning(&self, id: ExprId) -> bool {
    self
      .expr_set_returning_li
      .get(id.index())
      .copied()
      .unwrap_or(false)
  }

  /// Whether `id` is a set-returning call (explicitly marked or built-in SRF).
  #[inline]
  pub fn is_srf_node(&self, id: ExprId) -> bool {
    self.is_set_returning(id)
      || matches!(
        self.expr.node(id),
        Some(ExprNode::FuncCall { id: func, .. })
          if matches!(
            func,
            FuncId::Unnest
              | FuncId::GenerateSeries
              | FuncId::GenerateSubscripts
              | FuncId::JsonbArrayElements
              | FuncId::JsonbArrayElementsText
              | FuncId::JsonArrayElements
              | FuncId::JsonArrayElementsText
              | FuncId::JsonObjectKeys
              | FuncId::JsonbObjectKeys
          )
      )
  }

  /// Whether any expression node in the subtree rooted at `root` is set-returning.
  pub fn expr_contains_srf(&self, root: ExprId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
      if self.is_srf_node(id) {
        return true;
      }
      let Some(node) = self.expr.node(id) else {
        continue;
      };
      match node {
        ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
          stack.push(*arg);
        }
        ExprNode::Binary { left, right, .. }
        | ExprNode::And(left, right)
        | ExprNode::Or(left, right)
        | ExprNode::IsDistinct { left, right, .. }
        | ExprNode::NullIf(left, right) => {
          stack.push(*left);
          stack.push(*right);
        }
        ExprNode::Case { when_li, default } => {
          stack.push(*default);
          if let Some(arg_li) = self.expr.arg_slice(when_li.clone()) {
            stack.extend(arg_li.iter().copied());
          }
        }
        ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
          if let Some(arg_li) = self.expr.arg_slice(range.clone()) {
            stack.extend(arg_li.iter().copied());
          }
        }
        _ => {}
      }
    }
    false
  }

  /// Borrows a plan node.
  #[inline]
  pub fn node(&self, id: PlanId) -> Option<&'a PlanNode> {
    self.node_li.get(id.index())
  }

  /// Whether `id` is a scan whose filter is a row-security predicate.
  #[inline]
  pub fn is_rls_scan(&self, id: PlanId) -> bool {
    self.rls_scan_flag.get(id.index()).copied().unwrap_or(false)
  }

  /// Hierarchical plan carried by `id`, if any.
  #[inline]
  pub fn hierarchy_of(&self, id: PlanId) -> Option<&'a HierarchyPlan> {
    let slot = (*self.hierarchy_index.get(id.index())?)?;
    self.hierarchy_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// Sequence projection carried by `id`, if any.
  #[inline]
  pub fn sequence_of(&self, id: PlanId) -> Option<&'a SequencePlan> {
    let slot = (*self.sequence_index.get(id.index())?)?;
    self.sequence_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// Multi-index `OR` union plan carried by `id`, if any.
  #[inline]
  pub fn index_merge_of(&self, id: PlanId) -> Option<&'a IndexMergePlan> {
    let slot = (*self.index_merge_index.get(id.index())?)?;
    self.index_merge_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// HNSW approximate nearest-neighbor plan carried by `id`, if any.
  #[inline]
  pub fn hnsw_ann_of(&self, id: PlanId) -> Option<&'a HnswAnnPlan> {
    let slot = (*self.hnsw_index.get(id.index())?)?;
    self.hnsw_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// `TABLESAMPLE` plan carried by `id`, if any.
  #[inline]
  pub fn sample_of(&self, id: PlanId) -> Option<&'a TableSamplePlan> {
    let slot = (*self.sample_index.get(id.index())?)?;
    self.sample_li.get(slot as usize).map(|(_, plan)| plan)
  }

  /// Sequence pseudocolumns the DML executor of `id` must evaluate per row.
  #[inline]
  pub fn dml_sequence_of(&self, id: PlanId) -> Option<&'a DmlSequencePlan> {
    let slot = (*self.dml_sequence_index.get(id.index())?)?;
    self
      .dml_sequence_li
      .get(slot as usize)
      .map(|(_, plan)| plan)
  }

  /// Post-update `MERGE ... DELETE WHERE` predicate of one `WHEN` clause.
  #[inline]
  pub fn merge_delete_where_of(&self, id: PlanId, when_index: u32) -> Option<ExprId> {
    let mut slot = *self.merge_delete_where_index.get(id.index())?;
    while let Some(index) = slot {
      let (carrier, saved_when, expr) = *self.merge_delete_where_li.get(index as usize)?;
      if carrier == id && saved_when == when_index {
        return Some(expr);
      }
      slot = *self.merge_delete_where_chain_li.get(index as usize)?;
    }
    None
  }

  /// `ROWNUM` row limit of one `UPDATE` or `DELETE`.
  #[inline]
  pub fn dml_rownum_limit_of(&self, id: PlanId) -> Option<u64> {
    let slot = (*self.dml_rownum_limit_index.get(id.index())?)?;
    self
      .dml_rownum_limit_li
      .get(slot as usize)
      .map(|(_, limit)| *limit)
  }

  /// Whether residual GIN predicates may be elided for `scan_id`.
  ///
  /// Callers test the scan that consumes the candidate handles, never the
  /// outer `Filter` that owns the conjunct: a row-security scan must keep its
  /// predicate so elision cannot cross the security barrier.
  #[inline]
  pub fn gin_elision_allowed(&self, scan_id: PlanId) -> bool {
    !self.is_rls_scan(scan_id)
  }

  /// Non-recursive CTE definition whose body root is `body`.
  #[inline]
  pub fn cte_of(&self, body: PlanId) -> Option<&CtePlan> {
    self.cte_li.iter().find(|cte| cte.body == body)
  }

  /// Whether the plan contains a materialized CTE body.
  #[inline]
  pub fn has_materialized_cte(&self) -> bool {
    self.cte_li.iter().any(|cte| cte.materialized)
  }

  /// Recursive CTE reference of a `UNION` set operation, if any.
  #[inline]
  pub fn recursive_cte_ref(&self, id: PlanId) -> Option<PlanId> {
    let slot = (*self.recursive_cte_index.get(id.index())?)?;
    self
      .recursive_cte_li
      .get(slot as usize)
      .map(|(_, reference)| *reference)
  }

  /// Static type recorded for an expression.
  #[inline]
  pub fn expr_ty(&self, id: ExprId) -> ExprTy {
    self
      .expr_ty_li
      .get(id.index())
      .copied()
      .unwrap_or(ExprTy::UNKNOWN)
  }

  /// Static type recorded for an expression, rejecting out-of-bounds ids.
  #[inline]
  pub fn try_expr_ty(&self, id: ExprId) -> Result<ExprTy> {
    self
      .expr_ty_li
      .get(id.index())
      .copied()
      .ok_or(Error::InvalidPlan("expression id out of bounds"))
  }

  /// Resolves an output column name.
  #[inline]
  pub fn output_name(&self, index: usize) -> Option<&'a str> {
    let col = self.output_li.get(index)?;
    self.name_li.get(col.name_id as usize).map(Name::as_str)
  }

  /// Resolves a name table entry.
  #[inline]
  pub fn name(&self, name_id: u32) -> &'a str {
    self
      .name_li
      .get(name_id as usize)
      .map(Name::as_str)
      .unwrap_or("")
  }

  /// Resolves a name table entry, rejecting out-of-bounds ids.
  #[inline]
  pub fn try_name(&self, name_id: u32) -> Result<&'a str> {
    self
      .name_li
      .get(name_id as usize)
      .map(Name::as_str)
      .ok_or(Error::InvalidPlan("name id out of bounds"))
  }

  /// Canonical name recorded for a function call expression.
  #[inline]
  pub fn func_name(&self, id: ExprId) -> Option<&'a str> {
    let index = (*self.func_name_index.get(id.index())?)?;
    self.func_name_li.get(index as usize).map(Name::as_str)
  }

  /// Reads one aggregate reference.
  #[inline]
  pub fn agg_item(&self, agg_ref_index: u32) -> Option<&'a AggItem> {
    let index = self.agg_ref_li.get(agg_ref_index as usize)?;
    self.agg_item_li.get(*index as usize)
  }

  /// Reads one window reference.
  #[inline]
  pub fn window_item(&self, window_ref_index: u32) -> Option<&'a WindowItem> {
    let index = self.window_ref_li.get(window_ref_index as usize)?;
    self.window_item_li.get(*index as usize)
  }
}
