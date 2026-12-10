// Static host contract shared by every data-modifying executor.
//
// A dialect engine links one [`DmlHostSpi`] implementation into the shared
// executor. The host owns the operations that depend on session, trigger,
// generated-column, partition and index services: row validation, handle
// resolution, `BEFORE` rewriting, generated-column refresh, partition routing,
// foreign keys and secondary-index maintenance. The executor sequences the
// operations and never names a `db/*` type.

use anydb_catalog::{ConstraintKind, GeneratedKind, SchemaFence, TableMeta};
use anydb_plan::PlanIr;

use crate::compile::expr_reads_col;

/// Statement or row event a host hook observes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DmlEvent {
  /// `INSERT`.
  Insert,
  /// `UPDATE`.
  Update,
  /// `DELETE`.
  Delete,
}

/// Result of one `BEFORE` hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeforeOutcome {
  /// The row continues through the statement.
  Keep,
  /// A `BEFORE ROW` trigger returned `NULL`; the row is skipped.
  Skip,
}

/// Destination partition of one written row.
///
/// `projection` remaps the parent column identifiers into the target child, in
/// the same row order, so the executor can encode the handle and the stored
/// payload against the child descriptor without a per-row catalog lookup.
/// `fence` pins the child descriptor version the statement wrote through.
pub struct PartitionTarget {
  /// Destination store.
  pub store: TableStore,
  /// Target column identifiers aligned with the parent row order.
  pub projection: Vec<ColId>,
  /// Descriptor fence the transaction validates at commit.
  pub fence: SchemaFence,
}

/// Handle transition of one custom-index maintenance call.
pub struct IndexHandle<'a> {
  /// Handle the row is stored under after the write.
  pub handle: &'a Handle,
  /// Handle the row occupied before an in-place update, when it changed.
  pub old_handle: Option<&'a Handle>,
}

impl<'a> IndexHandle<'a> {
  /// A write that does not replace an existing handle.
  #[inline]
  pub const fn new(handle: &'a Handle) -> Self {
    Self {
      handle,
      old_handle: None,
    }
  }

  /// An in-place update that reports the handle it previously occupied.
  #[inline]
  pub const fn moved(handle: &'a Handle, old_handle: &'a Handle) -> Self {
    Self {
      handle,
      old_handle: Some(old_handle),
    }
  }
}

/// Layout of one row handed to a host hook: `(store, projection)`.
///
/// The row slots are aligned with the projection, and the store owns the
/// physical row. A routed child therefore never relies on a layout remembered
/// from an earlier call: every hook receives the exact store and projection of
/// the row it observes.
pub type RowView<'a> = (&'a TableStore, &'a [ColId]);

/// One probe of a unique index whose predicate is stored as SQL text.
///
/// Those indexes are invisible to the compiled storage probe, so the host scans
/// the physical store and evaluates the predicate itself. The fields are
/// `(store, projection, row, exclude, target_col_li, arbiter_index_li)`.
pub type PartialUniqueProbe<'a> = (
  &'a TableStore,
  &'a [ColId],
  &'a [OwnedDatum],
  Option<&'a Handle>,
  Option<&'a [ColId]>,
  &'a [IndexId],
);

/// Per-statement host services borrowed by the DML executors.
///
/// Every method is a `!Send` RPITIT on the single-core hot path. The defaults
/// make the embedding host opt-in per feature: a table without triggers,
/// generated columns, foreign keys or partitions pays only a direct call
/// returning the unchanged row.
pub trait DmlHostSpi<B: KvClient = TiKvClient> {
  /// Validates `NOT NULL` and row-level policy over one projected row.
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> Result<()>;

  /// Builds the physical handle of one projected row.
  ///
  /// `store` is the physical target the row is written to, so a routed child
  /// resolves its own column types and reports its own primary-key name.
  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> Result<Handle>;

  /// Converts one assigned value to the storage representation of `col_id`.
  ///
  /// The executor calls this on every computed assignment and default so a
  /// dialect host enforces the column type on `UPDATE`, `ON CONFLICT DO UPDATE`
  /// and `MERGE` exactly as it does on a plain `INSERT`.
  fn coerce_value(
    &self,
    _store: &TableStore,
    _col_id: ColId,
    value: OwnedDatum,
  ) -> Result<OwnedDatum> {
    Ok(value)
  }

  /// Tests every text-predicate unique index the proposed row would hit.
  ///
  /// Returns the physical handle of the first conflicting row and whether the
  /// reporting index is the requested arbiter, excluding `probe.exclude`.
  ///
  /// A targetless conflict clause treats every index as its arbiter. The
  /// executor raises `23505` for a non-arbiter hit. The default host maintains
  /// no text-predicate unique index.
  fn find_partial_unique(
    &self,
    _txn: &mut SqlTxn<B>,
    _probe: PartialUniqueProbe<'_>,
  ) -> impl Future<Output = Result<Option<(Handle, bool)>>> {
    async { Ok(None) }
  }

  /// Table descriptor of the write target, when the host exposes one.
  ///
  /// A wrapper host must forward this to its inner host so the default
  /// [`Self::defer_auto_id`] evaluates the same catalog facts as the
  /// executor rather than silently reading a stale inner store.
  fn target_meta(&self) -> Option<&TableMeta> {
    None
  }

  /// Whether the identity allocation may wait for the arbiter probe.
  ///
  /// A deferred allocation is only safe when the statement has an explicit
  /// non-empty arbiter, every conflict expression leaves the identity column
  /// untouched, and no `BEFORE INSERT` trigger, check constraint, partition
  /// key, generated column, arbiter column or primary-key column can observe
  /// or replace the value before it exists.
  fn defer_auto_id(
    &self,
    auto: &DeferredAutoId<B>,
    conflict: Option<&ConflictSpec>,
    target: Option<&[ColId]>,
    projection: &[ColId],
    pk_col_li: &[ColId],
  ) -> bool {
    let Some(meta) = self.target_meta() else {
      return false;
    };
    eval_defer_auto_id(
      &DeferRule {
        meta,
        has_before_trigger: self.has_before_insert_trigger(),
        has_part_key: self.has_partition_key(),
        conflict,
        target,
        projection,
        pk_col_li,
      },
      auto,
    )
  }

  /// Runs the statement-level `BEFORE` chain.
  fn before_stmt(&mut self, _event: DmlEvent) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Runs the row-level `BEFORE` chain, allowing a rewrite and a `Skip`.
  ///
  /// `old_row` is the row read under the write lock, so a `BEFORE UPDATE`
  /// trigger always observes the latest committed image. The row and its old
  /// image share `view`.
  fn before_row(
    &mut self,
    _event: DmlEvent,
    _row: &mut DataRow,
    _old_row: Option<&[OwnedDatum]>,
    _view: RowView<'_>,
  ) -> impl Future<Output = Result<BeforeOutcome>> {
    async { Ok(BeforeOutcome::Keep) }
  }

  /// Recomputes generated columns after a `BEFORE` rewrite.
  fn compute_generated_col_li(
    &mut self,
    _event: DmlEvent,
    _row: &mut DataRow,
    _view: RowView<'_>,
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Re-evaluates the table `CHECK` constraints over the final row.
  fn validate_check_constraint_li(
    &self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: RowView<'_>,
  ) -> impl Future<Output = Result<bool>> {
    async { Ok(true) }
  }

  /// Validates the foreign keys of one written row.
  fn validate_fk(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: RowView<'_>,
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Resolves the physical target of one row.
  ///
  /// The executor passes the store and projection that describe the row it
  /// holds, so the host never has to guess whether the call locates the source
  /// leaf or routes the rewritten row.
  fn route_partition(
    &self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: RowView<'_>,
  ) -> Result<Option<PartitionTarget>> {
    Ok(None)
  }

  /// Maintains GIN, HNSW and secondary indexes for one written row.
  ///
  /// `handle` identifies the stored row and `store` is the target that owns
  /// it, so a routed child or a clustered handle never has to be re-encoded
  /// from the row values. `new_row` is aligned with `store.full_projection()`.
  /// A changed primary key reports the previous handle so index maintenance
  /// can tombstone or delete the old entry.
  fn maintain_custom_index(
    &mut self,
    _event: DmlEvent,
    _handle: IndexHandle<'_>,
    _store: &TableStore,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Captures one row into `OLD TABLE` / `NEW TABLE` transition relations.
  ///
  /// The host owns the spill-backed `TransitionCapture`, so a statement-level
  /// trigger observes every row without the executor knowing a trigger exists.
  fn capture_transition_row(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: RowView<'_>,
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Runs the row-level trigger chain after the row was applied.
  fn after_row(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: RowView<'_>,
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Runs the statement-level `AFTER` chain.
  fn after_stmt(&mut self, _event: DmlEvent) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Evaluates the catalog default expression of one omitted column.
  ///
  /// A host that owns sequence services returns the computed value; a host
  /// without them returns `None`, so the executor keeps the stored expression
  /// text and never invents a value.
  fn eval_default(
    &mut self,
    _expr: &str,
  ) -> impl Future<Output = Result<Option<OwnedDatum>>> {
    async { Ok(None) }
  }

  /// Whether an omitted default column may wait for the arbiter probe.
  fn defer_default(
    &self,
    conflict: Option<&ConflictSpec>,
    target: Option<&[ColId]>,
    projection: &[ColId],
    pk_col_li: &[ColId],
    col_id: ColId,
  ) -> bool {
    let Some(meta) = self.target_meta() else {
      return false;
    };
    defer_default_col(
      &DeferRule {
        meta,
        has_before_trigger: self.has_before_insert_trigger(),
        has_part_key: self.has_partition_key(),
        conflict,
        target,
        projection,
        pk_col_li,
      },
      col_id,
    )
  }

  /// Whether the target carries a `BEFORE INSERT` row trigger.
  fn has_before_insert_trigger(&self) -> bool {
    false
  }

  /// Whether the target is partitioned on one of its columns.
  fn has_partition_key(&self) -> bool {
    false
  }
}

/// Host view over one target table.
///
/// The backend is a type parameter rather than a value: the DML executors are
/// generic over their client, so the implicit host they build for a plain write
/// must name the same backend instead of relying on the trait default. A
/// dialect front end that owns no backend keeps the default.
pub struct DmlHost<'a, B: KvClient = TiKvClient> {
  /// Store whose catalog metadata drives validation and handle encoding.
  pub store: &'a TableStore,
  _kv: PhantomData<B>,
}

impl<'a> DmlHost<'a, TiKvClient> {
  /// Borrows one target table under the production backend.
  pub const fn new(store: &'a TableStore) -> Self {
    Self::with_backend(store)
  }
}

impl<'a, B: KvClient> DmlHost<'a, B> {
  /// Borrows one target table for an explicit backend.
  pub const fn with_backend(store: &'a TableStore) -> Self {
    Self {
      store,
      _kv: PhantomData,
    }
  }
}

impl<B: KvClient> DmlHostSpi<B> for DmlHost<'_, B> {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> Result<()> {
    validate_not_null(self.store, projection, row)
  }

  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> Result<Handle> {
    handle_of_row(store, projection, row, pk_col_li)
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    Some(self.store.meta())
  }
}

/// Catalog facts shared by the deferred identity and default checks.
pub(crate) struct DeferRule<'a> {
  /// Target table descriptor.
  pub meta: &'a TableMeta,
  /// Whether a `BEFORE INSERT` trigger can observe the omitted slot.
  pub has_before_trigger: bool,
  /// Whether the row is partitioned on one of its columns.
  pub has_part_key: bool,
  /// Explicit conflict clause, if any.
  pub conflict: Option<&'a ConflictSpec>,
  /// Explicit arbiter columns.
  pub target: Option<&'a [ColId]>,
  /// Projection-order column list.
  pub projection: &'a [ColId],
  /// Primary-key columns in key order.
  pub pk_col_li: &'a [ColId],
}

/// Whether an omitted column may wait for the arbiter probe before it is
/// evaluated.
///
/// A deferred default is only safe under the same catalog facts as a deferred
/// identity: an explicit non-empty arbiter, no `BEFORE INSERT` trigger, no
/// partition key, no enforced check constraint and no generated column. The
/// arbiter and every maintained unique key must also leave the column
/// untouched, because a deferred slot is `NULL` while the probe runs.
pub(crate) fn defer_default_col(rule: &DeferRule<'_>, col_id: ColId) -> bool {
  let Some(conflict) = rule.conflict else {
    return false;
  };
  if !rule.target.is_some_and(|col_li| !col_li.is_empty()) {
    return false;
  }
  if rule.target.is_some_and(|col_li| col_li.contains(&col_id))
    || rule.pk_col_li.contains(&col_id)
  {
    return false;
  }
  if rule
    .meta
    .column(col_id)
    .is_some_and(|column| column.attgenerated != GeneratedKind::None)
  {
    return false;
  }
  if rule.has_before_trigger || rule.has_part_key {
    return false;
  }
  if rule
    .meta
    .constraint_li
    .iter()
    .any(|constraint| constraint.conenforced && constraint.kind == ConstraintKind::Check)
    || conflict.check.is_some()
  {
    return false;
  }
  if rule.meta.index_li.iter().any(|index| {
    index.unique
      && index.state.maintains_write()
      && (index.key_col_li.contains(&col_id)
        || (index.key_col_li.is_empty() && index.expr_raw.is_some()))
  }) {
    return false;
  }
  let Some(slot) = rule.projection.iter().position(|col| *col == col_id) else {
    return false;
  };
  let excluded_col = u32::try_from(rule.projection.len().saturating_add(slot)).unwrap_or(u32::MAX);
  !conflict_reads_excluded(conflict, excluded_col)
}

/// Catalog half of [`DmlHostSpi::defer_auto_id`].
fn eval_defer_auto_id<B: KvClient>(rule: &DeferRule<'_>, auto: &DeferredAutoId<B>) -> bool {
  if !auto.defer {
    return false;
  }
  let Some(col_id) = rule.projection.get(auto.col).copied() else {
    return false;
  };
  defer_default_col(rule, col_id)
}

/// Whether any conflict expression reads `EXCLUDED.<col>`.
fn conflict_reads_excluded(conflict: &ConflictSpec, excluded_col: u32) -> bool {
  if let Some(filter) = &conflict.using_filter
    && predicate_reads_col(filter, excluded_col)
  {
    return true;
  }
  if let Some(check) = &conflict.check
    && predicate_reads_col(check, excluded_col)
  {
    return true;
  }
  match &conflict.action {
    ConflictActionSpec::Nothing => false,
    ConflictActionSpec::Update {
      set_li,
      where_clause,
    } => {
      set_li
        .iter()
        .any(|(_, expr)| scalar_reads_col(expr, excluded_col))
        || where_clause
          .as_ref()
          .is_some_and(|pred| predicate_reads_col(pred, excluded_col))
    }
    ConflictActionSpec::Select { where_clause, .. } => where_clause
      .as_ref()
      .is_some_and(|pred| predicate_reads_col(pred, excluded_col)),
  }
}

fn predicate_reads_col(pred: &Predicate, col: u32) -> bool {
  match pred {
    Predicate::Always(_) => false,
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) | Predicate::Bound(expr) => {
      scalar_reads_col(expr, col)
    }
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => {
      scalar_reads_col(left, col) || scalar_reads_col(right, col)
    }
    Predicate::In { expr, value_li, .. } => {
      scalar_reads_col(expr, col) || value_li.iter().any(|item| scalar_reads_col(item, col))
    }
    Predicate::And(pred_li) | Predicate::Or(pred_li) => {
      pred_li.iter().any(|item| predicate_reads_col(item, col))
    }
    Predicate::Not(inner) => predicate_reads_col(inner, col),
  }
}

fn scalar_reads_col(expr: &ScalarExpr, col: u32) -> bool {
  match expr {
    ScalarExpr::Const(_) => false,
    ScalarExpr::Col(slot) => u32::try_from(*slot).is_ok_and(|slot| slot == col),
    ScalarExpr::Bound { plan, expr, .. } => {
      expr_reads_col(&PlanIr::as_ref(plan), *expr, col)
    }
    ScalarExpr::ColOffset { inner, offset } => {
      scalar_reads_col(inner, col.saturating_add(u32::try_from(*offset).unwrap_or(u32::MAX)))
    }
    ScalarExpr::LaneBound { inner, .. } | ScalarExpr::Unnest(inner) => scalar_reads_col(inner, col),
  }
}
