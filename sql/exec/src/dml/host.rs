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

/// Per-statement host services borrowed by the DML executors.
///
/// Every method is a `!Send` RPITIT on the single-core hot path. Every safety,
/// constraint, trigger, partition, foreign-key and default hook is required so
/// a host cannot silently inherit a no-op for a feature its table uses; only
/// the catalog-derived deferral rules keep a default body.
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
    store: &TableStore,
    col_id: ColId,
    value: OwnedDatum,
  ) -> Result<OwnedDatum>;

  /// Registers the row-pre predicate read set of one write target.
  ///
  /// The compiled unique index probe asserts that no stored row matches a
  /// partial predicate. On a serializable transaction the host records the
  /// physical table epoch in the read set, so a concurrent phantom write on
  /// the predicate aborts commit instead of slipping through.
  fn track_predicate_epoch(
    &self,
    _txn: &mut SqlTxn<B>,
    _store: &TableStore,
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Table descriptor of the write target.
  ///
  /// A wrapper host must forward this to its inner host so the catalog-derived
  /// [`Self::defer_auto_id`] and [`Self::defer_default`] rules evaluate the
  /// same catalog facts as the executor rather than a stale inner store.
  fn target_meta(&self) -> Option<&TableMeta>;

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
    &mut self,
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

  /// Pre-validates and locks distinct uncached foreign-key parent keys for a
  /// batch of candidate rows in one batched round.
  ///
  /// Implementations must only populate positive transaction-scoped cache hits
  /// and never raise missing-parent errors here so row-order diagnostics and
  /// same-batch self-referencing rows behave identically to per-row checks.
  fn prefetch_fk_batch(
    &mut self,
    _event: DmlEvent,
    _row_li: &[&[OwnedDatum]],
    _view: RowView<'_>,
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Executes post-write foreign-key referential actions (`ON DELETE` / `ON
  /// UPDATE` cascades, `SET NULL`, `SET DEFAULT`, and `NO ACTION` checks)
  /// after the parent row mutation has been applied to storage.
  fn apply_fk_cascade(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: RowView<'_>,
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Whether a cascade action in this statement already mutated `phys_table_id`,
  /// requiring locked batch rows to be re-read before modification.
  fn cascade_mutated_table(&self, _phys_table_id: i64) -> bool {
    false
  }

  /// Whether the target carries any foreign-key constraint (outgoing or incoming).
  fn has_fk(&self) -> bool {
    false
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

  /// Runs the statement-level `AFTER` chain for multiple events in order.
  fn after_stmt_li(&mut self, event_li: &[DmlEvent]) -> impl Future<Output = Result<()>> {
    async move {
      for &event in event_li {
        self.after_stmt(event).await?;
      }
      Ok(())
    }
  }

  /// Evaluates the catalog default expression of one omitted column.
  ///
  /// `Update` and `Delete` never receive a catalog default. `Insert` and
  /// `Merge` call this for every omitted defaulted column, and the returned
  /// value is coerced through [`Self::coerce_value`]; the host must evaluate
  /// the expression rather than return `None` when it owns the required
  /// sequence or routine services. `col_id` names the target column and
  /// `generated` marks a stored generated column whose text is the generation
  /// expression rather than a default: that expression reads the row being
  /// written, so it has no empty-row scope and the host may only answer `NULL`
  /// for it, leaving [`Self::compute_generated_col_li`] to derive the value
  /// from the assembled row.
  fn eval_default(
    &mut self,
    _col_id: ColId,
    _expr: &str,
    _generated: bool,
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
    defer_default_for(self, conflict, target, projection, pk_col_li, col_id)
  }

  /// Whether the target carries a `BEFORE INSERT` row trigger.
  fn has_before_insert_trigger(&self) -> bool {
    false
  }

  /// Whether the target carries a `BEFORE UPDATE` row trigger.
  fn has_before_update_trigger(&self) -> bool {
    false
  }

  /// Whether the target is partitioned on one of its columns.
  fn has_partition_key(&self) -> bool {
    false
  }
}

/// Minimal host surface every data-modifying executor needs.
///
/// This is the split that lets a host implement only the core row contract and
/// pick extension behaviour (triggers, partitions, foreign keys) separately.
pub trait DmlCoreHost<B: KvClient = TiKvClient>: DmlHostSpi<B> {}

impl<T: DmlHostSpi<B> + ?Sized, B: KvClient> DmlCoreHost<B> for T {}

/// Trigger, partition, foreign-key and index-maintenance extension surface.
pub trait DmlExtensionHost<B: KvClient = TiKvClient>: DmlHostSpi<B> {}

impl<T: DmlHostSpi<B> + ?Sized, B: KvClient> DmlExtensionHost<B> for T {}

/// Zero-sized marker for a host that installs no trigger hooks.
pub struct NoTriggerHost;

/// Zero-sized marker for a host that has no partition routing.
pub struct NoPartitionHost;

/// Evaluates the catalog default deferral rule against a host view.
///
/// A dialect host that gates deferral on extra session state calls this after
/// its own checks instead of duplicating the catalog conditions.
pub fn defer_default_for<B: KvClient, H: DmlHostSpi<B> + ?Sized>(
  host: &H,
  conflict: Option<&ConflictSpec>,
  target: Option<&[ColId]>,
  projection: &[ColId],
  pk_col_li: &[ColId],
  col_id: ColId,
) -> bool {
  let Some(meta) = host.target_meta() else {
    return false;
  };
  defer_default_col(
    &DeferRule {
      meta,
      has_before_trigger: host.has_before_insert_trigger(),
      has_part_key: host.has_partition_key(),
      conflict,
      target,
      projection,
      pk_col_li,
    },
    col_id,
  )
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
    ScalarExpr::Bound(bound) => {
      expr_reads_col(&PlanIr::as_ref(&bound.plan), bound.expr, col)
    }
    ScalarExpr::ColOffset { inner, offset } => {
      scalar_reads_col(inner, col.saturating_add(u32::try_from(*offset).unwrap_or(u32::MAX)))
    }
    ScalarExpr::LaneBound(lane) => scalar_reads_col(&lane.inner, col),
    ScalarExpr::Unnest(inner) => scalar_reads_col(inner, col),
  }
}
