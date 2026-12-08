// Static host contract shared by every data-modifying executor.
//
// A dialect engine links one [`DmlHostSpi`] implementation into the shared
// executor. The host owns the operations that depend on session, trigger,
// generated-column, partition and index services: row validation, handle
// resolution, `BEFORE INSERT` rewriting, generated-column refresh, partition
// routing and secondary-index maintenance. The executor sequences the
// operations and never names a `db/*` type.

use anydb_catalog::GeneratedKind;

/// Result of one `BEFORE` hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeforeOutcome {
  /// The row continues through the statement.
  Keep,
  /// A `BEFORE INSERT` trigger returned `NULL`; the row is skipped.
  Skip,
}

/// Per-statement host services borrowed by the DML executors.
///
/// Every method is a `!Send` RPITIT on the single-core hot path. The defaults
/// make the embedding host opt-in per feature: a table without triggers,
/// generated columns or partitions pays only a direct call returning the
/// unchanged row.
pub trait DmlHostSpi {
  /// Validates `NOT NULL` and row-level policy over one projected row.
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> Result<()>;

  /// Builds the physical handle of one projected row.
  fn resolve_handle(
    &self,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> Result<Handle>;

  /// Whether the identity allocation may wait for the arbiter probe.
  ///
  /// A deferred allocation is only safe when the statement has an `ON
  /// CONFLICT` clause whose arbiter probe does not read the identity column,
  /// the column is not generated, and the conflict action never writes it.
  /// Otherwise a probe or a `BEFORE INSERT` rewrite could observe or replace
  /// the value before it exists.
  fn defer_auto_id(
    &self,
    auto: &DeferredAutoId,
    conflict: Option<&ConflictSpec>,
    target: Option<&[ColId]>,
    projection: &[ColId],
    pk_col_li: &[ColId],
  ) -> bool;

  /// Runs the `BEFORE INSERT` chain, returning whether the row survives.
  fn before_insert(&mut self, _row: &mut DataRow) -> impl Future<Output = Result<BeforeOutcome>> {
    async { Ok(BeforeOutcome::Keep) }
  }

  /// Recomputes generated columns after a `BEFORE` rewrite.
  fn generated_columns(&mut self, _row: &mut DataRow) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Re-evaluates check constraints over the final row.
  fn check_constraints(&self, _row: &[OwnedDatum]) -> impl Future<Output = Result<bool>> {
    async { Ok(true) }
  }

  /// Returns the partition a rewritten row is routed to, when it changed.
  fn route_partition(&self, _row: &[OwnedDatum]) -> Result<Option<u64>> {
    Ok(None)
  }

  /// Maintains GIN, HNSW and secondary indexes for one written row.
  fn maintain_index(&mut self, _row: &[OwnedDatum]) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Runs the row-level trigger chain after the row was applied.
  fn after_row(&mut self, _row: &[OwnedDatum]) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }
}

/// Host view over one target table.
pub struct DmlHost<'a> {
  /// Store whose catalog metadata drives validation and handle encoding.
  pub store: &'a TableStore,
}

impl<'a> DmlHost<'a> {
  /// Borrows one target table.
  pub const fn new(store: &'a TableStore) -> Self {
    Self { store }
  }
}

impl DmlHostSpi for DmlHost<'_> {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> Result<()> {
    validate_not_null(self.store, projection, row)
  }

  fn resolve_handle(
    &self,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> Result<Handle> {
    handle_of_row(self.store, projection, row, pk_col_li)
  }

  fn defer_auto_id(
    &self,
    auto: &DeferredAutoId,
    conflict: Option<&ConflictSpec>,
    target: Option<&[ColId]>,
    projection: &[ColId],
    pk_col_li: &[ColId],
  ) -> bool {
    if !auto.defer || conflict.is_none() {
      return false;
    }
    let Some(col_id) = projection.get(auto.col) else {
      return false;
    };
    // An explicit arbiter naming the identity column makes the probe itself
    // value-dependent, so the allocation cannot wait for it.
    if target.is_some_and(|col_li| col_li.contains(col_id)) {
      return false;
    }
    if self
      .store
      .meta()
      .column(*col_id)
      .is_some_and(|column| column.attgenerated != GeneratedKind::None)
    {
      return false;
    }
    // A conflict action that writes the identity column reads `EXCLUDED.<id>`
    // as a replacement expression, so the value must exist before the probe.
    if let Some(conflict) = conflict
      && let ConflictActionSpec::Update { set_li, .. } = &conflict.action
      && set_li.iter().any(|(col, _)| *col == auto.col)
    {
      return false;
    }
    // The arbiter probe reads the primary key and every maintained unique
    // index. Deferring is only safe when none of those keys contains the
    // identity column, because the probe would otherwise hash a NULL slot.
    if pk_col_li.contains(col_id) {
      return false;
    }
    !self.store.meta().index_li.iter().any(|index| {
      index.unique
        && index.state.maintains_write()
        && (index.key_col_li.contains(col_id)
          || (index.key_col_li.is_empty() && index.expr_raw.is_some()))
    })
  }
}
