//! Thin `DmlHostSpi` adapter over the embedded engine's session services.

use core::{
  cell::{Cell, RefCell},
  mem::take,
};

use anydb_exec::{
  BeforeOutcome, DmlHost, DmlHostSpi, Error as ExecError, PartitionTarget, Result as ExecResult,
};

use super::*;

/// Layout of one row handed to a host hook: `(store, projection)`.
type RowView<'a> = (&'a TableStore, &'a [ColId]);
/// One text-predicate unique probe passed by the shared executor.
type PartialUniqueProbe<'a> = (
  &'a TableStore,
  &'a [ColId],
  &'a [OwnedDatum],
  Option<&'a Handle>,
  Option<&'a [ColId]>,
  &'a [IndexId],
);

/// Which shared operator owns this host instance.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum HostKind {
  /// `InsertExec`.
  Insert,
  /// `UpdateExec`.
  Update,
  /// `DeleteExec`.
  Delete,
  /// `MergeExec`.
  Merge,
}

/// Construction inputs of one embedded host.
pub(super) struct HostCfg {
  pub(super) table: TableMeta,
  pub(super) store: TableStore,
  pub(super) kind: HostKind,
  pub(super) target_col_li: Vec<ColId>,
  pub(super) conflict_update_col_li: Vec<ColId>,
  pub(super) row_id_li: Vec<i64>,
  pub(super) defer_autoid: bool,
}

/// Embedded host wired into one shared data-modifying operator.
pub(super) struct EmbedDmlHost<'a> {
  pub(super) bridge: &'a BridgeCtx<'a>,
  pub(super) table: TableMeta,
  pub(super) store: TableStore,
  pub(super) full_proj: Vec<ColId>,
  pub(super) kind: HostKind,
  target_col_li: Vec<ColId>,
  conflict_update_col_li: Vec<ColId>,
  row_id_li: Vec<i64>,
  row_id_pos: Cell<usize>,
  defer_autoid: bool,
  fired_stmt: bool,
  affected_cnt: usize,
  has_trigger: bool,
  has_gin: bool,
  has_hnsw: bool,
  has_generated: bool,
  has_check: bool,
  fk_li: Vec<ForeignKey>,
  pl_host: Option<RefCell<Option<EmbedRoutineHost>>>,
  capture: TransitionCapture,
  spill: HioSpill,
  after_row_li: Vec<trigger::AfterRowPending>,
}

impl<'a> EmbedDmlHost<'a> {
  pub(super) fn new(bridge: &'a BridgeCtx<'a>, cfg: HostCfg) -> Self {
    let HostCfg {
      table,
      store,
      kind,
      target_col_li,
      conflict_update_col_li,
      row_id_li,
      defer_autoid,
    } = cfg;
    let full_proj = store.full_projection();
    let has_trigger = bridge.engine.tier2.has_trigger(table.table_id.get());
    let has_gin = bridge.engine.tier2.has_gin(table.table_id.get());
    let has_hnsw = bridge.engine.tier2.has_hnsw(table.table_id.get());
    let has_generated = table
      .column_li
      .iter()
      .any(|column| !column.dropped && column.attgenerated != GeneratedKind::None);
    let has_check = table
      .constraint_li
      .iter()
      .any(|constraint| constraint.kind == ConstraintKind::Check && constraint.conenforced);
    let has_partial_unique = partial_unique::has_partial_unique(&table);
    let fk_li = util_bridge::table_fk_li(bridge.engine, bridge.auth, table.table_id);
    // `UPDATE` and `DELETE` never consume a catalog default, so only an insert
    // shaped statement pays for the routine host those defaults need.
    let has_default = matches!(kind, HostKind::Insert | HostKind::Merge)
      && table.column_li.iter().any(|column| {
        !column.dropped
          && column.attgenerated == GeneratedKind::None
          && matches!(column.default_val, Some(OwnedDatum::Text(_)))
      });
    let need_pl = has_trigger || has_check || has_generated || has_partial_unique || has_default;
    let pl_host = need_pl
      .then(|| bridge.routine_host())
      .flatten()
      .map(|host| RefCell::new(Some(host)));
    let capture = if has_trigger {
      TransitionCapture::new(true, true, bridge.engine.exec.work_mem)
    } else {
      TransitionCapture::new(false, false, 0)
    };
    Self {
      bridge,
      full_proj,
      table,
      store,
      kind,
      target_col_li,
      conflict_update_col_li,
      row_id_li,
      row_id_pos: Cell::new(0),
      defer_autoid,
      fired_stmt: false,
      affected_cnt: 0,
      has_trigger,
      has_gin,
      has_hnsw,
      has_generated,
      has_check,
      fk_li,
      pl_host,
      capture,
      spill: HioSpill::default(),
      after_row_li: Vec::new(),
    }
  }

  /// Installs the row handles reserved for a primary-key-less write.
  pub(super) fn set_row_id_li(&mut self, row_id_li: Vec<i64>) {
    self.row_id_li = row_id_li;
    self.row_id_pos.set(0);
  }

  /// Number of rows the shared operator reported as modified.
  pub(super) const fn affected_cnt(&self) -> usize {
    self.affected_cnt
  }

  /// Fires the statement `BEFORE` trigger chain once, before the target scan.
  pub(super) async fn fire_before_stmt(&mut self, event: DmlEvent) -> PgResult<()> {
    if self.fired_stmt {
      return Ok(());
    }
    self.fired_stmt = true;
    if !self.has_trigger {
      return Ok(());
    }
    let Some(mut host) = self.take_host() else {
      return Ok(());
    };
    let result = self
      .bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: self.table.table_id.get(),
        meta: &self.table,
        event: event_of(event),
        timing: Timing::Before,
        host: &mut host,
        capture: None,
        spill: &mut self.spill,
        engine: self.bridge.engine,
        budget: self.bridge.budget,
        abort: self.bridge.abort,
      })
      .await
      .map_err(tier2_diag);
    self.put_host(host);
    result?;
    Ok(())
  }

  fn take_host(&self) -> Option<EmbedRoutineHost> {
    self.pl_host.as_ref()?.borrow_mut().take()
  }

  fn put_host(&self, host: EmbedRoutineHost) {
    if let Some(cell) = &self.pl_host {
      *cell.borrow_mut() = Some(host);
    }
  }

  fn next_row_id(&self) -> ExecResult<Handle> {
    let pos = self.row_id_pos.get();
    let Some(value) = self.row_id_li.get(pos) else {
      return Err(ExecError::Invalid("synthetic row id reserve is exhausted"));
    };
    self.row_id_pos.set(pos.saturating_add(1));
    Ok(Handle::Int(*value))
  }

  /// Columns a row trigger must report as modified.
  fn trigger_target_col_li(&self, event: DmlEvent) -> &[ColId] {
    match event {
      DmlEvent::Update => match self.kind {
        HostKind::Insert => &self.conflict_update_col_li,
        HostKind::Update => &self.target_col_li,
        HostKind::Delete | HostKind::Merge => &self.target_col_li,
      },
      DmlEvent::Insert | DmlEvent::Delete => &[],
    }
  }

  /// Builds one catalog-order image from a row in `view`'s layout.
  fn image_for(&self, view: RowView<'_>, row: &[OwnedDatum]) -> RowImage {
    let (store, projection) = view;
    image::image_of(&self.table, store.meta(), projection, row)
  }

  /// Resolves the physical leaf a row must be written to.
  fn route_target(
    &self,
    view: RowView<'_>,
    row: &[OwnedDatum],
  ) -> PgResult<Option<PartitionTarget>> {
    if !self.is_partitioned() {
      return Ok(None);
    }
    let (store, projection) = view;
    let pair_li = image::parent_pairs(&self.table, store.meta(), projection, row);
    let (child_meta, child_store) =
      partition::resolve_target_partition(self.bridge, &self.table, &pair_li)?;
    let projection = image::child_projection(&self.table, &child_meta, &self.full_proj);
    Ok(Some(PartitionTarget {
      store: child_store,
      projection,
      fence: SchemaFence::from_meta(&child_meta),
    }))
  }

  fn is_partitioned(&self) -> bool {
    self.bridge.engine.tier2.is_partitioned(
      self.table.tenant_id,
      self.table.db_id,
      self.table.name.as_str(),
    )
  }

  /// Applies one row to every HNSW index of the table.
  ///
  /// A graph node is keyed by the stored handle, matching the backfill used by
  /// index build. The entry is moved out of the shared map while the KV write
  /// runs so no `RefCell` borrow is held across an `await`.
  async fn maintain_hnsw(
    &self,
    event: DmlEvent,
    handle: &Handle,
    img: &RowImage,
    col_pos_li: &[(ColId, usize)],
  ) -> PgResult<()> {
    let node = match handle {
      Handle::Int(value) => *value as u64,
      other => hash64(&other.encode_handle()),
    };
    let tier2 = &self.bridge.engine.tier2;
    let table_id = self.table.table_id.get();
    let vector_li: Vec<(ColId, &[f32])> = col_pos_li
      .iter()
      .filter_map(|(col_id, ord)| match img.val_li.get(*ord) {
        Some(OwnedDatum::Vector(vector)) => Some((*col_id, vector.as_slice())),
        _ => None,
      })
      .collect();
    let key_li: Vec<(u64, u64)> = tier2
      .hnsw_map
      .borrow()
      .keys()
      .filter(|(tid, _)| *tid == table_id)
      .copied()
      .collect();
    for key in key_li {
      let Some(mut entry) = tier2.hnsw_map.borrow_mut().remove(&key) else {
        continue;
      };
      let outcome = async {
        match event {
          DmlEvent::Delete => entry.index.mark_tombstone(node, self.bridge.budget).await?,
          DmlEvent::Insert | DmlEvent::Update => {
            let vector = vector_li
              .iter()
              .find(|(col_id, _)| *col_id == entry.col_id)
              .map(|(_, vector)| *vector);
            if let Some(vector) = vector {
              entry
                .index
                .put_node(node, vector, &[], self.bridge.budget)
                .await?;
              entry.index.enqueue(node, self.bridge.budget).await?;
              while entry
                .index
                .flush_delta(usize::MAX, self.bridge.budget)
                .await?
                > 0
              {}
            }
          }
        }
        Ok::<(), HnswError>(())
      }
      .await;
      tier2.hnsw_map.borrow_mut().insert(key, entry);
      outcome.map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    Ok(())
  }
}

impl DmlHostSpi for EmbedDmlHost<'_> {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> ExecResult<()> {
    constraint::validate_enum_not_null(self.bridge, &self.table, projection, row)
      .map_err(ExecError::Diag)
  }

  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> ExecResult<Handle> {
    if pk_col_li.is_empty() {
      return self.next_row_id();
    }
    let meta = store.meta();
    let mut value_li = Vec::with_capacity(pk_col_li.len());
    for col in pk_col_li {
      let Some(slot) = projection.iter().position(|item| item == col) else {
        return Err(ExecError::Invalid("primary key column is not projected"));
      };
      let Some(value) = row.get(slot) else {
        return Err(ExecError::Invalid(
          "primary key column is missing from the row",
        ));
      };
      if value.is_null() {
        // A primary key column is implicitly `NOT NULL`. Reporting it here
        // keeps the conflict probe from allocating a synthetic row id for a
        // row that can never be stored.
        let name = meta.column(*col).map_or("?", |column| column.name.as_str());
        return Err(ExecError::Diag(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!("null value in column \"{name}\" violates not-null constraint"),
          )
          .with_table(meta.name.as_str())
          .with_column(name),
        )));
      }
      value_li.push(value.clone());
    }
    let value_ref_li: Vec<&OwnedDatum> = value_li.iter().collect();
    if let Some(handle) = anydb_exec::encode_pk_handle_for_col_li(meta, pk_col_li, &value_ref_li) {
      return Ok(handle);
    }
    let pair_li: Vec<(ColId, OwnedDatum)> = pk_col_li.iter().copied().zip(value_li).collect();
    encode_pk_handle(meta, &pair_li).ok_or(ExecError::Invalid("unsupported primary key type"))
  }

  fn coerce_value(
    &self,
    store: &TableStore,
    col_id: ColId,
    value: OwnedDatum,
  ) -> ExecResult<OwnedDatum> {
    match store.meta().column(col_id) {
      Some(column) => coerce_for_column(column, value).map_err(ExecError::Diag),
      None => Ok(value),
    }
  }

  async fn find_partial_unique(
    &self,
    txn: &mut SqlTxn,
    probe: PartialUniqueProbe<'_>,
  ) -> ExecResult<Option<(Handle, bool)>> {
    if !partial_unique::has_partial_unique(&self.table) {
      return Ok(None);
    }
    let Some(mut host) = self.take_host() else {
      return Ok(None);
    };
    let (store, projection, row, exclude, target_col_li, arbiter_index_li) = probe;
    let pair_li = image::parent_pairs(&self.table, store.meta(), projection, row);
    let result = partial_unique::find_conflict(
      txn,
      &self.table,
      &pair_li,
      partial_unique::PartialReq {
        store,
        exclude,
        target_col_li,
        arbiter_index_li,
      },
      &mut host,
    )
    .await;
    self.put_host(host);
    result.map_err(ExecError::Diag)
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    Some(&self.table)
  }

  fn has_before_insert_trigger(&self) -> bool {
    self.has_trigger
  }

  fn has_partition_key(&self) -> bool {
    self.is_partitioned()
  }

  fn defer_default(
    &self,
    conflict: Option<&anydb_exec::ConflictSpec>,
    target: Option<&[ColId]>,
    projection: &[ColId],
    pk_col_li: &[ColId],
    col_id: ColId,
  ) -> bool {
    self.defer_autoid
      && !self.has_trigger
      && !self.is_partitioned()
      && DmlHost::new(&self.store).defer_default(conflict, target, projection, pk_col_li, col_id)
  }

  async fn eval_default(&mut self, expr: &str) -> ExecResult<Option<OwnedDatum>> {
    prefetch_default_nextval_li(self.bridge, expr)
      .await
      .map_err(ExecError::Diag)?;
    let Some(cell) = self.pl_host.as_ref() else {
      return Ok(None);
    };
    let mut guard = cell.borrow_mut();
    let Some(host) = guard.as_mut() else {
      return Ok(None);
    };
    let value = host
      .eval_row_expr(&self.table, expr, None, None)
      .map_err(pl_diag_err)
      .map_err(ExecError::Diag)?;
    Ok(Some(value))
  }

  async fn before_stmt(&mut self, event: DmlEvent) -> ExecResult<()> {
    self.fire_before_stmt(event).await.map_err(ExecError::Diag)
  }

  async fn before_row(
    &mut self,
    event: DmlEvent,
    row: &mut DataRow,
    old_row: Option<&[OwnedDatum]>,
    view: RowView<'_>,
  ) -> ExecResult<BeforeOutcome> {
    if !self.has_trigger {
      return Ok(BeforeOutcome::Keep);
    }
    // A `DELETE` trigger only observes `OLD`; the tier-2 layer dispatches it to
    // the delete chain and ignores the placeholder `NEW` image.
    let new_img = if event == DmlEvent::Delete {
      RowImage::new(Vec::new())
    } else {
      self.image_for(view, row)
    };
    let old_img = match event {
      DmlEvent::Insert => None,
      _ => old_row.map(|old| self.image_for(view, old)),
    };
    let target_col_li = self.trigger_target_col_li(event).to_vec();
    let Some(mut host) = self.take_host() else {
      return Ok(BeforeOutcome::Keep);
    };
    let fired = self
      .bridge
      .engine
      .tier2
      .fire_before_row(BeforeRowReq {
        table_id: self.table.table_id.get(),
        meta: &self.table,
        event: event_of(event),
        old: old_img.as_ref(),
        new: new_img,
        target_col_li: &target_col_li,
        host: &mut host,
        engine: self.bridge.engine,
        budget: self.bridge.budget,
        abort: self.bridge.abort,
      })
      .await;
    self.put_host(host);
    let action = fired.map_err(|err| ExecError::Diag(tier2_diag(err)))?;
    match action.action {
      Action::Skip => Ok(BeforeOutcome::Skip),
      Action::Continue => Ok(BeforeOutcome::Keep),
      Action::Proceed(rewritten) => {
        if event != DmlEvent::Delete {
          let (store, projection) = view;
          image::apply_image(&self.table, store.meta(), projection, &rewritten, row);
        }
        Ok(BeforeOutcome::Keep)
      }
    }
  }

  async fn compute_generated_col_li(
    &mut self,
    event: DmlEvent,
    row: &mut DataRow,
    view: RowView<'_>,
  ) -> ExecResult<()> {
    // A trigger-bearing table already recomputed generated columns inside the
    // tier-2 `BEFORE` chain, so running it again would duplicate the work.
    if !self.has_generated || event == DmlEvent::Delete || self.has_trigger {
      return Ok(());
    }
    let Some(cell) = self.pl_host.as_ref() else {
      return Ok(());
    };
    let mut img = self.image_for(view, row);
    let mut guard = cell.borrow_mut();
    let Some(host) = guard.as_mut() else {
      return Ok(());
    };
    recompute_generated_with_host(&self.table, &mut img, host)
      .map_err(|err| ExecError::Diag(tier2_diag(err)))?;
    drop(guard);
    let (store, projection) = view;
    image::apply_image(&self.table, store.meta(), projection, &img, row);
    Ok(())
  }

  async fn validate_check_constraint_li(
    &self,
    event: DmlEvent,
    row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<bool> {
    // The tier-2 `BEFORE` chain already revalidates `CHECK` constraints on the
    // rewritten image, so a trigger-bearing table must not evaluate them twice.
    if !self.has_check || event == DmlEvent::Delete || self.has_trigger {
      return Ok(true);
    }
    let Some(cell) = self.pl_host.as_ref() else {
      return Ok(true);
    };
    let img = self.image_for(view, row);
    let mut guard = cell.borrow_mut();
    let Some(host) = guard.as_mut() else {
      return Ok(true);
    };
    constraint::validate_check_li(&self.table, &img, host).map_err(ExecError::Diag)?;
    Ok(true)
  }

  async fn validate_fk(
    &mut self,
    event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<()> {
    if event == DmlEvent::Delete {
      return Ok(());
    }
    let (store, projection) = view;
    let pair_li = image::parent_pairs(&self.table, store.meta(), projection, new_row);
    let txn_rc = Rc::clone(&self.bridge.txn);
    let mut txn = txn_rc.lock().await;
    if !self.fk_li.is_empty() {
      constraint::validate_fk_li(self.bridge, &self.table, &self.fk_li, &pair_li, &mut txn)
        .await
        .map_err(ExecError::Diag)?;
    }
    Ok(())
  }

  fn route_partition(
    &self,
    _event: DmlEvent,
    row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<Option<PartitionTarget>> {
    self.route_target(view, row).map_err(ExecError::Diag)
  }

  async fn maintain_custom_index(
    &mut self,
    event: DmlEvent,
    handle: &Handle,
    store: &TableStore,
    _old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
  ) -> ExecResult<()> {
    if !self.has_gin && !self.has_hnsw {
      return Ok(());
    }
    let meta = store.meta();
    let projection = store.full_projection();
    let new_img = image::image_of(&self.table, meta, &projection, new_row);
    let col_pos_li = col_pos_map(&self.table);
    if self.has_gin {
      let table_id = self.table.table_id.get();
      let pending = Rc::clone(&self.bridge.gin_pending);
      let mut pending = pending.borrow_mut();
      match event {
        DmlEvent::Insert => {
          pending.stage_upsert(
            &self.bridge.engine.tier2,
            table_id,
            handle,
            &new_img.val_li,
            &col_pos_li,
          );
        }
        DmlEvent::Update => {
          pending.stage_delete(&self.bridge.engine.tier2, table_id, handle);
          pending.stage_upsert(
            &self.bridge.engine.tier2,
            table_id,
            handle,
            &new_img.val_li,
            &col_pos_li,
          );
        }
        DmlEvent::Delete => {
          pending.stage_delete(&self.bridge.engine.tier2, table_id, handle);
        }
      }
    }
    if self.has_hnsw {
      self
        .maintain_hnsw(event, handle, &new_img, &col_pos_li)
        .await
        .map_err(ExecError::Diag)?;
    }
    Ok(())
  }

  async fn capture_transition_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<()> {
    if !self.has_trigger {
      return Ok(());
    }
    let old_img = old_row.map(|row| self.image_for(view, row));
    let new_img = (event != DmlEvent::Delete).then(|| self.image_for(view, new_row));
    Tier2State::capture_transition_row(&mut self.capture, &mut self.spill, old_img, new_img)
      .await
      .map_err(|err| ExecError::Diag(Box::new(PgDiag::new(SQLSTATE_INTERNAL_ERROR, err))))?;
    Ok(())
  }

  async fn after_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<()> {
    self.affected_cnt = self.affected_cnt.saturating_add(1);
    if !self.has_trigger {
      return Ok(());
    }
    let old_img = old_row.map(|row| self.image_for(view, row));
    let new_img = (event != DmlEvent::Delete).then(|| self.image_for(view, new_row));
    self.after_row_li.push(trigger::AfterRowPending {
      event: event_of(event),
      old: old_img,
      new: new_img,
      target_col_li: self.trigger_target_col_li(event).to_vec(),
    });
    Ok(())
  }

  async fn after_stmt(&mut self, event: DmlEvent) -> ExecResult<()> {
    if !self.has_trigger {
      return Ok(());
    }
    let Some(mut host) = self.take_host() else {
      return Ok(());
    };
    let pending_li = take(&mut self.after_row_li);
    let result = async {
      trigger::flush_after_row_li(
        self.bridge,
        &self.table,
        &pending_li,
        &mut host,
        &mut self.capture,
        &mut self.spill,
      )
      .await
      .map_err(ExecError::Diag)?;
      self
        .bridge
        .engine
        .tier2
        .fire_statement_with_host(StmtTriggerReq {
          table_id: self.table.table_id.get(),
          meta: &self.table,
          event: event_of(event),
          timing: Timing::After,
          host: &mut host,
          capture: Some(&mut self.capture),
          spill: &mut self.spill,
          engine: self.bridge.engine,
          budget: self.bridge.budget,
          abort: self.bridge.abort,
        })
        .await
        .map_err(|err| ExecError::Diag(tier2_diag(err)))?;
      self.capture.clear(&mut self.spill).await.map_err(|err| {
        ExecError::Diag(Box::new(PgDiag::new(
          SQLSTATE_INTERNAL_ERROR,
          err.to_string(),
        )))
      })?;
      Ok::<(), ExecError>(())
    }
    .await;
    self.put_host(host);
    result
  }
}

/// Maps one host event onto the trigger event enum.
const fn event_of(event: DmlEvent) -> Event {
  match event {
    DmlEvent::Insert => Event::Insert,
    DmlEvent::Update => Event::Update,
    DmlEvent::Delete => Event::Delete,
  }
}
