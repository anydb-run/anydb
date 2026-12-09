//! Thin `DmlHostSpi` adapter over the embedded engine's session services.

use core::{
  cell::{Cell, RefCell},
  mem::take,
};

use anydb_exec::{
  BeforeOutcome, DmlHost, DmlHostSpi, Error as ExecError, PartitionTarget, Result as ExecResult,
};

use super::*;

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
  /// Shared update used to absorb a text-predicate `ON CONFLICT` row.
  ConflictUpdate,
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
  row_meta: RefCell<TableMeta>,
  row_proj: RefCell<Vec<ColId>>,
  row_old_row: RefCell<DataRow>,
  row_old_handle: RefCell<Option<Handle>>,
  fired_stmt: bool,
  route_pending: Cell<bool>,
  affected_cnt: usize,
  has_trigger: bool,
  has_gin: bool,
  has_generated: bool,
  has_check: bool,
  has_partial_unique: bool,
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
    let has_default = table.column_li.iter().any(|column| {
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
      full_proj: full_proj.clone(),
      row_proj: RefCell::new(full_proj),
      row_meta: RefCell::new(table.clone()),
      table,
      store,
      kind,
      target_col_li,
      conflict_update_col_li,
      row_id_li,
      row_id_pos: Cell::new(0),
      defer_autoid,
      row_old_row: RefCell::new(Vec::new()),
      row_old_handle: RefCell::new(None),
      fired_stmt: false,
      route_pending: Cell::new(false),
      affected_cnt: 0,
      has_trigger,
      has_gin,
      has_generated,
      has_check,
      has_partial_unique,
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
    if !self.has_trigger || matches!(self.kind, HostKind::Merge | HostKind::ConflictUpdate) {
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

  /// Layout of the row a hook observes for one event.
  fn hook_layout(&self, event: DmlEvent) -> (TableMeta, Vec<ColId>) {
    match (self.kind, event) {
      (HostKind::Insert, DmlEvent::Insert)
      | (HostKind::Insert, DmlEvent::Update)
      | (HostKind::ConflictUpdate, _)
      | (HostKind::Merge, DmlEvent::Insert) => (self.table.clone(), self.full_proj.clone()),
      _ => (
        self.row_meta.borrow().clone(),
        self.row_proj.borrow().clone(),
      ),
    }
  }

  /// Columns a row trigger must report as modified.
  fn trigger_target_col_li(&self, event: DmlEvent) -> &[ColId] {
    match (self.kind, event) {
      (HostKind::Insert | HostKind::ConflictUpdate, DmlEvent::Update) => {
        &self.conflict_update_col_li
      }
      (HostKind::Update, DmlEvent::Update) => &self.target_col_li,
      _ => &[],
    }
  }

  fn image_for(&self, event: DmlEvent, row: &[OwnedDatum]) -> RowImage {
    let (meta, proj) = self.hook_layout(event);
    image::image_of(&self.table, &meta, &proj, row)
  }

  fn old_image(&self, event: DmlEvent, new: &RowImage) -> Option<RowImage> {
    if event == DmlEvent::Insert {
      return None;
    }
    let old = self.row_old_row.borrow();
    if old.is_empty() {
      // A conflict `UPDATE` reaches the row trigger without a prior scan; the
      // shared executor does not expose the pre-statement image, so reuse the
      // proposed row instead of failing the trigger shape check.
      return Some(new.clone());
    }
    Some(image::image_of(
      &self.table,
      &self.table,
      &self.full_proj,
      &old,
    ))
  }

  /// Resolves the physical leaf a row must be written to.
  fn route_target(
    &self,
    meta: &TableMeta,
    proj: &[ColId],
    row: &[OwnedDatum],
  ) -> PgResult<Option<PartitionTarget>> {
    if !self.is_partitioned() {
      return Ok(None);
    }
    let pairs = image::parent_pairs(&self.table, meta, proj, row);
    let (child_meta, child_store) =
      partition::resolve_target_partition(self.bridge, &self.table, &pairs)?;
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

  fn update_row_meta(&self, target: Option<&PartitionTarget>) {
    let (meta, proj) = match target {
      Some(target) => (target.store.meta().clone(), target.store.full_projection()),
      None => (self.table.clone(), self.full_proj.clone()),
    };
    *self.row_meta.borrow_mut() = meta;
    *self.row_proj.borrow_mut() = proj;
  }

  fn record_route_old(&self, row: &[OwnedDatum]) {
    let width = self.full_proj.len();
    let values = row.get(..width).unwrap_or(row);
    *self.row_old_row.borrow_mut() = values.to_vec();
    let pairs: Vec<(ColId, OwnedDatum)> = self
      .full_proj
      .iter()
      .copied()
      .zip(values.iter().cloned())
      .collect();
    *self.row_old_handle.borrow_mut() = encode_pk_handle(&self.table, &pairs);
  }
}

impl DmlHostSpi for EmbedDmlHost<'_> {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> ExecResult<()> {
    constraint::validate_enum_not_null(self.bridge, &self.table, projection, row)
      .map_err(ExecError::Diag)
  }

  fn resolve_handle(
    &self,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> ExecResult<Handle> {
    if pk_col_li.is_empty() {
      return self.next_row_id();
    }
    let mut values = Vec::with_capacity(pk_col_li.len());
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
        let name = self
          .table
          .column(*col)
          .map_or("?", |column| column.name.as_str());
        return Err(ExecError::Diag(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!("null value in column \"{name}\" violates not-null constraint"),
          )
          .with_table(self.table.name.as_str())
          .with_column(name),
        )));
      }
      values.push(value.clone());
    }
    let value_ref_li: Vec<&OwnedDatum> = values.iter().collect();
    if let Some(handle) =
      anydb_exec::encode_pk_handle_for_col_li(&self.table, pk_col_li, &value_ref_li)
    {
      return Ok(handle);
    }
    let pairs: Vec<(ColId, OwnedDatum)> = pk_col_li.iter().copied().zip(values).collect();
    encode_pk_handle(&self.table, &pairs).ok_or(ExecError::Invalid("unsupported primary key type"))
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

  async fn before_row(&mut self, event: DmlEvent, row: &mut DataRow) -> ExecResult<BeforeOutcome> {
    if !self.has_trigger || self.kind == HostKind::Merge {
      return Ok(BeforeOutcome::Keep);
    }
    let new_img = self.image_for(event, row);
    let old_img = self.old_image(event, &new_img);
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
          let (meta, proj) = self.hook_layout(event);
          image::apply_image(&self.table, &meta, &proj, &rewritten, row);
        }
        Ok(BeforeOutcome::Keep)
      }
    }
  }

  async fn compute_generated_col_li(
    &mut self,
    event: DmlEvent,
    row: &mut DataRow,
  ) -> ExecResult<()> {
    if !self.has_generated || event == DmlEvent::Delete {
      return Ok(());
    }
    let Some(cell) = self.pl_host.as_ref() else {
      return Ok(());
    };
    let (meta, proj) = self.hook_layout(event);
    let mut img = image::image_of(&self.table, &meta, &proj, row);
    let mut guard = cell.borrow_mut();
    let Some(host) = guard.as_mut() else {
      return Ok(());
    };
    recompute_generated_with_host(&self.table, &mut img, host)
      .map_err(|err| ExecError::Diag(tier2_diag(err)))?;
    drop(guard);
    image::apply_image(&self.table, &meta, &proj, &img, row);
    Ok(())
  }

  async fn validate_check_constraint_li(
    &self,
    event: DmlEvent,
    row: &[OwnedDatum],
  ) -> ExecResult<bool> {
    if !self.has_check || event == DmlEvent::Delete {
      return Ok(true);
    }
    let Some(cell) = self.pl_host.as_ref() else {
      return Ok(true);
    };
    let img = self.image_for(event, row);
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
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
  ) -> ExecResult<()> {
    if event == DmlEvent::Delete {
      return Ok(());
    }
    let (meta, proj) = self.hook_layout(event);
    let pairs = image::parent_pairs(&self.table, &meta, &proj, new_row);
    let exclude = old_row
      .map(|old| image::parent_pairs(&self.table, &meta, &proj, old))
      .and_then(|old| encode_pk_handle(&self.table, &old));
    let txn_rc = Rc::clone(&self.bridge.txn);
    let mut txn = txn_rc.lock().await;
    if !self.fk_li.is_empty() {
      constraint::validate_fk_li(self.bridge, &self.table, &self.fk_li, &pairs, &mut txn)
        .await
        .map_err(ExecError::Diag)?;
    }
    if self.has_partial_unique {
      let Some(mut host) = self.take_host() else {
        return Ok(());
      };
      let result = match event {
        DmlEvent::Insert => {
          partial_unique::check_insert_partial_unique(&self.store, &pairs, &mut host, &mut txn)
            .await
        }
        DmlEvent::Update => {
          partial_unique::check_update_partial_unique(
            &self.store,
            &pairs,
            exclude.as_ref(),
            &mut host,
            &mut txn,
          )
          .await
        }
        DmlEvent::Delete => Ok(()),
      };
      self.put_host(host);
      result.map_err(ExecError::Diag)?;
    }
    Ok(())
  }

  fn route_partition(
    &self,
    event: DmlEvent,
    row: &[OwnedDatum],
  ) -> ExecResult<Option<PartitionTarget>> {
    let base_only = matches!(
      (self.kind, event),
      (HostKind::Insert, _)
        | (HostKind::ConflictUpdate, _)
        | (HostKind::Merge, DmlEvent::Insert)
        | (HostKind::Merge, DmlEvent::Delete)
    );
    let src_meta = self.row_meta.borrow().clone();
    let src_proj = self.row_proj.borrow().clone();
    let has_src = src_meta.table_id != self.table.table_id;
    if base_only || !has_src {
      let target = self
        .route_target(&self.table, &self.full_proj, row)
        .map_err(ExecError::Diag)?;
      if !base_only {
        self.record_route_old(row);
        self.update_row_meta(target.as_ref());
        self.route_pending.set(true);
      }
      return Ok(target);
    }
    let base = self.route_target(&self.table, &self.full_proj, row);
    let src = self.route_target(&src_meta, &src_proj, row);
    match (base, src) {
      (Ok(target), Err(_)) => {
        self.record_route_old(row);
        self.update_row_meta(target.as_ref());
        self.route_pending.set(true);
        Ok(target)
      }
      (Err(_), Ok(target)) => {
        self.route_pending.set(false);
        Ok(target)
      }
      (Ok(target), Ok(_)) if !self.route_pending.get() => {
        self.record_route_old(row);
        self.update_row_meta(target.as_ref());
        self.route_pending.set(true);
        Ok(target)
      }
      (Ok(_), Ok(target)) => {
        self.route_pending.set(false);
        Ok(target)
      }
      (Err(err), Err(_)) => Err(ExecError::Diag(err)),
    }
  }

  async fn maintain_custom_index(
    &mut self,
    event: DmlEvent,
    handle: &Handle,
    store: &TableStore,
    _old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
  ) -> ExecResult<()> {
    if !self.has_gin {
      return Ok(());
    }
    let meta = store.meta();
    let projection = store.full_projection();
    let new_img = image::image_of(&self.table, meta, &projection, new_row);
    let col_pos_li = col_pos_map(&self.table);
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
    Ok(())
  }

  async fn capture_transition_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
  ) -> ExecResult<()> {
    if !self.has_trigger || self.kind == HostKind::Merge {
      return Ok(());
    }
    let old_img = old_row.map(|row| self.image_for(event, row));
    let new_img = (event != DmlEvent::Delete).then(|| self.image_for(event, new_row));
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
  ) -> ExecResult<()> {
    self.affected_cnt = self.affected_cnt.saturating_add(1);
    if !self.has_trigger || self.kind == HostKind::Merge {
      return Ok(());
    }
    let old_img = old_row.map(|row| self.image_for(event, row));
    let new_img = (event != DmlEvent::Delete).then(|| self.image_for(event, new_row));
    self.after_row_li.push(trigger::AfterRowPending {
      event: event_of(event),
      old: old_img,
      new: new_img,
      target_col_li: self.trigger_target_col_li(event).to_vec(),
    });
    Ok(())
  }

  async fn after_stmt(&mut self, event: DmlEvent) -> ExecResult<()> {
    if !self.has_trigger || matches!(self.kind, HostKind::Merge | HostKind::ConflictUpdate) {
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
