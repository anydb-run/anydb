//! Configurable `DmlHostSpi` test double built on top of [`BaseHost`].

use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::rc::Rc;

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::{SchemaFence, TableMeta};
use anydb_exec::{
  BeforeOutcome, DataRow, DmlEvent, DmlHostSpi, IndexHandle, PartitionTarget, Result,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_store::{SqlTxn, TableStore};

use crate::support::BaseHost;

type ValidateRowFn = Box<dyn Fn(&[ColId], &[OwnedDatum]) -> Result<()>>;
type ResolveHandleFn =
  Box<dyn Fn(&TableStore, &[ColId], &[OwnedDatum], &[ColId]) -> Result<Option<Handle>>>;
type BeforeStmtFn = Box<dyn FnMut(DmlEvent) -> Result<()>>;
type BeforeRowFn = Box<
  dyn FnMut(
    DmlEvent,
    &mut DataRow,
    Option<&[OwnedDatum]>,
    (&TableStore, &[ColId]),
  ) -> Result<BeforeOutcome>,
>;
type EvalDefaultFn = Box<dyn FnMut(ColId, &str, bool) -> Result<Option<OwnedDatum>>>;
type ComputeGeneratedFn =
  Box<dyn FnMut(DmlEvent, &mut DataRow, (&TableStore, &[ColId])) -> Result<()>>;
type ValidateCheckFn =
  Box<dyn FnMut(DmlEvent, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<bool>>;
type ValidateFkFn = Box<
  dyn FnMut(DmlEvent, Option<&[OwnedDatum]>, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<()>,
>;
type RoutePartitionFn =
  Box<dyn Fn(DmlEvent, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<Option<PartitionTarget>>>;
type MaintainIndexFn = Box<
  dyn for<'a> FnMut(
    DmlEvent,
    IndexHandle<'a>,
    &TableStore,
    Option<&[OwnedDatum]>,
    &[OwnedDatum],
  ) -> Result<()>,
>;
type TransitionRowFn = Box<
  dyn FnMut(DmlEvent, Option<&[OwnedDatum]>, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<()>,
>;
type AfterRowFn = Box<
  dyn FnMut(DmlEvent, Option<&[OwnedDatum]>, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<()>,
>;
type AfterStmtFn = Box<dyn FnMut(DmlEvent) -> Result<()>>;

/// Single configurable `DmlHostSpi` test host shared by every DML test.
pub struct TestDmlHost {
  inner: BaseHost<ScopedMemKvStore>,
  before_insert_trigger: bool,
  partition_key: bool,
  on_validate_row: Option<ValidateRowFn>,
  on_resolve_handle: Option<ResolveHandleFn>,
  on_before_stmt: Option<BeforeStmtFn>,
  on_before_row: Option<BeforeRowFn>,
  on_eval_default: Option<EvalDefaultFn>,
  on_compute_generated: Option<ComputeGeneratedFn>,
  on_validate_check: Option<ValidateCheckFn>,
  on_validate_fk: Option<ValidateFkFn>,
  on_route_partition: Option<RoutePartitionFn>,
  on_maintain_index: Option<MaintainIndexFn>,
  on_capture_transition: Option<TransitionRowFn>,
  on_after_row: Option<AfterRowFn>,
  on_after_stmt: Option<AfterStmtFn>,
  track_predicate_epoch: bool,
}

impl TestDmlHost {
  /// Creates a test host delegating every hook to [`BaseHost`].
  #[must_use]
  pub fn new(meta: TableMeta) -> Self {
    Self {
      inner: BaseHost::new(meta),
      before_insert_trigger: false,
      partition_key: false,
      on_validate_row: None,
      on_resolve_handle: None,
      on_before_stmt: None,
      on_before_row: None,
      on_eval_default: None,
      on_compute_generated: None,
      on_validate_check: None,
      on_validate_fk: None,
      on_route_partition: None,
      on_maintain_index: None,
      on_capture_transition: None,
      on_after_row: None,
      on_after_stmt: None,
      track_predicate_epoch: false,
    }
  }

  /// Sets whether `has_before_insert_trigger` reports `true`.
  #[must_use]
  pub const fn with_before_insert_trigger(mut self, flag: bool) -> Self {
    self.before_insert_trigger = flag;
    self
  }

  /// Sets whether `has_partition_key` reports `true`.
  #[must_use]
  pub const fn with_partition_key(mut self, flag: bool) -> Self {
    self.partition_key = flag;
    self
  }

  /// Allocates monotonic synthetic `Handle::Int` values when `pk_col_li` is empty.
  #[must_use]
  pub fn with_synthetic_pk(mut self, start_id: i64) -> Self {
    let next_id = Cell::new(start_id);
    self.on_resolve_handle = Some(Box::new(move |_store, _proj, _row, pk_col_li| {
      if pk_col_li.is_empty() {
        let id = next_id.get();
        next_id.set(id.saturating_add(1));
        return Ok(Some(Handle::Int(id)));
      }
      Ok(None)
    }));
    self
  }

  /// Routes every row to `target` with `handle_col` and an optional custom projection.
  #[must_use]
  pub fn with_fixed_partition(
    mut self,
    target: TableMeta,
    handle_col: ColId,
    projection: Option<Vec<ColId>>,
  ) -> Self {
    self.on_route_partition = Some(Box::new(move |_event, _row, _view| {
      let store = TableStore::new(target.clone(), handle_col)?;
      let proj = projection
        .clone()
        .unwrap_or_else(|| store.full_projection());
      Ok(Some(PartitionTarget {
        store,
        projection: proj,
        fence: SchemaFence::from_meta(&target),
      }))
    }));
    self
  }

  /// Overrides `validate_row`.
  #[must_use]
  pub fn on_validate_row(
    mut self,
    f: impl Fn(&[ColId], &[OwnedDatum]) -> Result<()> + 'static,
  ) -> Self {
    self.on_validate_row = Some(Box::new(f));
    self
  }

  /// Overrides `eval_default`.
  #[must_use]
  pub fn on_eval_default(
    mut self,
    f: impl FnMut(ColId, &str, bool) -> Result<Option<OwnedDatum>> + 'static,
  ) -> Self {
    self.on_eval_default = Some(Box::new(f));
    self
  }

  /// Overrides `compute_generated_col_li`.
  #[must_use]
  pub fn on_compute_generated(
    mut self,
    f: impl FnMut(DmlEvent, &mut DataRow, (&TableStore, &[ColId])) -> Result<()> + 'static,
  ) -> Self {
    self.on_compute_generated = Some(Box::new(f));
    self
  }

  /// Overrides `validate_check_constraint_li`.
  #[must_use]
  pub fn on_validate_check(
    mut self,
    f: impl FnMut(DmlEvent, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<bool> + 'static,
  ) -> Self {
    self.on_validate_check = Some(Box::new(f));
    self
  }

  /// Overrides `validate_fk`.
  #[must_use]
  pub fn on_validate_fk(
    mut self,
    f: impl FnMut(DmlEvent, Option<&[OwnedDatum]>, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<()>
    + 'static,
  ) -> Self {
    self.on_validate_fk = Some(Box::new(f));
    self
  }

  /// Overrides `route_partition`.
  #[must_use]
  pub fn on_route_partition(
    mut self,
    f: impl Fn(DmlEvent, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<Option<PartitionTarget>>
    + 'static,
  ) -> Self {
    self.on_route_partition = Some(Box::new(f));
    self
  }

  /// Overrides `maintain_custom_index`.
  #[must_use]
  pub fn on_maintain_index(
    mut self,
    f: impl for<'a> FnMut(
      DmlEvent,
      IndexHandle<'a>,
      &TableStore,
      Option<&[OwnedDatum]>,
      &[OwnedDatum],
    ) -> Result<()>
    + 'static,
  ) -> Self {
    self.on_maintain_index = Some(Box::new(f));
    self
  }

  /// Overrides `before_row`.
  #[must_use]
  pub fn on_before_row(
    mut self,
    f: impl FnMut(
      DmlEvent,
      &mut DataRow,
      Option<&[OwnedDatum]>,
      (&TableStore, &[ColId]),
    ) -> Result<BeforeOutcome>
    + 'static,
  ) -> Self {
    self.on_before_row = Some(Box::new(f));
    self
  }

  /// Enables production-style table-scope predicate epoch tracking.
  #[must_use]
  pub const fn with_predicate_epoch_tracking(mut self) -> Self {
    self.track_predicate_epoch = true;
    self
  }

  /// Overrides `capture_transition_row`.
  #[must_use]
  pub fn on_capture_transition(
    mut self,
    f: impl FnMut(DmlEvent, Option<&[OwnedDatum]>, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<()>
    + 'static,
  ) -> Self {
    self.on_capture_transition = Some(Box::new(f));
    self
  }

  /// Overrides `after_row`.
  #[must_use]
  pub fn on_after_row(
    mut self,
    f: impl FnMut(DmlEvent, Option<&[OwnedDatum]>, &[OwnedDatum], (&TableStore, &[ColId])) -> Result<()>
    + 'static,
  ) -> Self {
    self.on_after_row = Some(Box::new(f));
    self
  }

  /// Builds a lifecycle-recording host with `nextval` default evaluation.
  #[must_use]
  pub fn recording(
    meta: TableMeta,
    log: Rc<RefCell<Vec<&'static str>>>,
    before_trigger: bool,
    partition_key: bool,
    default_seq: Rc<Cell<u64>>,
  ) -> Self {
    let mut host = Self::new(meta)
      .with_before_insert_trigger(before_trigger)
      .with_partition_key(partition_key);
    let log_bs = Rc::clone(&log);
    host.on_before_stmt = Some(Box::new(move |_| {
      log_bs.borrow_mut().push("before_stmt");
      Ok(())
    }));
    let log_br = Rc::clone(&log);
    host.on_before_row = Some(Box::new(move |_, _, _, _| {
      log_br.borrow_mut().push("before_row");
      Ok(BeforeOutcome::Keep)
    }));
    let log_gen = Rc::clone(&log);
    host.on_compute_generated = Some(Box::new(move |_, _, _| {
      log_gen.borrow_mut().push("generated");
      Ok(())
    }));
    let log_chk = Rc::clone(&log);
    host.on_validate_check = Some(Box::new(move |_, _, _| {
      log_chk.borrow_mut().push("check");
      Ok(true)
    }));
    let log_fk = Rc::clone(&log);
    host.on_validate_fk = Some(Box::new(move |_, _, _, _| {
      log_fk.borrow_mut().push("fk");
      Ok(())
    }));
    let log_rt = Rc::clone(&log);
    host.on_route_partition = Some(Box::new(move |_, _, _| {
      log_rt.borrow_mut().push("route");
      Ok(None)
    }));
    let log_idx = Rc::clone(&log);
    host.on_maintain_index = Some(Box::new(move |_, _, _, _, _| {
      log_idx.borrow_mut().push("index");
      Ok(())
    }));
    let log_ar = Rc::clone(&log);
    host.on_after_row = Some(Box::new(move |_, _, _, _| {
      log_ar.borrow_mut().push("after_row");
      Ok(())
    }));
    let log_as = log;
    host.on_after_stmt = Some(Box::new(move |_| {
      log_as.borrow_mut().push("after_stmt");
      Ok(())
    }));
    host.on_eval_default = Some(Box::new(move |_, expr, _| {
      if !expr.to_ascii_lowercase().contains("nextval") {
        return Ok(None);
      }
      let value = default_seq.get().saturating_add(1);
      default_seq.set(value);
      Ok(Some(OwnedDatum::Int8(
        i64::try_from(value).unwrap_or(i64::MAX),
      )))
    }));
    host
  }
}

impl DmlHostSpi<ScopedMemKvStore> for TestDmlHost {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> Result<()> {
    if let Some(f) = &self.on_validate_row {
      f(projection, row)?;
    }
    self.inner.validate_row(projection, row)
  }

  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> Result<Handle> {
    if let Some(f) = &self.on_resolve_handle
      && let Some(handle) = f(store, projection, row, pk_col_li)?
    {
      return Ok(handle);
    }
    self.inner.resolve_handle(store, projection, row, pk_col_li)
  }

  fn coerce_value(
    &self,
    store: &TableStore,
    col_id: ColId,
    value: OwnedDatum,
  ) -> Result<OwnedDatum> {
    self.inner.coerce_value(store, col_id, value)
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    self.inner.target_meta()
  }

  fn track_predicate_epoch(
    &self,
    txn: &mut SqlTxn<ScopedMemKvStore>,
    store: &TableStore,
  ) -> impl Future<Output = Result<()>> {
    let target = self
      .track_predicate_epoch
      .then(|| store.meta().phys_table_id);
    async move {
      if let Some(phys_table_id) = target
        && txn.isolation().is_serializable()
      {
        txn.track_range_epoch(phys_table_id, &[], &[]).await?;
      }
      Ok(())
    }
  }

  fn has_before_insert_trigger(&self) -> bool {
    self.before_insert_trigger
  }

  fn has_partition_key(&self) -> bool {
    self.partition_key
  }

  async fn eval_default(
    &mut self,
    col_id: ColId,
    expr: &str,
    generated: bool,
  ) -> Result<Option<OwnedDatum>> {
    if let Some(f) = &mut self.on_eval_default {
      return f(col_id, expr, generated);
    }
    self.inner.eval_default(col_id, expr, generated).await
  }

  async fn before_stmt(&mut self, event: DmlEvent) -> Result<()> {
    if let Some(f) = &mut self.on_before_stmt {
      return f(event);
    }
    self.inner.before_stmt(event).await
  }

  async fn before_row(
    &mut self,
    event: DmlEvent,
    row: &mut DataRow,
    old_row: Option<&[OwnedDatum]>,
    view: (&TableStore, &[ColId]),
  ) -> Result<BeforeOutcome> {
    if let Some(f) = &mut self.on_before_row {
      return f(event, row, old_row, view);
    }
    self.inner.before_row(event, row, old_row, view).await
  }

  async fn compute_generated_col_li(
    &mut self,
    event: DmlEvent,
    row: &mut DataRow,
    view: (&TableStore, &[ColId]),
  ) -> Result<()> {
    if let Some(f) = &mut self.on_compute_generated {
      return f(event, row, view);
    }
    self.inner.compute_generated_col_li(event, row, view).await
  }

  async fn validate_check_constraint_li(
    &mut self,
    event: DmlEvent,
    row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> Result<bool> {
    if let Some(f) = &mut self.on_validate_check {
      return f(event, row, view);
    }
    self
      .inner
      .validate_check_constraint_li(event, row, view)
      .await
  }

  fn fk_enabled(&self) -> bool {
    self.on_validate_fk.is_some() || self.inner.fk_enabled()
  }

  async fn validate_fk(
    &mut self,
    event: DmlEvent,
    old_row: Option<(&Handle, &[OwnedDatum])>,
    new_row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> Result<()> {
    if let Some(f) = &mut self.on_validate_fk {
      return f(event, old_row.map(|(_, row)| row), new_row, view);
    }
    self.inner.validate_fk(event, old_row, new_row, view).await
  }

  fn route_partition(
    &self,
    event: DmlEvent,
    row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> Result<Option<PartitionTarget>> {
    if let Some(f) = &self.on_route_partition {
      return f(event, row, view);
    }
    self.inner.route_partition(event, row, view)
  }

  async fn maintain_custom_index(
    &mut self,
    event: DmlEvent,
    handle: IndexHandle<'_>,
    store: &TableStore,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
  ) -> Result<()> {
    if let Some(f) = &mut self.on_maintain_index {
      return f(event, handle, store, old_row, new_row);
    }
    self
      .inner
      .maintain_custom_index(event, handle, store, old_row, new_row)
      .await
  }

  async fn capture_transition_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> Result<()> {
    if let Some(f) = &mut self.on_capture_transition {
      return f(event, old_row, new_row, view);
    }
    self
      .inner
      .capture_transition_row(event, old_row, new_row, view)
      .await
  }

  async fn after_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> Result<()> {
    if let Some(f) = &mut self.on_after_row {
      return f(event, old_row, new_row, view);
    }
    self.inner.after_row(event, old_row, new_row, view).await
  }

  async fn after_stmt(&mut self, event: DmlEvent) -> Result<()> {
    if let Some(f) = &mut self.on_after_stmt {
      return f(event);
    }
    self.inner.after_stmt(event).await
  }
}
