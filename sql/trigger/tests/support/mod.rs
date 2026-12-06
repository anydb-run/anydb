//! Shared host, spill and catalog fixtures for the trigger integration tests.
#![expect(dead_code, reason = "shared test harness")]

use std::{
  error::Error as StdError,
  fmt,
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, GeneratedKind, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_sql_dialect::PgDialect;
use anydb_trigger::{
  Action, Error, Event, EventSet, HostFailure, IndexEntry, Level, ReplRole, RowAction, RowImage,
  RowView, SpillHandle, StackGuard, Timing, TransitionCapture, TransitionName, TransitionSpill,
  TransitionTable, TriggerHost, TriggerMeta, TriggerRunner, TriggerSet,
};
use hipstr::LocalHipStr;

/// Drives a `!Send` future with a no-op waker.
pub fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let mut context = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut context) {
      Poll::Ready(value) => return value,
      Poll::Pending => {}
    }
  }
}

/// Minimal host failure carrying a SQLSTATE.
#[derive(Debug, Clone, Copy)]
pub struct TestError {
  code: &'static str,
  text: &'static str,
}

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.text)
  }
}

impl StdError for TestError {}

impl HostFailure for TestError {
  fn sqlstate(&self) -> &'static str {
    self.code
  }
}

impl TestError {
  /// Builds one failure.
  pub fn new(code: &'static str, text: &'static str) -> Self {
    Self { code, text }
  }
}

/// In-memory spill device with injectable write failure.
#[derive(Default)]
pub struct TestSpill {
  pub segment_li: Vec<Vec<u8>>,
  pub released_li: Vec<SpillHandle>,
  pub fail_after: Option<usize>,
}

impl TransitionSpill for TestSpill {
  type Error = TestError;

  async fn write(&mut self, raw: Vec<u8>) -> Result<SpillHandle, TestError> {
    if self
      .fail_after
      .is_some_and(|limit| self.segment_li.len() >= limit)
    {
      return Err(TestError::new("XX000", "spill write failed"));
    }
    self.segment_li.push(raw);
    Ok(SpillHandle(self.segment_li.len() as u64 - 1))
  }

  async fn read(&self, handle: SpillHandle) -> Result<Vec<u8>, TestError> {
    self
      .segment_li
      .get(handle.0 as usize)
      .cloned()
      .ok_or_else(|| TestError::new("XX000", "missing spill segment"))
  }

  async fn discard(&mut self, handle: SpillHandle) -> Result<(), TestError> {
    self.released_li.push(handle);
    Ok(())
  }
}

/// Host double that records calls and can rewrite rows or route by a column.
pub struct MockHost {
  pub meta: TableMeta,
  pub call_li: Vec<(String, Event)>,
  pub seen_new_li: Vec<Option<RowImage>>,
  pub when_result: bool,
  pub rewrite: Option<RowImage>,
  pub return_null: bool,
  pub generated: Option<(usize, OwnedDatum)>,
  pub fail_check: bool,
  pub check_cnt: usize,
  pub index_cnt: usize,
  pub route: Option<TableId>,
  pub route_ord: Option<usize>,
  pub route_seen_li: Vec<Option<TableId>>,
  pub scanned_cnt: Option<usize>,
  pub guard: Option<Rc<StackGuard>>,
}

impl MockHost {
  /// Wraps one table descriptor.
  pub fn with_table(meta: TableMeta) -> Self {
    Self {
      meta,
      call_li: Vec::new(),
      seen_new_li: Vec::new(),
      when_result: true,
      rewrite: None,
      return_null: false,
      generated: None,
      fail_check: false,
      check_cnt: 0,
      index_cnt: 0,
      route: None,
      route_ord: None,
      route_seen_li: Vec::new(),
      scanned_cnt: None,
      guard: None,
    }
  }

  /// Names of the triggers that fired, in order.
  pub fn fired_name_li(&self) -> Vec<&str> {
    self.call_li.iter().map(|(name, _)| name.as_str()).collect()
  }

  fn route_of(&self, row: &RowImage) -> Option<TableId> {
    if let Some(ordinal) = self.route_ord {
      let raw = match row.val_li.get(ordinal) {
        Some(OwnedDatum::Int4(value)) => i64::from(*value),
        Some(OwnedDatum::Int8(value)) => *value,
        _ => return None,
      };
      return u64::try_from(raw)
        .ok()
        .filter(|raw| *raw > 0)
        .map(TableId::new);
    }
    self.route
  }

  async fn scan_transition<S: TransitionSpill>(
    &mut self,
    table: &TransitionTable<'_, S>,
  ) -> Result<usize, TestError> {
    let mut count = 0;
    if let Some(mut row_li) = table.old_row_iter() {
      while let Some(row) = row_li.next_row().await {
        row.map_err(|err| TestError::new(err.sqlstate(), "transition replay failed"))?;
        count += 1;
      }
    }
    if let Some(mut row_li) = table.new_row_iter() {
      while let Some(row) = row_li.next_row().await {
        row.map_err(|err| TestError::new(err.sqlstate(), "transition replay failed"))?;
        count += 1;
      }
    }
    Ok(count)
  }
}

impl TriggerHost for MockHost {
  type Error = TestError;

  async fn eval_when(
    &mut self,
    _expr: &str,
    _old: Option<&RowImage>,
    _new: Option<&RowImage>,
  ) -> Result<bool, TestError> {
    Ok(self.when_result)
  }

  async fn invoke_row<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    trigger: &TriggerMeta,
    event: Event,
    row: RowView<'_>,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<Option<RowImage>, TestError> {
    self.call_li.push((trigger.name.as_str().to_owned(), event));
    self.seen_new_li.push(row.new.cloned());
    if let Some(table) = transition {
      self.scanned_cnt = Some(self.scan_transition(table).await?);
    }
    if let Some(guard) = &self.guard
      && let Err(err) = guard.enter()
    {
      return Err(TestError::new(err.sqlstate(), "nested trigger"));
    }
    if self.return_null {
      return Ok(None);
    }
    match &self.rewrite {
      Some(rewritten) => Ok(Some(rewritten.clone())),
      None => Ok(row.new.or(row.old).cloned()),
    }
  }

  async fn invoke_statement<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    trigger: &TriggerMeta,
    event: Event,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<(), TestError> {
    self.call_li.push((trigger.name.as_str().to_owned(), event));
    let Some(table) = transition else {
      return Ok(());
    };
    self.scanned_cnt = Some(self.scan_transition(table).await?);
    Ok(())
  }

  async fn recompute_generated(
    &mut self,
    _meta: &TableMeta,
    row: &mut RowImage,
  ) -> Result<(), TestError> {
    if let Some((ordinal, value)) = &self.generated
      && let Some(slot) = row.val_li.get_mut(*ordinal)
    {
      *slot = value.clone();
    }
    Ok(())
  }

  async fn check_expr(&mut self, _expr_raw: &[u8], _row: &RowImage) -> Result<bool, TestError> {
    self.check_cnt += 1;
    Ok(!self.fail_check)
  }

  async fn index_entry(
    &mut self,
    index: &IndexMeta,
    row: &RowImage,
  ) -> Result<Option<IndexEntry>, TestError> {
    self.index_cnt += 1;
    let mut key = Vec::new();
    for &col_id in &index.key_col_li {
      match row.get(&self.meta, col_id) {
        Some(OwnedDatum::Int4(value)) => key.extend_from_slice(&value.to_le_bytes()),
        Some(OwnedDatum::Int8(value)) => key.extend_from_slice(&value.to_le_bytes()),
        Some(OwnedDatum::Text(value)) => key.extend_from_slice(value.as_bytes()),
        Some(OwnedDatum::Null) | None => {}
        Some(_) => key.push(1),
      }
    }
    Ok(Some(IndexEntry {
      key,
      value: Vec::new(),
    }))
  }

  async fn route_partition(
    &mut self,
    _meta: &TableMeta,
    row: &RowImage,
  ) -> Result<Option<TableId>, TestError> {
    let route = self.route_of(row);
    self.route_seen_li.push(route);
    Ok(route)
  }
}

/// Table, trigger set, host and spill bound to one test.
pub struct Fixture {
  pub meta: TableMeta,
  pub set: TriggerSet,
  pub host: MockHost,
  pub spill: TestSpill,
  pub guard: Rc<StackGuard>,
}

impl Fixture {
  /// Binds a fixture to a table descriptor and dispatch set.
  pub fn new(meta: TableMeta, set: TriggerSet) -> Self {
    let host = MockHost::with_table(meta.clone());
    Self {
      meta,
      set,
      host,
      spill: TestSpill::default(),
      guard: Rc::new(StackGuard::new(16)),
    }
  }

  /// Builds a runner borrowing this fixture.
  pub fn runner(&mut self, role: ReplRole) -> TriggerRunner<'_, MockHost, TestSpill, PgDialect> {
    TriggerRunner::<_, _, PgDialect>::new(
      &self.meta,
      &self.set,
      &mut self.host,
      &mut self.spill,
      &self.guard,
      role,
    )
  }

  pub fn before_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: RowImage,
    changed_col_li: &[ColId],
  ) -> Result<RowAction, Error<TestError>> {
    block_on(
      self
        .runner(ReplRole::Origin)
        .before_row(event, old, new, changed_col_li),
    )
  }

  pub fn before_row_as(
    &mut self,
    role: ReplRole,
    event: Event,
    old: Option<&RowImage>,
    new: RowImage,
    changed_col_li: &[ColId],
  ) -> Result<RowAction, Error<TestError>> {
    block_on(
      self
        .runner(role)
        .before_row(event, old, new, changed_col_li),
    )
  }

  pub fn before_delete(&mut self, old: &RowImage) -> Result<Action, Error<TestError>> {
    block_on(self.runner(ReplRole::Origin).before_delete(old))
  }

  pub fn after_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    target_col_li: &[ColId],
    capture: Option<&TransitionCapture>,
  ) -> Result<(), Error<TestError>> {
    block_on(
      self
        .runner(ReplRole::Origin)
        .after_row(event, old, new, target_col_li, capture),
    )
  }

  pub fn instead_of_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: Option<RowImage>,
  ) -> Result<Action, Error<TestError>> {
    block_on(
      self
        .runner(ReplRole::Origin)
        .instead_of_row(event, old, new),
    )
  }

  pub fn fire_statement(
    &mut self,
    timing: Timing,
    event: Event,
    changed_col_li: &[ColId],
    capture: Option<&TransitionCapture>,
  ) -> Result<(), Error<TestError>> {
    block_on(
      self
        .runner(ReplRole::Origin)
        .fire_statement(timing, event, changed_col_li, capture),
    )
  }

  pub fn capture_row(
    &mut self,
    capture: &mut TransitionCapture,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), Error<TestError>> {
    block_on(self.runner(ReplRole::Origin).capture_row(capture, old, new))
  }
}

/// Builds one catalog column.
pub fn col(col_id: u32, name: &str, pg_type: SqlType) -> ColumnMeta {
  ColumnMeta::new(ColId::new(col_id), name, pg_type)
}

/// Builds a table descriptor from its parts.
pub fn table_with(
  column_li: Vec<ColumnMeta>,
  constraint_li: Vec<ConstraintMeta>,
  index_li: Vec<IndexMeta>,
) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("t"),
    pg_oid: 16_384,
    phys_table_id: 1,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li,
    constraint_li,
    index_li,
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

/// Builds a constraint-free, index-free table.
pub fn table_meta(column_li: Vec<ColumnMeta>) -> TableMeta {
  table_with(column_li, Vec::new(), Vec::new())
}

/// Builds one trigger descriptor.
pub fn trg(name: &str, timing: Timing, level: Level, event_set: EventSet) -> TriggerMeta {
  TriggerMeta::new(name, timing, level, event_set, "trg_fn")
}

/// Builds transition aliases.
pub fn transition_alias(old: Option<&str>, new: Option<&str>) -> TransitionName {
  TransitionName {
    old: old.map(LocalHipStr::from),
    new: new.map(LocalHipStr::from),
  }
}

/// Table with a generated total and one plain index.
pub fn rewrite_table() -> TableMeta {
  let mut id = col(1, "id", SqlType::Int4);
  id.not_null = true;
  let qty = col(2, "qty", SqlType::Int4);
  let mut total = col(3, "total", SqlType::Int8);
  total.attgenerated = GeneratedKind::Stored;
  let name = col(4, "name", SqlType::Text);
  let check = ConstraintMeta {
    name: LocalHipStr::from("qty_positive"),
    pg_oid: 0,
    kind: ConstraintKind::Check,
    conenforced: true,
    conperiod: false,
    col_li: vec![ColId::new(2)],
    expr_raw: Some(vec![1]),
  };
  let index = IndexMeta::new(IndexId::new(7), "qty_idx", 700, vec![ColId::new(2)]);
  table_with(vec![id, qty, total, name], vec![check], vec![index])
}

/// Row matching [`rewrite_table`].
pub fn rewrite_row(qty: i32, total: i64, name: &str) -> RowImage {
  RowImage::new(vec![
    OwnedDatum::Int4(1),
    OwnedDatum::Int4(qty),
    OwnedDatum::Int8(total),
    OwnedDatum::Text(LocalHipStr::from(name)),
  ])
}
