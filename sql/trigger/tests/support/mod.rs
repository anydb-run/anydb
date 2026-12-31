//! Host, spill and fixture doubles used by every trigger integration test.

use std::{
  error::Error as StdError,
  fmt,
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, ConstraintMeta, IndexMeta, ReplicaIdentity, TableMeta};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::PgDialect;
use anydb_trigger::{
  Event, EventSet, HostFailure, Level, ReplRole, RowImage, RowView, SpillHandle, StackGuard,
  Timing, TransitionSpill, TransitionTable, TriggerHost, TriggerMeta, TriggerRunner, TriggerSet,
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

/// In-memory spill device with injectable write, read, and discard failures.
#[derive(Default)]
pub struct TestSpill {
  pub segment_li: Vec<Vec<u8>>,
  pub released_li: Vec<SpillHandle>,
  pub fail_after: Option<usize>,
  pub fail_read_handle: Option<SpillHandle>,
  pub fail_discard_handle: Option<SpillHandle>,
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
    if self.fail_read_handle == Some(handle) {
      return Err(TestError::new("XX000", "injected spill read failure"));
    }
    self
      .segment_li
      .get(handle.0 as usize)
      .cloned()
      .ok_or_else(|| TestError::new("XX000", "missing spill segment"))
  }

  async fn discard(&mut self, handle: SpillHandle) -> Result<(), TestError> {
    if self.fail_discard_handle == Some(handle) {
      return Err(TestError::new("XX000", "injected spill discard failure"));
    }
    self.released_li.push(handle);
    Ok(())
  }
}

/// Row rewrite callback used by `BEFORE` chaining tests.
pub type RewriteFn = fn(&RowImage) -> RowImage;

/// Host double that records calls and can rewrite or suppress rows.
pub struct MockHost {
  pub call_li: Vec<(String, Event)>,
  pub seen_new_li: Vec<Option<RowImage>>,
  pub when_result: bool,
  pub rewrite: Option<RowImage>,
  pub rewrite_fn: Option<RewriteFn>,
  pub return_null: bool,
  pub scanned_cnt: Option<usize>,
  pub guard: Option<Rc<StackGuard>>,
}

impl MockHost {
  /// Wraps one table descriptor.
  pub fn with_table(_meta: TableMeta) -> Self {
    Self {
      call_li: Vec::new(),
      seen_new_li: Vec::new(),
      when_result: true,
      rewrite: None,
      rewrite_fn: None,
      return_null: false,
      scanned_cnt: None,
      guard: None,
    }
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

  async fn checkpoint(&mut self) -> Result<(), TestError> {
    Ok(())
  }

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
    if let Some(rewrite_fn) = self.rewrite_fn {
      return Ok(row.new.map(rewrite_fn));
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
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("t"),
    pg_oid: 16_384,
    phys_table_id: 1,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li,
    foreign_key_li: Vec::new(),
    index_li,
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

/// Builds one trigger descriptor.
pub fn trg(name: &str, timing: Timing, level: Level, event_set: EventSet) -> TriggerMeta {
  TriggerMeta::new(name, timing, level, event_set, "trg_fn")
}
