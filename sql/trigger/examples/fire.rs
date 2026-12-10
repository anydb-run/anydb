//! Fires a `BEFORE UPDATE` row trigger and prints the revalidated row.
//!
//! Run with `cargo run -p anydb_trigger --example fire`.

use core::num::NonZeroU32;
use std::{
  error::Error as StdError,
  fmt,
  future::Future,
  io::{Write, stdout},
  pin::pin,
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
  Action, Enable, Error, Event, EventSet, HostFailure, IndexEntry, Level, ReplRole, RowImage,
  RowView, SpillHandle, StackGuard, Timing, TransitionSpill, TransitionTable, TriggerHost,
  TriggerMeta, TriggerRunner, TriggerSet,
};
use hipstr::LocalHipStr;

#[derive(Debug)]
struct DemoError;

impl fmt::Display for DemoError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("demo host failed")
  }
}

impl StdError for DemoError {}

impl HostFailure for DemoError {
  fn sqlstate(&self) -> &'static str {
    "XX000"
  }
}

#[derive(Default)]
struct MemorySpill {
  segment_li: Vec<Vec<u8>>,
}

impl TransitionSpill for MemorySpill {
  type Error = DemoError;

  async fn write(&mut self, raw: Vec<u8>) -> Result<SpillHandle, DemoError> {
    self.segment_li.push(raw);
    Ok(SpillHandle(self.segment_li.len() as u64 - 1))
  }

  async fn read(&self, handle: SpillHandle) -> Result<Vec<u8>, DemoError> {
    self
      .segment_li
      .get(handle.0 as usize)
      .cloned()
      .ok_or(DemoError)
  }

  async fn discard(&mut self, _handle: SpillHandle) -> Result<(), DemoError> {
    Ok(())
  }
}

/// Executor stand-in: recomputes `total = qty * 2` and accepts every check.
struct DemoHost;

impl TriggerHost for DemoHost {
  type Error = DemoError;

  async fn checkpoint(&mut self) -> Result<(), DemoError> {
    Ok(())
  }

  async fn eval_when(
    &mut self,
    _expr: &str,
    _old: Option<&RowImage>,
    _new: Option<&RowImage>,
  ) -> Result<bool, DemoError> {
    Ok(true)
  }

  async fn invoke_row<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    _trigger: &TriggerMeta,
    _event: Event,
    row: RowView<'_>,
    _transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<Option<RowImage>, DemoError> {
    Ok(row.new.cloned())
  }

  async fn invoke_statement<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    _trigger: &TriggerMeta,
    _event: Event,
    _transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<(), DemoError> {
    Ok(())
  }

  async fn recompute_generated(
    &mut self,
    meta: &TableMeta,
    row: &mut RowImage,
  ) -> Result<(), DemoError> {
    let qty = match row.get(meta, ColId::new(2)) {
      Some(OwnedDatum::Int4(value)) => *value,
      _ => return Ok(()),
    };
    if let Some(slot) = row.get_mut(meta, ColId::new(3)) {
      *slot = OwnedDatum::Int8(i64::from(qty) * 2);
    }
    Ok(())
  }

  async fn check_expr(&mut self, _expr_raw: &[u8], _row: &RowImage) -> Result<bool, DemoError> {
    Ok(true)
  }

  async fn index_entry(
    &mut self,
    _index: &IndexMeta,
    _row: &RowImage,
  ) -> Result<Option<IndexEntry>, DemoError> {
    Ok(None)
  }

  async fn route_partition(
    &mut self,
    _meta: &TableMeta,
    _row: &RowImage,
  ) -> Result<Option<TableId>, DemoError> {
    Ok(None)
  }
}

fn demo_table() -> TableMeta {
  let mut id = ColumnMeta::new(ColId::new(1), "id", SqlType::Int4);
  id.not_null = true;
  let qty = ColumnMeta::new(ColId::new(2), "qty", SqlType::Int4);
  let mut total = ColumnMeta::new(ColId::new(3), "total", SqlType::Int8);
  total.attgenerated = GeneratedKind::Stored;
  let check = ConstraintMeta {
    name: LocalHipStr::from("qty_positive"),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::Check,
    conenforced: true,
    conperiod: false,
    col_li: vec![ColId::new(2)],
    expr_raw: Some(vec![1]),
  };
  let index = IndexMeta::new(IndexId::new(7), "qty_idx", 700, vec![ColId::new(2)]);
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("item"),
    pg_oid: 16_384,
    phys_table_id: 1,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![id, qty, total],
    constraint_li: vec![check],
    foreign_key_li: Vec::new(),
    index_li: vec![index],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let mut context = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut context) {
      Poll::Ready(value) => return value,
      Poll::Pending => {}
    }
  }
}

fn main() -> Result<(), Error<DemoError>> {
  let meta = demo_table();
  let mut trigger = TriggerMeta::new(
    "bump_qty",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
    "bump_qty_fn",
  );
  trigger.enable = Enable::Origin;
  let set = TriggerSet::new(vec![trigger])?;

  let mut host = DemoHost;
  let mut spill = MemorySpill::default();
  let guard = StackGuard::new(64);
  let mut runner = TriggerRunner::<_, _, PgDialect>::new(
    &meta,
    &set,
    &mut host,
    &mut spill,
    &guard,
    ReplRole::Origin,
  );

  let old = RowImage::new(vec![
    OwnedDatum::Int4(1),
    OwnedDatum::Int4(2),
    OwnedDatum::Int8(4),
  ]);
  let new = RowImage::new(vec![
    OwnedDatum::Int4(1),
    OwnedDatum::Int4(3),
    OwnedDatum::Int8(4),
  ]);
  let action = block_on(runner.before_row(Event::Update, Some(&old), new, &[ColId::new(2)]))?;
  let mut out = stdout();
  let fired = set.phase(Timing::Before, Level::Row, Event::Update).len();
  let _ = writeln!(out, "fired {fired} BEFORE UPDATE row trigger");
  if let Action::Proceed(row) = action.action {
    let _ = writeln!(out, "new row: {:?}", row.val_li);
  }
  Ok(())
}
