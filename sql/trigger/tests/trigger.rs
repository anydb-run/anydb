//! End-to-end coverage of dispatch, row revalidation, transition spill,
//! replication roles, command visibility and the recursion guard.

use std::{
  error::Error as StdError,
  fmt,
  future::Future,
  pin::pin,
  rc::Rc,
  str::FromStr,
  task::{Context, Poll, Waker},
};

use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, SqlDecimal, SqlInterval, SqlType,
  TableId, TenantId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, GeneratedKind, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_sql_dialect::PgDialect;
use anydb_trigger::{
  Action, CommandId, CommandTracker, Enable, Error, Event, EventSet, HostFailure, Level, ReplRole,
  RowAction, RowImage, SpillHandle, StackGuard, Timing, TransitionBuffer, TransitionCapture,
  TransitionName, TransitionSpill, TransitionTable, TriggerHost, TriggerMask, TriggerMeta,
  TriggerRunner, TriggerSet, visible_to,
};
use hipstr::{LocalHipByt, LocalHipStr};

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

#[derive(Debug, Clone, Copy)]
struct TestError {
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
  fn new(code: &'static str, text: &'static str) -> Self {
    Self { code, text }
  }
}

#[derive(Default)]
struct TestSpill {
  segment_li: Vec<Vec<u8>>,
  released_li: Vec<SpillHandle>,
}

impl TransitionSpill for TestSpill {
  type Error = TestError;

  async fn write(&mut self, raw: &[u8]) -> Result<SpillHandle, TestError> {
    self.segment_li.push(raw.to_vec());
    Ok(SpillHandle(self.segment_li.len() as u64 - 1))
  }

  async fn read(&self, handle: SpillHandle) -> Result<Vec<u8>, TestError> {
    self
      .segment_li
      .get(handle.0 as usize)
      .cloned()
      .ok_or_else(|| TestError::new("XX000", "missing spill segment"))
  }

  async fn release(&mut self, handle: SpillHandle) -> Result<(), TestError> {
    self.released_li.push(handle);
    Ok(())
  }
}

struct MockHost {
  meta: TableMeta,
  call_li: Vec<(String, Event)>,
  seen_new_li: Vec<Option<RowImage>>,
  when_result: bool,
  rewrite: Option<RowImage>,
  return_null: bool,
  generated: Option<(usize, OwnedDatum)>,
  fail_check: bool,
  check_cnt: usize,
  index_cnt: usize,
  route: Option<TableId>,
  scanned_cnt: Option<usize>,
  guard: Option<Rc<StackGuard>>,
}

impl MockHost {
  fn with_table(meta: TableMeta) -> Self {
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
      scanned_cnt: None,
      guard: None,
    }
  }

  fn fired_name_li(&self) -> Vec<&str> {
    self.call_li.iter().map(|(name, _)| name.as_str()).collect()
  }

  async fn scan_transition<S: TransitionSpill>(
    &mut self,
    table: &mut TransitionTable<'_, S>,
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

  async fn invoke_row(
    &mut self,
    trigger: &TriggerMeta,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> Result<Option<RowImage>, TestError> {
    self.call_li.push((trigger.name.as_str().to_owned(), event));
    self.seen_new_li.push(new.cloned());
    if let Some(guard) = &self.guard
      && let Err(err) = guard.enter()
    {
      return Err(TestError::new(err.sqlstate(), "nested trigger"));
    }
    if self.return_null {
      return Ok(None);
    }
    match &self.rewrite {
      Some(row) => Ok(Some(row.clone())),
      None => Ok(new.or(old).cloned()),
    }
  }

  async fn invoke_statement<S: TransitionSpill>(
    &mut self,
    trigger: &TriggerMeta,
    event: Event,
    transition: Option<&mut TransitionTable<'_, S>>,
  ) -> Result<(), TestError> {
    self.call_li.push((trigger.name.as_str().to_owned(), event));
    let Some(table) = transition else {
      return Ok(());
    };
    self.scanned_cnt = Some(self.scan_transition(table).await?);
    Ok(())
  }

  async fn invoke_row_with_transition<S: TransitionSpill>(
    &mut self,
    trigger: &TriggerMeta,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    transition: &mut TransitionTable<'_, S>,
  ) -> Result<Option<RowImage>, TestError> {
    self.call_li.push((trigger.name.as_str().to_owned(), event));
    self.scanned_cnt = Some(self.scan_transition(transition).await?);
    Ok(new.or(old).cloned())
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
  ) -> Result<Option<anydb_trigger::IndexEntry>, TestError> {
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
    Ok(Some(anydb_trigger::IndexEntry {
      key,
      value: Vec::new(),
    }))
  }

  async fn route_partition(
    &mut self,
    _meta: &TableMeta,
    _row: &RowImage,
  ) -> Result<Option<TableId>, TestError> {
    Ok(self.route)
  }
}

struct Fixture {
  meta: TableMeta,
  set: TriggerSet,
  host: MockHost,
  spill: TestSpill,
  guard: Rc<StackGuard>,
}

impl Fixture {
  fn new(meta: TableMeta, set: TriggerSet) -> Self {
    let host = MockHost::with_table(meta.clone());
    Self {
      meta,
      set,
      host,
      spill: TestSpill::default(),
      guard: Rc::new(StackGuard::new(16)),
    }
  }

  fn runner(&mut self, role: ReplRole) -> TriggerRunner<'_, MockHost, TestSpill> {
    TriggerRunner::<_, _, PgDialect>::new(
      &self.meta,
      &self.set,
      &mut self.host,
      &mut self.spill,
      &self.guard,
      role,
    )
  }

  fn before_row(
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

  fn before_row_as(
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

  fn before_delete(&mut self, old: &RowImage) -> Result<Action, Error<TestError>> {
    block_on(self.runner(ReplRole::Origin).before_delete(old))
  }

  fn after_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    target_col_li: &[ColId],
    capture: Option<&mut TransitionCapture>,
  ) -> Result<(), Error<TestError>> {
    block_on(
      self
        .runner(ReplRole::Origin)
        .after_row(event, old, new, target_col_li, capture),
    )
  }

  fn instead_of_row(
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

  fn fire_statement(
    &mut self,
    timing: Timing,
    event: Event,
    changed_col_li: &[ColId],
    capture: Option<&mut TransitionCapture>,
  ) -> Result<(), Error<TestError>> {
    block_on(
      self
        .runner(ReplRole::Origin)
        .fire_statement(timing, event, changed_col_li, capture),
    )
  }

  fn capture_row(
    &mut self,
    capture: &mut TransitionCapture,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), Error<TestError>> {
    block_on(self.runner(ReplRole::Origin).capture_row(capture, old, new))
  }
}

fn col(col_id: u32, name: &str, pg_type: SqlType) -> ColumnMeta {
  ColumnMeta::new(ColId::new(col_id), name, pg_type)
}

fn table_with(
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

fn table_meta(column_li: Vec<ColumnMeta>) -> TableMeta {
  table_with(column_li, Vec::new(), Vec::new())
}

fn trg(name: &str, timing: Timing, level: Level, event_set: EventSet) -> TriggerMeta {
  TriggerMeta::new(name, timing, level, event_set, "trg_fn")
}

fn transition_alias(old: Option<&str>, new: Option<&str>) -> TransitionName {
  TransitionName {
    old: old.map(LocalHipStr::from),
    new: new.map(LocalHipStr::from),
  }
}

fn rewrite_table() -> TableMeta {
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

fn rewrite_row(qty: i32, total: i64, name: &str) -> RowImage {
  RowImage::new(vec![
    OwnedDatum::Int4(1),
    OwnedDatum::Int4(qty),
    OwnedDatum::Int8(total),
    OwnedDatum::Text(LocalHipStr::from(name)),
  ])
}

#[test]
fn dispatch_orders_by_name_and_masks_phase() {
  let set = TriggerSet::new(vec![
    trg("c_trg", Timing::After, Level::Row, EventSet::INSERT),
    trg("a_trg", Timing::Before, Level::Row, EventSet::INSERT),
    trg("b_trg", Timing::After, Level::Row, EventSet::UPDATE),
  ])
  .unwrap();
  let name_li: Vec<&str> = set
    .trigger_li()
    .iter()
    .map(|trigger| trigger.name.as_str())
    .collect();
  assert_eq!(name_li, vec!["a_trg", "b_trg", "c_trg"]);
  let phase = set.phase(Timing::Before, Level::Row, Event::Insert);
  assert_eq!(phase.len(), 1);
  assert_eq!(set.trigger(phase[0]).unwrap().name.as_str(), "a_trg");
  assert!(set.mask().has(Timing::Before, Level::Row, Event::Insert));
  assert!(
    !set
      .mask()
      .has(Timing::InsteadOf, Level::Statement, Event::Truncate)
  );
  let absent = TriggerMask::of(Timing::InsteadOf, Level::Statement, Event::Truncate);
  assert!(!set.mask().intersects(absent));

  let empty = TriggerSet::new(Vec::new()).unwrap();
  assert!(empty.is_empty());
  assert!(
    !empty
      .mask()
      .intersects(TriggerMask::of(Timing::Before, Level::Row, Event::Insert))
  );
}

#[test]
fn update_of_watches_only_listed_column() {
  let mut trigger = trg("u_of", Timing::Before, Level::Row, EventSet::UPDATE);
  trigger.update_col_li = vec![ColId::new(2)];
  let set = TriggerSet::new(vec![trigger]).unwrap();
  assert!(set.trigger(0).unwrap().watches_col(&[ColId::new(2)]));
  assert!(!set.trigger(0).unwrap().watches_col(&[ColId::new(1)]));

  let tgtype = trg("type_flag", Timing::Before, Level::Row, EventSet::INSERT).tgtype();
  assert_eq!(tgtype, 1 | 2 | 4);
  let statement = trg(
    "type_statement",
    Timing::After,
    Level::Statement,
    EventSet::UPDATE,
  )
  .tgtype();
  assert_eq!(statement, 16);
}

#[test]
fn statement_update_of_filters_target_column() {
  let mut trigger = trg("s_of", Timing::After, Level::Statement, EventSet::UPDATE);
  trigger.update_col_li = vec![ColId::new(2)];
  let set = TriggerSet::new(vec![trigger]).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  fx.fire_statement(Timing::After, Event::Update, &[ColId::new(1)], None)
    .unwrap();
  assert!(fx.host.call_li.is_empty());
  fx.fire_statement(Timing::After, Event::Update, &[ColId::new(2)], None)
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["s_of"]);
}

#[test]
fn metadata_rejects_invalid_trigger_shape() {
  let row_truncate = trg("t", Timing::Before, Level::Row, EventSet::TRUNCATE);
  assert_eq!(
    TriggerSet::new(vec![row_truncate]).unwrap_err().sqlstate(),
    "0A000"
  );

  let instead_of_statement = trg("t", Timing::InsteadOf, Level::Statement, EventSet::INSERT);
  assert_eq!(
    TriggerSet::new(vec![instead_of_statement])
      .unwrap_err()
      .sqlstate(),
    "0A000"
  );

  let mut instead_of_when = trg("t", Timing::InsteadOf, Level::Row, EventSet::UPDATE);
  instead_of_when.when_expr = Some(LocalHipStr::from("true"));
  assert_eq!(
    TriggerSet::new(vec![instead_of_when])
      .unwrap_err()
      .sqlstate(),
    "0A000"
  );

  let mut update_of = trg("t", Timing::Before, Level::Row, EventSet::INSERT);
  update_of.update_col_li = vec![ColId::new(1)];
  assert_eq!(
    TriggerSet::new(vec![update_of]).unwrap_err().sqlstate(),
    "42601"
  );

  let mut multi_update_of = trg(
    "t",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE.union(EventSet::INSERT),
  );
  multi_update_of.update_col_li = vec![ColId::new(1)];
  let multi_update_of = TriggerSet::new(vec![multi_update_of]).unwrap();
  assert!(
    multi_update_of
      .trigger(0)
      .unwrap()
      .watches_col(&[ColId::new(1)])
  );
  assert!(
    !multi_update_of
      .trigger(0)
      .unwrap()
      .watches_col(&[ColId::new(2)])
  );

  let mut duplicate_col = trg("t", Timing::Before, Level::Row, EventSet::UPDATE);
  duplicate_col.update_col_li = vec![ColId::new(1), ColId::new(1)];
  assert_eq!(
    TriggerSet::new(vec![duplicate_col]).unwrap_err().sqlstate(),
    "42701"
  );

  let mut no_function = trg("t", Timing::Before, Level::Row, EventSet::INSERT);
  no_function.function = LocalHipStr::from("");
  assert_eq!(
    TriggerSet::new(vec![no_function]).unwrap_err().sqlstate(),
    "42601"
  );

  let mut before_transition = trg("t", Timing::Before, Level::Statement, EventSet::UPDATE);
  before_transition.transition = transition_alias(Some("old_rows"), None);
  assert_eq!(
    TriggerSet::new(vec![before_transition])
      .unwrap_err()
      .sqlstate(),
    "42P17"
  );

  let mut row_transition = trg("t", Timing::After, Level::Row, EventSet::UPDATE);
  row_transition.transition = transition_alias(Some("old_rows"), None);
  assert!(TriggerSet::new(vec![row_transition]).is_ok());

  let mut multi_event = trg(
    "t",
    Timing::After,
    Level::Statement,
    EventSet::INSERT.union(EventSet::UPDATE),
  );
  multi_event.transition = transition_alias(None, Some("new_rows"));
  assert_eq!(
    TriggerSet::new(vec![multi_event]).unwrap_err().sqlstate(),
    "0A000"
  );

  let mut old_on_insert = trg("t", Timing::After, Level::Statement, EventSet::INSERT);
  old_on_insert.transition = transition_alias(Some("old_rows"), None);
  assert_eq!(
    TriggerSet::new(vec![old_on_insert]).unwrap_err().sqlstate(),
    "42P17"
  );

  let mut same_alias = trg("t", Timing::After, Level::Statement, EventSet::UPDATE);
  same_alias.transition = transition_alias(Some("rows"), Some("rows"));
  assert_eq!(
    TriggerSet::new(vec![same_alias]).unwrap_err().sqlstate(),
    "42P17"
  );

  let mut empty_alias = trg("t", Timing::After, Level::Statement, EventSet::UPDATE);
  empty_alias.transition = transition_alias(None, Some(""));
  assert_eq!(
    TriggerSet::new(vec![empty_alias]).unwrap_err().sqlstate(),
    "42601"
  );

  let mut column_list = trg("t", Timing::After, Level::Statement, EventSet::UPDATE);
  column_list.update_col_li = vec![ColId::new(1)];
  column_list.transition = transition_alias(Some("old_rows"), None);
  assert_eq!(
    TriggerSet::new(vec![column_list]).unwrap_err().sqlstate(),
    "0A000"
  );

  let duplicate = vec![
    trg("same", Timing::Before, Level::Row, EventSet::INSERT),
    trg("same", Timing::Before, Level::Row, EventSet::INSERT),
  ];
  assert_eq!(TriggerSet::new(duplicate).unwrap_err().sqlstate(), "42710");
}

#[test]
fn catalog_char_mapping_round_trips() {
  for enable in [
    Enable::Origin,
    Enable::Replica,
    Enable::Always,
    Enable::Disabled,
  ] {
    assert_eq!(Enable::from_char(enable.as_char()), Some(enable));
  }
  assert_eq!(Enable::from_char('X'), None);
  for event in Event::ALL {
    assert_eq!(EventSet::single(event).single_event(), Some(event));
  }
  assert_eq!(EventSet::EMPTY.single_event(), None);
  assert_eq!(
    EventSet::INSERT.union(EventSet::UPDATE).single_event(),
    None
  );
}

#[test]
fn replication_role_selects_enable_class() {
  assert!(Enable::Origin.fires(ReplRole::Origin));
  assert!(Enable::Origin.fires(ReplRole::Local));
  assert!(!Enable::Origin.fires(ReplRole::Replica));
  assert!(Enable::Replica.fires(ReplRole::Replica));
  assert!(!Enable::Replica.fires(ReplRole::Origin));
  assert!(Enable::Always.fires(ReplRole::Replica));
  assert!(Enable::Always.fires(ReplRole::Local));
  assert!(!Enable::Disabled.fires(ReplRole::Origin));
  assert_eq!(ReplRole::parse("REPLICA"), Some(ReplRole::Replica));
  assert_eq!(ReplRole::parse("bogus"), None);
  assert_eq!(ReplRole::Replica.name(), "replica");

  let mut origin = trg("a_origin", Timing::Before, Level::Row, EventSet::INSERT);
  origin.enable = Enable::Origin;
  let mut replica = trg("b_replica", Timing::Before, Level::Row, EventSet::INSERT);
  replica.enable = Enable::Replica;
  let set = TriggerSet::new(vec![origin, replica]).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let row = RowImage::new(vec![OwnedDatum::Int4(1)]);
  fx.before_row_as(ReplRole::Replica, Event::Insert, None, row.clone(), &[])
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["b_replica"]);
  fx.host.call_li.clear();
  fx.before_row_as(ReplRole::Origin, Event::Insert, None, row, &[])
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["a_origin"]);
}

#[test]
fn before_update_rewrite_revalidates_row() {
  let set = TriggerSet::new(vec![trg(
    "bump",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(rewrite_row(5, 0, "a"));
  fx.host.generated = Some((2, OwnedDatum::Int8(10)));
  fx.host.route = Some(TableId::new(9));
  let old = rewrite_row(1, 2, "a");
  let action = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap();
  assert_eq!(fx.host.check_cnt, 1);
  assert_eq!(fx.host.index_cnt, 2);
  assert!(action.changed_col_li.contains(&ColId::new(2)));
  assert!(action.changed_col_li.contains(&ColId::new(3)));
  assert_eq!(action.index_li.len(), 1);
  assert_eq!(action.index_li[0].index_id, IndexId::new(7));
  assert_eq!(
    action.index_li[0]
      .old
      .as_ref()
      .map(|entry| entry.key.clone()),
    Some(1i32.to_le_bytes().to_vec())
  );
  assert_eq!(
    action.index_li[0]
      .new
      .as_ref()
      .map(|entry| entry.key.clone()),
    Some(5i32.to_le_bytes().to_vec())
  );
  assert_eq!(action.route, Some(TableId::new(9)));
  let Action::Proceed(row) = action.action else {
    panic!("rewritten row must proceed");
  };
  assert_eq!(row.val_li[1], OwnedDatum::Int4(5));
  assert_eq!(row.val_li[2], OwnedDatum::Int8(10));
}

#[test]
fn before_insert_rewrite_recomputes_generated_and_index() {
  let set = TriggerSet::new(vec![trg(
    "fill",
    Timing::Before,
    Level::Row,
    EventSet::INSERT,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(rewrite_row(5, 0, "a"));
  fx.host.generated = Some((2, OwnedDatum::Int8(10)));
  let action = fx
    .before_row(Event::Insert, None, rewrite_row(0, 0, "a"), &[])
    .unwrap();
  assert_eq!(action.index_li.len(), 1);
  assert!(action.index_li[0].old.is_none());
  assert_eq!(
    action.index_li[0]
      .new
      .as_ref()
      .map(|entry| entry.key.clone()),
    Some(5i32.to_le_bytes().to_vec())
  );
  let Action::Proceed(row) = action.action else {
    panic!("rewritten row must proceed");
  };
  assert_eq!(row.val_li[2], OwnedDatum::Int8(10));
}

#[test]
fn truncate_statement_trigger_is_dispatched() {
  let set = TriggerSet::new(vec![trg(
    "trunc_audit",
    Timing::After,
    Level::Statement,
    EventSet::TRUNCATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(table_meta(Vec::new()), set);
  fx.fire_statement(Timing::After, Event::Truncate, &[], None)
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["trunc_audit"]);
}

#[test]
fn before_rewrite_rejects_null_not_null_column() {
  let set = TriggerSet::new(vec![trg(
    "break",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(RowImage::new(vec![
    OwnedDatum::Null,
    OwnedDatum::Int4(5),
    OwnedDatum::Int8(0),
    OwnedDatum::Text(LocalHipStr::from("a")),
  ]));
  let old = rewrite_row(1, 2, "a");
  let err = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "23502");
}

#[test]
fn before_rewrite_rejects_failed_check() {
  let set = TriggerSet::new(vec![trg(
    "break",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(rewrite_row(5, 0, "a"));
  fx.host.fail_check = true;
  let old = rewrite_row(1, 2, "a");
  let err = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "23514");
}

#[test]
fn before_null_return_skips_row() {
  let set = TriggerSet::new(vec![trg(
    "drop",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.return_null = true;
  let old = rewrite_row(1, 2, "a");
  let action = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap();
  assert_eq!(action.action, Action::Skip);
  assert!(action.index_li.is_empty());
  assert_eq!(fx.host.index_cnt, 0);
}

#[test]
fn after_row_ignores_null_and_runs_in_name_order() {
  let set = TriggerSet::new(vec![
    trg("z_after", Timing::After, Level::Row, EventSet::UPDATE),
    trg("a_after", Timing::After, Level::Row, EventSet::UPDATE),
  ])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.return_null = true;
  let old = rewrite_row(1, 2, "a");
  let new = rewrite_row(5, 10, "a");
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(2)],
    None,
  )
  .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["a_after", "z_after"]);
}

#[test]
fn before_delete_null_return_suppresses_tuple() {
  let set = TriggerSet::new(vec![trg(
    "veto",
    Timing::Before,
    Level::Row,
    EventSet::DELETE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  let old = rewrite_row(1, 2, "a");
  assert_eq!(fx.before_delete(&old).unwrap(), Action::Continue);
  fx.host.return_null = true;
  assert_eq!(fx.before_delete(&old).unwrap(), Action::Skip);
  assert_eq!(fx.host.fired_name_li(), vec!["veto", "veto"]);
}

#[test]
fn instead_of_row_fires_on_a_view() {
  let mut view = table_meta(vec![
    col(1, "id", SqlType::Int4),
    col(2, "qty", SqlType::Int4),
  ]);
  view.table_id = TableId::new(2);
  let set = TriggerSet::new(vec![trg(
    "view_write",
    Timing::InsteadOf,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(view, set);
  let old = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(2)]);
  let new = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(5)]);
  fx.host.return_null = true;
  let action = fx
    .instead_of_row(Event::Update, Some(&old), Some(new))
    .unwrap();
  assert_eq!(action, Action::Skip);
  assert_eq!(fx.host.fired_name_li(), vec!["view_write"]);
}

#[test]
fn statement_transition_capture_streams_spilled_row() {
  let mut trigger = trg("audit", Timing::After, Level::Statement, EventSet::INSERT);
  trigger.transition = transition_alias(None, Some("new_rows"));
  let set = TriggerSet::new(vec![trigger]).unwrap();
  assert_eq!(
    set.capture_needed(Event::Insert, ReplRole::Origin),
    (false, true)
  );
  let meta = table_meta(vec![
    col(1, "id", SqlType::Int4),
    col(2, "note", SqlType::Text),
  ]);
  let mut fx = Fixture::new(meta, set);
  let mut capture = TransitionCapture::new(false, true, 48);
  for id in 0..5 {
    let row = RowImage::new(vec![
      OwnedDatum::Int4(id),
      OwnedDatum::Text(LocalHipStr::from("0123456789")),
    ]);
    fx.capture_row(&mut capture, None, Some(row)).unwrap();
  }
  let new_capture = capture.new.as_ref().unwrap();
  assert_eq!(new_capture.row_cnt(), 5);
  let segment_cnt = new_capture.segment_cnt();
  assert!(segment_cnt >= 1);

  fx.fire_statement(Timing::After, Event::Insert, &[], Some(&mut capture))
    .unwrap();
  assert_eq!(fx.host.scanned_cnt, Some(5));
  assert_eq!(fx.host.fired_name_li(), vec!["audit"]);

  block_on(capture.clear(&mut fx.spill)).unwrap();
  assert_eq!(fx.spill.released_li.len(), segment_cnt);

  let err = fx
    .fire_statement(Timing::After, Event::Insert, &[], None)
    .unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn row_transition_table_is_visible_at_statement_end() {
  let mut trigger = trg("row_audit", Timing::After, Level::Row, EventSet::UPDATE);
  trigger.transition = transition_alias(Some("old_rows"), Some("new_rows"));
  let set = TriggerSet::new(vec![trigger]).unwrap();
  assert_eq!(
    set.capture_needed(Event::Update, ReplRole::Origin),
    (true, true)
  );
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let mut capture = TransitionCapture::new(true, true, 1 << 20);
  let old = RowImage::new(vec![OwnedDatum::Int4(1)]);
  let new = RowImage::new(vec![OwnedDatum::Int4(2)]);
  fx.capture_row(&mut capture, Some(old.clone()), Some(new.clone()))
    .unwrap();
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(1)],
    Some(&mut capture),
  )
  .unwrap();
  assert_eq!(fx.host.scanned_cnt, Some(2));
  assert_eq!(fx.host.fired_name_li(), vec!["row_audit"]);

  let err = fx
    .after_row(
      Event::Update,
      Some(&old),
      Some(&new),
      &[ColId::new(1)],
      None,
    )
    .unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn transition_view_exposes_only_declared_relation() {
  let mut trigger = trg(
    "new_only",
    Timing::After,
    Level::Statement,
    EventSet::UPDATE,
  );
  trigger.transition = transition_alias(None, Some("new_rows"));
  let set = TriggerSet::new(vec![trigger]).unwrap();
  let meta = table_meta(vec![col(1, "id", SqlType::Int4)]);
  let mut fx = Fixture::new(meta, set);
  let mut capture = TransitionCapture::new(true, true, 1 << 20);
  let old = RowImage::new(vec![OwnedDatum::Int4(1)]);
  let new = RowImage::new(vec![OwnedDatum::Int4(2)]);
  fx.capture_row(&mut capture, Some(old), Some(new)).unwrap();
  fx.fire_statement(Timing::After, Event::Update, &[], Some(&mut capture))
    .unwrap();
  assert_eq!(fx.host.scanned_cnt, Some(1));
}

#[test]
fn transition_capture_respects_role_and_on_conflict() {
  let mut trigger = trg(
    "replica_audit",
    Timing::After,
    Level::Statement,
    EventSet::INSERT,
  );
  trigger.enable = Enable::Replica;
  trigger.transition = transition_alias(None, Some("new_rows"));
  let set = TriggerSet::new(vec![trigger]).unwrap();
  assert_eq!(
    set.capture_needed(Event::Insert, ReplRole::Origin),
    (false, false)
  );
  assert_eq!(
    set.capture_needed(Event::Insert, ReplRole::Replica),
    (false, true)
  );
  // A trigger inactive under the current role must not reject the statement.
  assert!(set.check_on_conflict_update(ReplRole::Origin).is_ok());
  assert_eq!(
    set
      .check_on_conflict_update(ReplRole::Replica)
      .unwrap_err()
      .sqlstate(),
    "0A000"
  );
  let plain = TriggerSet::new(vec![trg(
    "plain_audit",
    Timing::After,
    Level::Statement,
    EventSet::INSERT,
  )])
  .unwrap();
  assert!(plain.check_on_conflict_update(ReplRole::Origin).is_ok());
  let mut row_trigger = trg("row_audit", Timing::After, Level::Row, EventSet::INSERT);
  row_trigger.transition = transition_alias(None, Some("new_rows"));
  let row_set = TriggerSet::new(vec![row_trigger]).unwrap();
  assert_eq!(
    row_set
      .check_on_conflict_update(ReplRole::Origin)
      .unwrap_err()
      .sqlstate(),
    "0A000"
  );
}

#[test]
fn statement_when_filters_invocation() {
  let mut trigger = trg(
    "stmt_when",
    Timing::After,
    Level::Statement,
    EventSet::INSERT,
  );
  trigger.when_expr = Some(LocalHipStr::from("pg_trigger_depth() = 0"));
  let set = TriggerSet::new(vec![trigger]).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  fx.host.when_result = false;
  fx.fire_statement(Timing::After, Event::Insert, &[], None)
    .unwrap();
  assert!(fx.host.call_li.is_empty());
  fx.host.when_result = true;
  fx.fire_statement(Timing::After, Event::Insert, &[], None)
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["stmt_when"]);
}

#[test]
fn after_update_of_uses_statement_target_column() {
  let mut trigger = trg("after_b", Timing::After, Level::Row, EventSet::UPDATE);
  trigger.update_col_li = vec![ColId::new(2)];
  let set = TriggerSet::new(vec![trigger]).unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  let old = rewrite_row(1, 2, "a");
  let new = rewrite_row(5, 10, "a");
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(1)],
    None,
  )
  .unwrap();
  assert!(fx.host.call_li.is_empty());
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(2)],
    None,
  )
  .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["after_b"]);
}

#[test]
fn transition_buffer_spills_and_replays_in_order() {
  let row_li: Vec<RowImage> = (0..10)
    .map(|id| {
      RowImage::new(vec![
        OwnedDatum::Int4(id),
        OwnedDatum::Text(LocalHipStr::from("x".repeat(40))),
      ])
    })
    .collect();
  let mut spill = TestSpill::default();
  let mut buffer = TransitionBuffer::new(64);
  for row in &row_li {
    block_on(buffer.push(&mut spill, row.clone())).unwrap();
  }
  assert_eq!(buffer.row_cnt(), 10);
  assert!(buffer.segment_cnt() >= 1);

  let first: Vec<RowImage> = {
    let mut iter = buffer.iter(&spill);
    block_on(async {
      let mut out = Vec::new();
      while let Some(row) = iter.next_row().await {
        out.push(row.unwrap().into_owned());
      }
      out
    })
  };
  assert_eq!(first, row_li);
  let second: Vec<RowImage> = {
    let mut iter = buffer.iter(&spill);
    block_on(async {
      let mut out = Vec::new();
      while let Some(row) = iter.next_row().await {
        out.push(row.unwrap().into_owned());
      }
      out
    })
  };
  assert_eq!(second, row_li);

  let segment_cnt = buffer.segment_cnt();
  block_on(buffer.clear(&mut spill)).unwrap();
  assert_eq!(spill.released_li.len(), segment_cnt);
  assert!(buffer.is_empty());
  assert_eq!(buffer.row_cnt(), 0);
}

#[test]
fn corrupt_transition_segment_reports_internal_error() {
  let mut spill = TestSpill::default();
  let mut buffer = TransitionBuffer::new(0);
  for id in 0..3 {
    let row = RowImage::new(vec![OwnedDatum::Int4(id)]);
    block_on(buffer.push(&mut spill, row)).unwrap();
  }
  assert_eq!(buffer.segment_cnt(), 3);
  spill.segment_li[0][0] ^= 0xff;
  let err = {
    let mut iter = buffer.iter(&spill);
    block_on(async { iter.next_row().await.unwrap().unwrap_err() })
  };
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn transition_segment_round_trips_every_scalar() {
  let row = RowImage::new(vec![
    OwnedDatum::Null,
    OwnedDatum::Bool(true),
    OwnedDatum::Int1(-1),
    OwnedDatum::Uint1(2),
    OwnedDatum::Int2(-3),
    OwnedDatum::Uint2(4),
    OwnedDatum::Int4(-5),
    OwnedDatum::Uint4(6),
    OwnedDatum::Int8(-7),
    OwnedDatum::Uint8(8),
    OwnedDatum::Int128(-9),
    OwnedDatum::Uint128(10),
    OwnedDatum::Float4(1.5),
    OwnedDatum::Float8(-2.5),
    OwnedDatum::Text(LocalHipStr::from("text")),
    OwnedDatum::Bytea(LocalHipByt::from(&b"bytes"[..])),
    OwnedDatum::Uuid("936da01f-9abd-4d9d-80c7-02af85c822a8".parse().unwrap()),
    OwnedDatum::Timestamp("2024-01-02T03:04:05Z".parse().unwrap()),
    OwnedDatum::Date(19_000),
    OwnedDatum::Time(123_456),
    OwnedDatum::TimeTz(123_456, -3_600),
    OwnedDatum::Interval(SqlInterval {
      month: 1,
      day: 2,
      micro: 3,
    }),
    OwnedDatum::Vector(vec![1.5, -2.5]),
    OwnedDatum::Oid(42),
    OwnedDatum::Jsonb(LocalHipByt::from(&br#"{"a":1}"#[..])),
    OwnedDatum::Inet("10.0.0.0/8".parse().unwrap()),
    OwnedDatum::Numeric(SqlDecimal::from_str("1.25").unwrap()),
  ]);
  let mut spill = TestSpill::default();
  let mut buffer = TransitionBuffer::new(0);
  block_on(buffer.push(&mut spill, row.clone())).unwrap();
  let decoded: Vec<RowImage> = {
    let mut iter = buffer.iter(&spill);
    block_on(async {
      let mut out = Vec::new();
      while let Some(row) = iter.next_row().await {
        out.push(row.unwrap().into_owned());
      }
      out
    })
  };
  assert_eq!(decoded, vec![row]);
}

#[test]
fn command_id_visibility_hides_own_write() {
  let earlier = CommandId::new(1);
  let current = CommandId::new(2);
  assert!(visible_to(earlier, current));
  assert!(!visible_to(current, current));
  assert!(!visible_to(current, earlier));
  assert_eq!(CommandId::new(u32::MAX).checked_next(), None);

  let mut tracker = CommandTracker::default();
  assert_eq!(tracker.current(), CommandId::FIRST);
  assert_eq!(tracker.advance().unwrap(), CommandId::new(2));
  let scope = tracker.scope();
  assert!(scope.sees(earlier));
  assert!(!scope.sees(tracker.current()));
}

#[test]
fn recursion_guard_reports_54001() {
  let guard = StackGuard::new(1);
  let token = guard.enter().unwrap();
  assert_eq!(guard.depth(), 1);
  let err = guard.enter().unwrap_err();
  assert_eq!(err.sqlstate(), "54001");
  drop(token);
  assert_eq!(guard.depth(), 0);
  assert!(guard.enter().is_ok());

  let set = TriggerSet::new(vec![trg(
    "loop",
    Timing::Before,
    Level::Row,
    EventSet::INSERT,
  )])
  .unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  fx.guard = Rc::new(StackGuard::new(1));
  fx.host.guard = Some(Rc::clone(&fx.guard));
  let row = RowImage::new(vec![OwnedDatum::Int4(1)]);
  let err = fx.before_row(Event::Insert, None, row, &[]).unwrap_err();
  assert_eq!(err.sqlstate(), "54001");
  assert_eq!(fx.guard.depth(), 0);
}

#[test]
fn empty_trigger_set_has_no_row_trigger() {
  let set = TriggerSet::new(Vec::new()).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let old = RowImage::new(vec![OwnedDatum::Int4(1)]);
  let action = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(1)])
    .unwrap();
  assert!(matches!(action.action, Action::Proceed(_)));
  assert!(action.index_li.is_empty());
  assert_eq!(action.route, None);
  assert!(fx.host.call_li.is_empty());
}

#[test]
fn on_conflict_rejects_update_transition_tables() {
  for alias in [
    transition_alias(Some("old_rows"), None),
    transition_alias(None, Some("new_rows")),
    transition_alias(Some("old_rows"), Some("new_rows")),
  ] {
    let mut trigger = trg("upd_audit", Timing::After, Level::Row, EventSet::UPDATE);
    trigger.transition = alias;
    let set = TriggerSet::new(vec![trigger]).unwrap();
    assert_eq!(
      set
        .check_on_conflict_update(ReplRole::Origin)
        .unwrap_err()
        .sqlstate(),
      "0A000"
    );
  }
  let plain = TriggerSet::new(vec![trg(
    "plain_audit",
    Timing::After,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  assert!(plain.check_on_conflict_update(ReplRole::Origin).is_ok());
}

#[test]
fn instead_of_row_chains_rewritten_insert_and_update_rows() {
  let mut view = table_meta(vec![
    col(1, "id", SqlType::Int4),
    col(2, "qty", SqlType::Int4),
  ]);
  view.table_id = TableId::new(2);
  let set = TriggerSet::new(vec![
    trg("b_view", Timing::InsteadOf, Level::Row, EventSet::INSERT),
    trg("a_view", Timing::InsteadOf, Level::Row, EventSet::INSERT),
  ])
  .unwrap();
  let mut fx = Fixture::new(view, set);
  let original = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(2)]);
  let rewritten = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(9)]);
  fx.host.rewrite = Some(rewritten.clone());
  let action = fx
    .instead_of_row(Event::Insert, None, Some(original.clone()))
    .unwrap();
  assert_eq!(action, Action::Proceed(rewritten.clone()));
  assert_eq!(fx.host.fired_name_li(), vec!["a_view", "b_view"]);
  assert_eq!(fx.host.seen_new_li.len(), 2);
  assert_eq!(fx.host.seen_new_li[0], Some(original));
  assert_eq!(fx.host.seen_new_li[1], Some(rewritten));
}

#[test]
fn instead_of_row_null_return_skips_and_truncate_is_rejected() {
  let set = TriggerSet::new(vec![
    trg("b_view", Timing::InsteadOf, Level::Row, EventSet::UPDATE),
    trg("a_view", Timing::InsteadOf, Level::Row, EventSet::UPDATE),
  ])
  .unwrap();
  let mut fx = Fixture::new(
    table_meta(vec![
      col(1, "id", SqlType::Int4),
      col(2, "qty", SqlType::Int4),
    ]),
    set,
  );
  let old = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(2)]);
  let new = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(5)]);
  fx.host.return_null = true;
  let action = fx
    .instead_of_row(Event::Update, Some(&old), Some(new.clone()))
    .unwrap();
  assert_eq!(action, Action::Skip);
  assert_eq!(fx.host.fired_name_li(), vec!["a_view"]);

  let err = fx.instead_of_row(Event::Truncate, None, None).unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn when_false_skips_before_and_after_row_triggers() {
  let mut before = trg("before_trg", Timing::Before, Level::Row, EventSet::UPDATE);
  before.when_expr = Some(LocalHipStr::from("false"));
  let mut after = trg("after_trg", Timing::After, Level::Row, EventSet::UPDATE);
  after.when_expr = Some(LocalHipStr::from("false"));
  let set = TriggerSet::new(vec![before, after]).unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  let old = rewrite_row(1, 2, "a");
  let new = rewrite_row(5, 10, "a");

  fx.host.when_result = false;
  let action = fx
    .before_row(Event::Update, Some(&old), new.clone(), &[ColId::new(2)])
    .unwrap();
  assert!(matches!(action.action, Action::Proceed(_)));
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(2)],
    None,
  )
  .unwrap();
  assert!(fx.host.call_li.is_empty());

  fx.host.when_result = true;
  fx.before_row(Event::Update, Some(&old), new.clone(), &[ColId::new(2)])
    .unwrap();
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(2)],
    None,
  )
  .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["before_trg", "after_trg"]);
}

#[test]
fn not_null_constraint_respects_conenforced() {
  fn not_null_table(conenforced: bool) -> TableMeta {
    let constraint = ConstraintMeta {
      name: LocalHipStr::from("id_not_null"),
      pg_oid: 0,
      kind: ConstraintKind::NotNull,
      conenforced,
      conperiod: false,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    };
    table_with(
      vec![col(1, "id", SqlType::Int4)],
      vec![constraint],
      Vec::new(),
    )
  }

  let null_row = RowImage::new(vec![OwnedDatum::Null]);
  let set = TriggerSet::new(Vec::new()).unwrap();
  let mut enforced = Fixture::new(not_null_table(true), set);
  let err = enforced
    .before_row(Event::Insert, None, null_row.clone(), &[])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "23502");

  let set = TriggerSet::new(Vec::new()).unwrap();
  let mut relaxed = Fixture::new(not_null_table(false), set);
  relaxed
    .before_row(Event::Insert, None, null_row, &[])
    .unwrap();
}

#[test]
fn mismatched_old_new_rows_are_rejected() {
  let set = TriggerSet::new(Vec::new()).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let row = RowImage::new(vec![OwnedDatum::Int4(1)]);

  let err = fx
    .before_row(Event::Update, None, row.clone(), &[])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx
    .before_row(Event::Insert, Some(&row), row.clone(), &[])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx
    .after_row(Event::Update, None, Some(&row), &[], None)
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx
    .after_row(Event::Insert, None, None, &[], None)
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx
    .after_row(Event::Delete, Some(&row), Some(&row), &[], None)
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx.before_row(Event::Truncate, None, row, &[]).unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
}
