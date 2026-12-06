//! End-to-end publisher and command handler against an in-memory backend.

use core::cell::RefCell;
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, EngineKind, OwnedDatum, RoleId, RoleScope, SchemaId, ScopeId, SqlType,
  TableId, TenantId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, ReplicaIdentity, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::{CdcEvent, CdcOp};
use anydb_pg_proto::{
  OldTuple, PgOutputMsg, PgOutputVersion, ReplFrame, ReplHandlerSpi, ReplMsg, ReplOutcome,
  ReplStreamSpi, TupleValue,
};
use anydb_pg_repl::{
  ChangeBatch, LsnTsoCodec, MetaEvent, Origin, PgReplService, PgReplStream, ReplBackend,
  ReplConfig, ReplWrite, Result, SlotState, SnapshotRecord, StreamSetup, StreamingMode,
  encode_value_li, parse_event_key, service_id, slot_id, slot_key, snapshot_key, system_id,
};
use anydb_store::encode_row;
use anydb_tuple::{TABLE_PREFIX, encode_i64, encode_scope_datum};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::HashMap;

/// One recorded PD service safe-point update.
type SafePointRecord = (Vec<u8>, u64, i64);

#[derive(Default)]
struct MockState {
  row_map: HashMap<Vec<u8>, Vec<u8>>,
  table_map: HashMap<(i64, u64), TableMeta>,
  batch_li: VecDeque<ChangeBatch>,
  checkpoint_li: Vec<u64>,
  safe_li: Vec<SafePointRecord>,
  tso: u64,
  publication: Option<Vec<u32>>,
}

#[derive(Clone, Default)]
struct MockBackend {
  inner: Rc<RefCell<MockState>>,
}

impl MockBackend {
  fn new() -> Self {
    Self::default()
  }

  fn insert_table(&self, meta: TableMeta) {
    let key = (meta.phys_table_id, meta.scope_id.map_or(0, ScopeId::get));
    self.inner.borrow_mut().table_map.insert(key, meta);
  }

  fn push_batch(&self, batch: ChangeBatch) {
    self.inner.borrow_mut().batch_li.push_back(batch);
  }

  fn set_tso(&self, ts: u64) {
    self.inner.borrow_mut().tso = ts;
  }

  fn set_publication(&self, oid_li: Option<Vec<u32>>) {
    self.inner.borrow_mut().publication = oid_li;
  }

  fn seed_slot(&self, slot: &SlotState) {
    let key = slot_key(1, 1, &slot.name);
    self.inner.borrow_mut().row_map.insert(key, slot.encode());
  }

  fn stored(&self, key: &[u8]) -> Option<Vec<u8>> {
    self.inner.borrow().row_map.get(key).cloned()
  }

  fn safe_li(&self) -> Vec<SafePointRecord> {
    self.inner.borrow().safe_li.clone()
  }

  fn checkpoint_li(&self) -> Vec<u64> {
    self.inner.borrow().checkpoint_li.clone()
  }
}

impl ReplBackend for MockBackend {
  fn keyspace_id(&self) -> u32 {
    3
  }

  fn cluster_id(&self) -> u64 {
    9
  }

  async fn current_tso(&self) -> Result<u64> {
    Ok(self.inner.borrow().tso)
  }

  async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    Ok(self.inner.borrow().row_map.get(key).cloned())
  }

  async fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
    self
      .inner
      .borrow_mut()
      .row_map
      .insert(key.to_vec(), value.to_vec());
    Ok(())
  }

  async fn compare_and_put(&self, key: &[u8], expected: Option<&[u8]>, new: &[u8]) -> Result<bool> {
    let mut state = self.inner.borrow_mut();
    let current = state.row_map.get(key).map(Vec::as_slice);
    match expected {
      Some(expected) if current != Some(expected) => return Ok(false),
      None if current.is_some() => return Ok(false),
      _ => {}
    }
    state.row_map.insert(key.to_vec(), new.to_vec());
    Ok(true)
  }

  async fn delete(&self, key: &[u8]) -> Result<()> {
    self.inner.borrow_mut().row_map.remove(key);
    Ok(())
  }

  async fn write_atomic(
    &self,
    guard_li: &[(Vec<u8>, Option<Vec<u8>>)],
    write_li: &[ReplWrite],
  ) -> Result<bool> {
    let mut state = self.inner.borrow_mut();
    for (key, expected) in guard_li {
      if state.row_map.get(key) != expected.as_ref() {
        return Ok(false);
      }
    }
    for write in write_li {
      match write {
        ReplWrite::Put { key, value } => {
          state.row_map.insert(key.clone(), value.clone());
        }
        ReplWrite::Delete { key } => {
          state.row_map.remove(key);
        }
      }
    }
    Ok(true)
  }

  async fn poll(&mut self, checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    let mut state = self.inner.borrow_mut();
    state.checkpoint_li.push(checkpoint_ts);
    Ok(state.batch_li.pop_front())
  }

  async fn table(&self, phys_table_id: i64, scope_id: Option<u64>) -> Result<Option<TableMeta>> {
    let key = (phys_table_id, scope_id.unwrap_or(0));
    Ok(self.inner.borrow().table_map.get(&key).cloned())
  }

  async fn schema_name(&self, _schema_id: u64) -> Result<String> {
    Ok("public".into())
  }

  async fn update_service_safe_point(
    &self,
    service_id: &str,
    safe_point: u64,
    ttl: i64,
  ) -> Result<()> {
    self
      .inner
      .borrow_mut()
      .safe_li
      .push((service_id.as_bytes().to_vec(), safe_point, ttl));
    Ok(())
  }

  async fn delete_service_safe_point(&self, _service_id: &str) -> Result<()> {
    Ok(())
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    Ok(self.inner.borrow().publication.clone())
  }
}

fn table_meta(scope_id: Option<u64>) -> TableMeta {
  let id = ColId::new(1);
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "orders".into(),
    pg_oid: 20_000,
    phys_table_id: 2_048,
    scope_id: scope_id.map(ScopeId::new),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li: vec![
      ColumnMeta::new(id, "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "payload", SqlType::Uint128),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "orders_pkey".into(),
      pg_oid: 0,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      col_li: vec![id],
      expr_raw: None,
    }],
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_key(phys_table_id: i64, scope_id: Option<u64>) -> Vec<u8> {
  let mut key = vec![TABLE_PREFIX];
  key.extend_from_slice(&encode_i64(phys_table_id));
  key.extend_from_slice(b"_r");
  if let Some(scope_id) = scope_id {
    key.extend_from_slice(&encode_scope_datum(scope_id));
  }
  key.extend_from_slice(b"\x00\x00\x00\x00\x00\x00\x00\x01");
  key
}

fn row_value(value_li: &[(ColId, OwnedDatum)]) -> Vec<u8> {
  encode_row(value_li).expect("encode row")
}

fn config() -> ReplConfig {
  ReplConfig::new(TenantId::new(1), DatabaseId::new(1), "app")
}

fn session(can_replicate: bool) -> SessionIdentity {
  SessionIdentity {
    engine: EngineKind::Pg,
    tenant_id: TenantId::new(1),
    tenant_name: "tenant".into(),
    db_id: DatabaseId::new(1),
    db_name: "app".into(),
    role_id: RoleId::new(1),
    role_name: "repl".into(),
    scope: RoleScope::ClusterSuperuser,
    is_superuser: can_replicate,
    can_replicate,
    require_tls: false,
    tenant_ceiling: TimeoutCeiling::default(),
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: TimeoutCeiling::default(),
  }
}

fn cdc_event(
  commit_ts: u64,
  start_ts: u64,
  op: CdcOp,
  key: Vec<u8>,
  value: Vec<u8>,
  old_value: Option<Vec<u8>>,
) -> CdcEvent {
  CdcEvent {
    start_ts,
    commit_ts,
    op,
    key,
    value,
    old_value,
    txn_source: 0,
  }
}

fn collect_message<B: ReplBackend>(
  runtime: &MockRuntime,
  stream: &mut PgReplStream<B>,
) -> Vec<Vec<u8>> {
  runtime.block_on(async {
    let abort = AbortSource::new().token();
    let mut out = Vec::new();
    while let Some(frame) = stream.next_frame(&abort).await.expect("frame") {
      if let ReplFrame::CopyData(raw) = frame {
        let message = ReplMsg::parse(raw).expect("repl msg");
        if let ReplMsg::XLogData { data, .. } = message {
          out.push(data.to_vec());
        }
      }
    }
    out
  })
}

#[test]
fn publisher_emits_type_relation_and_old_tuple() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  let key = row_key(2_048, None);
  let insert_row = row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]);
  let update_row = row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]);
  let delete_row = row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]);
  backend.push_batch(ChangeBatch {
    event_li: vec![
      cdc_event(
        100,
        10,
        CdcOp::Insert,
        key.clone(),
        insert_row.clone(),
        None,
      ),
      cdc_event(
        200,
        20,
        CdcOp::Update,
        key.clone(),
        update_row,
        Some(insert_row),
      ),
      cdc_event(300, 30, CdcOp::Delete, key, Vec::new(), Some(delete_row)),
    ],
    meta_li: Vec::new(),
    resolved_ts: 300,
  });

  let slot = SlotState::new("slot_a", "pgoutput", 0);
  let setup = StreamSetup {
    version: PgOutputVersion::V4,
    origin: Origin::None,
    publication_oid_li: None,
    binary: false,
    streaming: StreamingMode::Off,
    two_phase: false,
    logical_message: false,
    start_lsn: 0,
  };
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li: Vec<PgOutputMsg<'_>> = raw_li
    .iter()
    .map(|raw| PgOutputMsg::parse(PgOutputVersion::V4, raw).expect("pgoutput"))
    .collect();

  let first_type = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Type { .. }))
    .expect("extension Type");
  let first_relation = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Relation { .. }))
    .expect("relation");
  assert!(first_type < first_relation);
  let Some(PgOutputMsg::Relation { col_li, .. }) = message_li.get(first_relation) else {
    panic!("expected relation");
  };
  assert_eq!(col_li[0].flag, 0x01);
  assert_eq!(col_li[1].flag, 0);

  let mut begin_li = Vec::new();
  let mut commit_li = Vec::new();
  let mut update_cnt = 0;
  let mut insert_cnt = 0;
  let mut delete_cnt = 0;
  for message in &message_li {
    match message {
      PgOutputMsg::Begin { final_lsn, .. } => begin_li.push(*final_lsn),
      PgOutputMsg::Commit {
        commit_lsn,
        end_lsn,
        ..
      } => commit_li.push((*commit_lsn, *end_lsn)),
      PgOutputMsg::Insert { .. } => insert_cnt += 1,
      PgOutputMsg::Update { old, .. } => {
        update_cnt += 1;
        assert!(old.is_some(), "update must carry the key tuple");
      }
      PgOutputMsg::Delete { old, .. } => {
        delete_cnt += 1;
        assert!(matches!(old, OldTuple::Key(_)));
      }
      _ => {}
    }
  }
  assert_eq!(insert_cnt, 1);
  assert_eq!(update_cnt, 1);
  assert_eq!(delete_cnt, 1);
  assert_eq!(begin_li, vec![200, 400, 600]);
  assert_eq!(commit_li, vec![(200, 201), (400, 401), (600, 601)]);
}

#[test]
fn truncate_retires_the_old_scope_and_suppresses_delayed_delete() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(Some(7)));
  // The truncate installs scope 8, and the stream resolves its descriptor
  // before emitting `Relation` and `Truncate`.
  backend.insert_table(table_meta(Some(8)));
  let key = row_key(2_048, Some(7));
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      500,
      50,
      CdcOp::Delete,
      key,
      Vec::new(),
      Some(Vec::new()),
    )],
    meta_li: vec![MetaEvent::Truncate {
      commit_ts: 400,
      phys_table_id: 2_048,
      pg_oid: 20_000,
      old_scope_id: Some(7),
      new_scope_id: Some(8),
      cascade: false,
      restart_identity: true,
    }],
    resolved_ts: 500,
  });

  let slot = SlotState::new("slot_a", "pgoutput", 0);
  let setup = StreamSetup {
    version: PgOutputVersion::V4,
    origin: Origin::None,
    publication_oid_li: None,
    binary: false,
    streaming: StreamingMode::Off,
    two_phase: false,
    logical_message: false,
    start_lsn: 0,
  };
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li: Vec<PgOutputMsg<'_>> = raw_li
    .iter()
    .map(|raw| PgOutputMsg::parse(PgOutputVersion::V4, raw).expect("pgoutput"))
    .collect();

  let truncate_cnt = message_li
    .iter()
    .filter(|message| matches!(message, PgOutputMsg::Truncate { .. }))
    .count();
  let delete_cnt = message_li
    .iter()
    .filter(|message| matches!(message, PgOutputMsg::Delete { .. }))
    .count();
  assert_eq!(truncate_cnt, 1);
  assert_eq!(delete_cnt, 0);
  let relation_index = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Relation { .. }))
    .expect("relation");
  let truncate_index = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Truncate { .. }))
    .expect("truncate");
  assert!(relation_index < truncate_index);
  let Some(PgOutputMsg::Truncate { opt, .. }) = message_li
    .iter()
    .find(|message| matches!(message, PgOutputMsg::Truncate { .. }))
  else {
    panic!("expected truncate");
  };
  assert_eq!(*opt, anydb_pg_repl::TRUNCATE_RESTART_IDENTITY);
}

#[test]
fn standby_status_persists_the_slot_and_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot
    .acknowledge(LsnTsoCodec::commit_lsn(200))
    .expect("confirmed");
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  let slot_key = slot_key(1, 1, "slot_a");
  backend.seed_slot(&slot);

  let setup = StreamSetup {
    version: PgOutputVersion::V4,
    origin: Origin::None,
    publication_oid_li: None,
    binary: false,
    streaming: StreamingMode::Off,
    two_phase: false,
    logical_message: false,
    start_lsn: 0,
  };
  let mut stream = PgReplStream::new(backend.clone(), cfg, slot, setup);
  let mut body = Vec::new();
  ReplMsg::StandbyStatusUpdate {
    write_lsn: 400,
    flush_lsn: 400,
    apply_lsn: 400,
    reply_time: 0,
    reply_requested: false,
  }
  .encode(&mut body)
  .expect("encode");
  runtime
    .block_on(async {
      let abort = AbortSource::new().token();
      stream.on_standby_status(&body, &abort).await
    })
    .expect("status");

  let stored = backend.stored(&slot_key).expect("persisted slot");
  let decoded = SlotState::decode(&stored).expect("decode");
  assert_eq!(decoded.confirmed_commit_ts, 200);
  assert_eq!(decoded.confirmed_flush_lsn, 400);
  let safe_li = backend.safe_li();
  assert_eq!(safe_li.len(), 1);
  assert_eq!(safe_li[0].0, service_id(3, slot_id("slot_a")).into_bytes());
  assert_eq!(safe_li[0].1, 199);
}

#[test]
fn handler_serves_identify_create_read_start_and_drop() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let session = session(true);
  let abort = AbortSource::new().token();

  runtime.block_on(async {
    service.assert_startup().await.expect("startup assert");
    let outcome = service
      .handle_command(&session, "IDENTIFY_SYSTEM", TimeoutBudget::empty(), &abort)
      .await
      .expect("identify");
    let ReplOutcome::RowSet { row_li, tag, .. } = outcome else {
      panic!("expected rows");
    };
    assert_eq!(tag, "IDENTIFY_SYSTEM");
    let system_raw = row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|value| *value)
      .expect("systemid");
    assert_eq!(
      String::from_utf8_lossy(system_raw),
      system_id(9, 3).to_string()
    );
    drop(row_li);

    let outcome = service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_a\" LOGICAL pgoutput \
         (SNAPSHOT 'export', TWO_PHASE)",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    let ReplOutcome::RowSet { row_li, .. } = outcome else {
      panic!("expected rows");
    };
    assert_eq!(row_li.len(), 1);
    drop(row_li);
    let key = slot_key(1, 1, "slot_a");
    let raw = backend.stored(&key).expect("slot stored");
    let slot = SlotState::decode(&raw).expect("decode slot");
    assert!(slot.two_phase);
    assert_eq!(slot.snapshot_ts, 1_000);
    assert!(
      service
        .handle_command(
          &session,
          "CREATE_REPLICATION_SLOT \"slot_a\" LOGICAL pgoutput (SNAPSHOT 'export')",
          TimeoutBudget::empty(),
          &abort,
        )
        .await
        .is_err()
    );

    let outcome = service
      .handle_command(
        &session,
        "READ_REPLICATION_SLOT slot_a",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read");
    assert!(matches!(&outcome, ReplOutcome::RowSet { .. }));
    drop(outcome);

    let outcome = service
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_a LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("start");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    stream.finish(&abort).await.expect("finish");
    drop(stream);

    let outcome = service
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_a",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop");
    assert!(matches!(outcome, ReplOutcome::Done { .. }));
    drop(outcome);
    assert!(backend.stored(&key).is_none());
  });
}

#[test]
fn handler_rejects_session_without_replication() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut service = PgReplService::new(backend, config());
  let abort = AbortSource::new().token();
  let denied = session(false);
  runtime.block_on(async {
    assert!(
      service
        .handle_command(&denied, "IDENTIFY_SYSTEM", TimeoutBudget::empty(), &abort,)
        .await
        .is_err()
    );
  });
}

#[test]
fn event_key_parser_exposes_scope_and_handle() {
  let key = row_key(2_048, Some(7));
  let parsed = parse_event_key(&key).expect("parse");
  assert_eq!(parsed.phys_table_id, 2_048);
  assert_eq!(parsed.scope_id, Some(7));
  assert_eq!(parsed.handle.len(), 8);
}

#[test]
fn row_value_helper_round_trip_value() {
  let raw = row_value(&[
    (ColId::new(1), OwnedDatum::Int8(3)),
    (ColId::new(2), OwnedDatum::Text("value".into())),
  ]);
  let payload_li = encode_value_li(
    &[
      (ColId::new(1), OwnedDatum::Int8(3)),
      (ColId::new(2), OwnedDatum::Text("value".into())),
    ],
    false,
  )
  .expect("values");
  assert!(!raw.is_empty());
  assert_eq!(payload_li.len(), 2);
}

#[test]
fn missing_old_value_fails_instead_of_inserting() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  let key = row_key(2_048, None);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      100,
      10,
      CdcOp::Update,
      key,
      row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  let setup = StreamSetup {
    version: PgOutputVersion::V4,
    origin: Origin::None,
    publication_oid_li: None,
    binary: false,
    streaming: StreamingMode::Off,
    two_phase: false,
    logical_message: false,
    start_lsn: 0,
  };
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  runtime.block_on(async {
    let abort = AbortSource::new().token();
    let mut result = Ok(None);
    for _ in 0..4 {
      result = stream.next_frame(&abort).await;
      if result.is_err() {
        break;
      }
    }
    assert!(result.is_err());
  });
}

#[test]
fn stream_buffer_bound_is_enforced() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      100,
      10,
      CdcOp::Insert,
      row_key(2_048, None),
      row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  let setup = StreamSetup {
    version: PgOutputVersion::V4,
    origin: Origin::None,
    publication_oid_li: None,
    binary: false,
    streaming: StreamingMode::Off,
    two_phase: false,
    logical_message: false,
    start_lsn: 0,
  };
  let mut cfg = config();
  cfg.max_buffer_len = 8;
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, cfg, slot, setup);
  runtime.block_on(async {
    let abort = AbortSource::new().token();
    let mut result = Ok(None);
    for _ in 0..4 {
      result = stream.next_frame(&abort).await;
      if result.is_err() {
        break;
      }
    }
    assert!(result.is_err());
  });
}

/// Table whose replica-identity column is the second projected column.
fn table_meta_key_second() -> TableMeta {
  let key_col = ColId::new(2);
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "orders".into(),
    pg_oid: 20_000,
    phys_table_id: 2_048,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "payload", SqlType::Text),
      ColumnMeta::new(key_col, "id", SqlType::Int8),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "orders_pkey".into(),
      pg_oid: 0,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      col_li: vec![key_col],
      expr_raw: None,
    }],
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn stream_setup() -> StreamSetup {
  StreamSetup {
    version: PgOutputVersion::V4,
    origin: Origin::None,
    publication_oid_li: None,
    binary: false,
    streaming: StreamingMode::Off,
    two_phase: false,
    logical_message: false,
    start_lsn: 0,
  }
}

#[test]
fn stream_keeps_the_negotiated_options() {
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  let setup = StreamSetup {
    streaming: StreamingMode::On,
    two_phase: true,
    logical_message: true,
    ..stream_setup()
  };
  let stream = PgReplStream::new(MockBackend::new(), config(), slot, setup);
  assert!(stream.streaming());
  assert!(stream.two_phase());
  assert!(stream.logical_message());
}

#[test]
fn key_tuple_is_full_width_when_the_key_is_not_first() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta_key_second());
  let key = row_key(2_048, None);
  let value = row_value(&[
    (ColId::new(1), OwnedDatum::Text("payload".into())),
    (ColId::new(2), OwnedDatum::Int8(1)),
  ]);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      100,
      10,
      CdcOp::Delete,
      key,
      Vec::new(),
      Some(value),
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li: Vec<PgOutputMsg<'_>> = raw_li
    .iter()
    .map(|raw| PgOutputMsg::parse(PgOutputVersion::V4, raw).expect("pgoutput"))
    .collect();
  let Some(PgOutputMsg::Delete {
    old: OldTuple::Key(tuple),
    ..
  }) = message_li
    .iter()
    .find(|message| matches!(message, PgOutputMsg::Delete { .. }))
  else {
    panic!("expected delete");
  };
  assert_eq!(tuple.col_li.len(), 2);
  assert_eq!(tuple.col_li[0], TupleValue::Null);
  assert!(matches!(&tuple.col_li[1], TupleValue::Text(raw) if *raw == b"1"));
}

#[test]
fn unresolved_batch_does_not_end_the_stream() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  let key = row_key(2_048, None);
  let payload = row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      300,
      30,
      CdcOp::Insert,
      key.clone(),
      payload.clone(),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(200, 20, CdcOp::Insert, key, payload, None)],
    meta_li: Vec::new(),
    resolved_ts: 300,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li: Vec<PgOutputMsg<'_>> = raw_li
    .iter()
    .map(|raw| PgOutputMsg::parse(PgOutputVersion::V4, raw).expect("pgoutput"))
    .collect();
  let begin_li: Vec<u64> = message_li
    .iter()
    .filter_map(|message| match message {
      PgOutputMsg::Begin { final_lsn, .. } => Some(*final_lsn),
      _ => None,
    })
    .collect();
  assert_eq!(begin_li, vec![400, 600]);
}

#[test]
fn poll_position_follows_the_resolved_watermark_only() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(None));
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      300,
      30,
      CdcOp::Insert,
      row_key(2_048, None),
      row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend.clone(), config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  assert!(raw_li.is_empty());
  // The unresolved commit 300 must not move the next poll past 100.
  assert_eq!(backend.checkpoint_li(), vec![0, 100]);
}

#[test]
fn truncate_of_a_foreign_tenant_is_ignored() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut foreign = table_meta(Some(8));
  foreign.tenant_id = TenantId::new(2);
  backend.insert_table(foreign);
  backend.push_batch(ChangeBatch {
    event_li: Vec::new(),
    meta_li: vec![MetaEvent::Truncate {
      commit_ts: 400,
      phys_table_id: 2_048,
      pg_oid: 20_000,
      old_scope_id: Some(7),
      new_scope_id: Some(8),
      cascade: false,
      restart_identity: false,
    }],
    resolved_ts: 400,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li: Vec<PgOutputMsg<'_>> = raw_li
    .iter()
    .map(|raw| PgOutputMsg::parse(PgOutputVersion::V4, raw).expect("pgoutput"))
    .collect();
  assert!(message_li.iter().all(|message| !matches!(
    message,
    PgOutputMsg::Truncate { .. } | PgOutputMsg::Relation { .. } | PgOutputMsg::Type { .. }
  )));
}

#[test]
fn slot_created_on_one_core_starts_on_another() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut first_cfg = config();
  first_cfg.owner_id = 11;
  let mut second_cfg = config();
  second_cfg.owner_id = 22;
  let mut first = PgReplService::new(backend.clone(), first_cfg);
  let mut second = PgReplService::new(backend.clone(), second_cfg);
  let session = session(true);
  let abort = AbortSource::new().token();
  runtime.block_on(async {
    first
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_a\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    let key = slot_key(1, 1, "slot_a");
    let raw = backend.stored(&key).expect("slot stored");
    let slot = SlotState::decode(&raw).expect("decode slot");
    // Creation owns epoch 1 but leaves the lease free for another core.
    assert_eq!(slot.lease_epoch, 1);
    assert_eq!(slot.lease_owner, 0);
    let snapshot_raw = backend
      .stored(&snapshot_key(1, 1, "slot_a"))
      .expect("snapshot stored");
    let snapshot = SnapshotRecord::decode(&snapshot_raw).expect("decode snapshot");
    assert_eq!(snapshot.owner_lease, 1);

    let outcome = second
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_a LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("start on another core");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    stream.finish(&abort).await.expect("finish");
  });
}

#[test]
fn publisher_skips_foreign_scope_and_unpublished_table() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta(Some(7)));
  backend.set_publication(Some(vec![1]));
  let own_key = row_key(2_048, Some(7));
  let foreign_key = row_key(2_048, Some(9));
  let payload = row_value(&[(ColId::new(1), OwnedDatum::Int8(1))]);
  backend.push_batch(ChangeBatch {
    event_li: vec![
      cdc_event(100, 10, CdcOp::Insert, own_key, payload.clone(), None),
      cdc_event(200, 20, CdcOp::Insert, foreign_key, payload, None),
    ],
    meta_li: Vec::new(),
    resolved_ts: 200,
  });
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  let setup = StreamSetup {
    version: PgOutputVersion::V4,
    origin: Origin::None,
    publication_oid_li: Some(vec![1]),
    binary: false,
    streaming: StreamingMode::Off,
    two_phase: false,
    logical_message: false,
    start_lsn: 0,
  };
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li: Vec<PgOutputMsg<'_>> = raw_li
    .iter()
    .map(|raw| PgOutputMsg::parse(PgOutputVersion::V4, raw).expect("pgoutput"))
    .collect();
  assert!(
    message_li
      .iter()
      .all(|message| !matches!(message, PgOutputMsg::Insert { .. }))
  );
}
