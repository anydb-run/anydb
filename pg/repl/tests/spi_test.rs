//! `ReplSinkSpi` and `ReplSourceSpi` contract over the shared `engine/cdc` types.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, EngineKind, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TenantId,
  TierPolicy, Tso,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, ReplicaIdentity, TableMeta};
use anydb_engine_spi::{
  CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSinkSpi, ReplSourceSpi,
};
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion, ReplMsg};
use anydb_pg_repl::{
  ChangeBatch, InboundRelation, InboundRow, InboundSink, InboundState, Origin, PgReplSink,
  PgReplSource, REPL_SOURCE_TAG, ReplBackend, ReplConfig, Result, SlotState, StreamSetup, slot_key,
};
use anydb_store::encode_row;
use anydb_tuple::{TABLE_PREFIX, encode_i64};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::HashMap;

/// One recorded PD service safe-point update.
type SafePointRecord = (Vec<u8>, u64, i64);

#[derive(Default)]
struct MockState {
  row_map: HashMap<Vec<u8>, Vec<u8>>,
  read_map: HashMap<Vec<u8>, Vec<u8>>,
  safe_li: Vec<SafePointRecord>,
}

#[derive(Clone, Default)]
struct MockBackend {
  inner: Rc<RefCell<MockState>>,
}

impl MockBackend {
  fn new() -> Self {
    Self::default()
  }

  fn seed_slot(&self, slot: &SlotState) {
    let key = slot_key(1, 1, &slot.name);
    self.inner.borrow_mut().row_map.insert(key, slot.encode());
  }

  fn safe_cnt(&self) -> usize {
    self.inner.borrow().safe_li.len()
  }

  fn slot(&self, name: &str) -> SlotState {
    let key = slot_key(1, 1, name);
    let raw = self
      .inner
      .borrow()
      .row_map
      .get(&key)
      .cloned()
      .expect("slot row");
    SlotState::decode(&raw).expect("decode slot")
  }
}

impl ReplBackend for MockBackend {
  fn keyspace_id(&self) -> u32 {
    3
  }

  fn cluster_id(&self) -> u64 {
    9
  }

  fn current_tso(&self) -> u64 {
    0
  }

  fn current_lsn(&self) -> u64 {
    0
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
    if state.row_map.get(key).map(Vec::as_slice) != expected {
      return Ok(false);
    }
    state.row_map.insert(key.to_vec(), new.to_vec());
    Ok(true)
  }

  async fn delete(&self, key: &[u8]) -> Result<()> {
    self.inner.borrow_mut().row_map.remove(key);
    Ok(())
  }

  async fn poll(&mut self, _checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    Ok(None)
  }

  async fn read_at(&self, key: &[u8], _ts: u64) -> Result<Option<Vec<u8>>> {
    Ok(self.inner.borrow().read_map.get(key).cloned())
  }

  async fn table(&self, _phys_table_id: i64, _scope_id: Option<u64>) -> Result<Option<TableMeta>> {
    Ok(Some(table_meta()))
  }

  async fn schema_name(&self, _schema_id: u64) -> Result<String> {
    Ok("public".into())
  }

  async fn update_service_safe_point(
    &self,
    service_id: &[u8],
    safe_point: u64,
    ttl: i64,
  ) -> Result<()> {
    self
      .inner
      .borrow_mut()
      .safe_li
      .push((service_id.to_vec(), safe_point, ttl));
    Ok(())
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    Ok(None)
  }
}

fn table_meta() -> TableMeta {
  let id = ColId::new(1);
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
    column_li: vec![ColumnMeta::new(id, "id", SqlType::Int8)],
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

fn row_key() -> Vec<u8> {
  let mut key = vec![TABLE_PREFIX];
  key.extend_from_slice(&encode_i64(2_048));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(b"\x00\x00\x00\x00\x00\x00\x00\x01");
  key
}

fn config() -> ReplConfig {
  ReplConfig::new(TenantId::new(1), DatabaseId::new(1), "app")
}

fn setup() -> StreamSetup {
  StreamSetup {
    version: PgOutputVersion::V4,
    origin: Origin::None,
    publication_oid_li: None,
    binary: false,
    streaming: false,
    two_phase: false,
    logical_message: false,
  }
}

#[test]
fn sink_encodes_a_logical_batch_and_arms_the_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), config(), slot, setup());
  let key = row_key();
  let value = encode_row(&[(ColId::new(1), OwnedDatum::Int8(7))]).expect("encode row");
  let mutation = LogicalMutation {
    op: ChangeOp::Put,
    key: &key,
    value: Some(&value),
    old_value: None,
    start_ts: Tso::new(10),
    commit_ts: Tso::new(100),
    origin: CdcOrigin::Local,
  };
  let batch = LogicalBatch {
    engine: EngineKind::Pg,
    resolved_ts: Tso::new(100),
    mutation_li: &[mutation],
  };
  let abort = AbortSource::new().token();
  let mut body_li = Vec::new();
  runtime.block_on(async {
    let frame_li = sink
      .encode_batch(&batch, &abort)
      .await
      .expect("encode batch")
      .expect("encoded frames");
    body_li.extend(frame_li);
    sink.ack_watermark(Tso::new(100)).await.expect("ack");
  });

  let message_li: Vec<PgOutputMsg<'_>> = body_li
    .iter()
    .map(|body| match ReplMsg::parse(body).expect("repl frame") {
      ReplMsg::XLogData { data, .. } => {
        PgOutputMsg::parse(PgOutputVersion::V4, data).expect("pgoutput")
      }
      _ => panic!("expected XLogData"),
    })
    .collect();
  assert!(matches!(message_li[0], PgOutputMsg::Begin { .. }));
  assert!(
    message_li
      .iter()
      .any(|message| matches!(message, PgOutputMsg::Insert { .. }))
  );
  assert!(matches!(
    message_li.last(),
    Some(PgOutputMsg::Commit { .. })
  ));

  assert_eq!(backend.safe_cnt(), 1);
  let persisted = backend.slot("slot_a");
  assert_eq!(persisted.confirmed_commit_ts, 100);
  assert_eq!(
    persisted.confirmed_flush_lsn,
    anydb_pg_repl::LsnTsoCodec::commit_lsn(100)
  );
}

#[derive(Default)]
struct RecordSink {
  begin_li: Vec<u64>,
  commit_cnt: usize,
}

impl InboundSink for RecordSink {
  async fn begin(&mut self, txn_source: u64) -> Result<()> {
    self.begin_li.push(txn_source);
    Ok(())
  }

  async fn commit(&mut self) -> Result<()> {
    self.commit_cnt += 1;
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, _row: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn update(
    &mut self,
    _relation: &InboundRelation,
    _old: Option<&InboundRow>,
    _row: &InboundRow,
  ) -> Result<()> {
    Ok(())
  }

  async fn delete(&mut self, _relation: &InboundRelation, _key: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn truncate(&mut self, _rel_id_li: &[u32], _option: u8) -> Result<()> {
    Ok(())
  }

  async fn read_row(
    &mut self,
    _relation: &InboundRelation,
    _key: &InboundRow,
  ) -> Result<Option<InboundRow>> {
    Ok(None)
  }

  async fn copy_row(&mut self, _raw: &[u8]) -> Result<()> {
    Ok(())
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
    Ok(())
  }
}

#[test]
fn source_applies_a_tagged_batch_and_rejects_local_origins() {
  let runtime = MockRuntime::new().expect("runtime");
  let mut state = InboundState::new(PgOutputVersion::V4);
  let mut sink = RecordSink::default();
  let mut frame = Vec::new();
  PgOutputMsg::Begin {
    final_lsn: 100,
    commit_time: 1,
    xid: 10,
  }
  .encode(PgOutputVersion::V4, &mut frame)
  .expect("encode begin");
  let mutation = LogicalMutation {
    op: ChangeOp::Put,
    key: &[],
    value: Some(&frame),
    old_value: None,
    start_ts: Tso::new(10),
    commit_ts: Tso::new(100),
    origin: CdcOrigin::Replica(REPL_SOURCE_TAG),
  };
  let batch = LogicalBatch {
    engine: EngineKind::Pg,
    resolved_ts: Tso::new(100),
    mutation_li: &[mutation],
  };
  let abort = AbortSource::new().token();
  let checkpoint = runtime.block_on(async {
    let mut source = PgReplSource::new(&mut state, &mut sink);
    source.apply_batch(&batch, &abort).await
  });
  assert_eq!(checkpoint.expect("apply").get(), 100);
  assert_eq!(sink.begin_li, vec![u64::from(REPL_SOURCE_TAG)]);

  let local = [LogicalMutation {
    origin: CdcOrigin::Local,
    ..mutation
  }];
  let local_batch = LogicalBatch {
    engine: EngineKind::Pg,
    resolved_ts: Tso::new(100),
    mutation_li: &local,
  };
  let mut source = PgReplSource::new(&mut state, &mut sink);
  assert!(
    runtime
      .block_on(source.apply_batch(&local_batch, &abort))
      .is_err()
  );
}
