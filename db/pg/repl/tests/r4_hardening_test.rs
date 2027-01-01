//! Regression tests for fail-closed wire validation, lease/cleanup propagation,
//! and strict encoder/decoder metadata checks.

use core::{cell::RefCell, num::NonZeroU32};
use std::{io, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, ReplicaIdentity, TableMeta};
use anydb_cdc::CdcOrigin;
use anydb_pg_net::NetCfg;
use anydb_pg_proto::{
  DynamicOidMap, PgOutputMsg, PgOutputVersion, ReplHandlerSpi, ReplMsg, ReplStreamSpi,
};
use anydb_pg_repl::{
  ChangeBatch, Error, InboundColumn, InboundRelation, InboundRow, InboundSink, Origin,
  PgReplService, PgReplSink, PgReplStream, PgReplSubscriber, PublishedRowFilter, ReplBackend,
  ReplConfig, ReplWrite, Result, RowChange, RowOp, SlotState, SslMode, StreamSetup, StreamingMode,
  SubscriberCfg, decode_inbound_row, encode_row_cell_li, encode_row_cell_with, encode_value_li,
  slot_key,
};
use anydb_pg_server::{Incoming, Listener};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, EngineId, KeyspaceId, PrincipalId, SqlType, TenantId,
};
use anydb_store::encode_row_xmin;
use anydb_tuple::{RowKeyAad, record_prefix_arr};
use hio::{MockRuntime, current_net_core};
use hio_exec::timeout;
use hio_sync::AbortSource;
use ihash::HashMap;
use pg_copy_wire::BinaryWriter;

#[derive(Default)]
struct ProbeSink {
  rows: Vec<Vec<Option<Vec<u8>>>>,
  abort_cnt: u32,
}

impl InboundSink for ProbeSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    self.abort_cnt += 1;
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, row: &InboundRow) -> Result<()> {
    self.rows.push(row.value_li.clone());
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

  async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
    Ok(())
  }
}

fn data_row(field_li: &[Option<&[u8]>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(field_li.len() as i16).to_be_bytes());
  for field in field_li {
    match field {
      Some(bytes) => {
        out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        out.extend_from_slice(bytes);
      }
      None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
    }
  }
  out
}

#[hio::test]
async fn subscriber_run_fails_closed_on_unexpected_eof() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let Incoming::Conn(mut conn) = listener.accept().await? else {
      return Err(io::Error::other("expected connection"));
    };
    conn.read_startup().await?;
    conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
    conn.write_frame(b'Z', b"I").await?;
    conn.flush().await?;
    let _ = conn.read_frame().await?;
    conn.write_frame(b'W', &[0, 0, 0]).await?;
    conn.flush().await?;
    // Close without sending `CopyDone` (`b'c'`).
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut cfg = SubscriberCfg::new("127.0.0.1", addr.port(), "repl", "app", "pw", "slot");
    cfg.ssl_mode = SslMode::Disable;
    let mut sub = PgReplSubscriber::connect(cfg)
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;
    sub
      .start_replication(0)
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;
    let mut sink = ProbeSink::default();
    let abort = AbortSource::new().token();
    let res = sub.run(&mut sink, &abort).await;
    Ok::<(ProbeSink, Result<()>), io::Error>((sink, res))
  };

  let ((), (sink, res)) = timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("subscriber EOF test timed out"))??;
  assert!(
    matches!(res, Err(Error::Backend(_))),
    "unexpected EOF must fail closed, got {res:?}"
  );
  assert_eq!(sink.abort_cnt, 1);
  Ok(())
}

async fn run_copy_with_frames(binary: bool, frames: Vec<(u8, Vec<u8>)>) -> io::Result<Result<u64>> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let Incoming::Conn(mut conn) = listener.accept().await? else {
      return Err(io::Error::other("expected connection"));
    };
    conn.read_startup().await?;
    conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
    conn.write_frame(b'Z', b"I").await?;
    conn.flush().await?;
    while let Some(frame) = conn.read_frame().await? {
      if frame.tag != b'Q' {
        continue;
      }
      let query = String::from_utf8_lossy(frame.body);
      if query.contains("pg_class c") && query.contains("pg_attribute") {
        let row = data_row(&[
          Some(b"42"),
          Some(b"d"),
          Some(b"1"),
          Some(b"id"),
          Some(b"25"),
          Some(b"-1"),
          Some(b"t"),
        ]);
        conn.write_frame(b'D', &row).await?;
        conn.write_frame(b'Z', b"I").await?;
        conn.flush().await?;
      } else if query.contains("pg_get_publication_tables") {
        conn.write_frame(b'D', &data_row(&[None])).await?;
        conn.write_frame(b'Z', b"I").await?;
        conn.flush().await?;
      } else if query.starts_with("COPY ") {
        for (tag, body) in &frames {
          conn.write_frame(*tag, body).await?;
        }
        conn.flush().await?;
        break;
      }
    }
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut cfg = SubscriberCfg::new("127.0.0.1", addr.port(), "repl", "app", "pw", "slot");
    cfg.ssl_mode = SslMode::Disable;
    cfg.binary = binary;
    cfg.publication_li = vec![String::from("pub1")];
    let mut sub = PgReplSubscriber::connect(cfg)
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;
    let mut sink = ProbeSink::default();
    let res = sub
      .copy_initial_table("public", "t", &PublishedRowFilter::Unrestricted, &mut sink)
      .await;
    Ok::<Result<u64>, io::Error>(res)
  };

  let ((), res) = timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("copy protocol test timed out"))??;
  Ok(res)
}

#[hio::test]
async fn copy_initial_table_rejects_corrupt_copy_out_and_missing_copy_done() -> io::Result<()> {
  type CopyFrameCase = (bool, Vec<(u8, Vec<u8>)>);
  let bad_cases: Vec<CopyFrameCase> = vec![
    // Empty CopyOutResponse.
    (
      true,
      vec![(b'H', vec![]), (b'c', vec![]), (b'Z', b"I".to_vec())],
    ),
    // Invalid CopyOutResponse format byte `2`.
    (
      false,
      vec![(b'H', vec![2, 0, 0]), (b'c', vec![]), (b'Z', b"I".to_vec())],
    ),
    // Truncated CopyOutResponse column list.
    (
      true,
      vec![(b'H', vec![1, 0, 1]), (b'c', vec![]), (b'Z', b"I".to_vec())],
    ),
    // Column format disagrees with stream format.
    (
      true,
      vec![
        (b'H', vec![1, 0, 1, 0, 0]),
        (b'c', vec![]),
        (b'Z', b"I".to_vec()),
      ],
    ),
    // CopyData before CopyOutResponse.
    (
      false,
      vec![
        (b'd', b"1\n".to_vec()),
        (b'c', vec![]),
        (b'Z', b"I".to_vec()),
      ],
    ),
    // ReadyForQuery without CopyDone.
    (false, vec![(b'H', vec![0, 0, 0]), (b'Z', b"I".to_vec())]),
    // Binary CopyDone without header/trailer.
    (
      true,
      vec![(b'H', vec![1, 0, 0]), (b'c', vec![]), (b'Z', b"I".to_vec())],
    ),
    // ErrorResponse missing `M` field.
    (
      false,
      vec![
        (b'E', b"SERROR\0C42000\0\0".to_vec()),
        (b'Z', b"I".to_vec()),
      ],
    ),
  ];
  for (idx, (binary, frames)) in bad_cases.into_iter().enumerate() {
    let res = run_copy_with_frames(binary, frames).await?;
    assert!(
      matches!(res, Err(Error::Protocol(_))),
      "case {idx} must fail closed with Protocol error, got {res:?}"
    );
  }

  // Multi-frame binary COPY succeeds while reusing `BinaryCopyParser::col_li`.
  let mut frame1 = Vec::new();
  BinaryWriter::write_header(&mut frame1);
  frame1.extend_from_slice(&1_i16.to_be_bytes());
  frame1.extend_from_slice(&1_i32.to_be_bytes());
  frame1.push(b'a');
  let frame2 = [&1_i16.to_be_bytes()[..], &1_i32.to_be_bytes()[..], b"b"].concat();
  let frame3 = (-1_i16).to_be_bytes().to_vec();
  let ok = run_copy_with_frames(
    true,
    vec![
      (b'H', vec![1, 0, 1, 0, 1]),
      (b'd', frame1),
      (b'd', frame2),
      (b'd', frame3),
      (b'c', vec![]),
      (b'Z', b"I".to_vec()),
    ],
  )
  .await?;
  assert_eq!(ok.expect("valid multi-frame binary copy"), 2);
  Ok(())
}

#[derive(Default)]
struct FailBackendState {
  row_map: HashMap<Vec<u8>, Vec<u8>>,
  tso: u64,
  fail_get: bool,
  fail_write_atomic: bool,
  fail_write_atomic_on_delete: bool,
  fail_safe_point: bool,
  fail_cas: bool,
}

#[derive(Clone, Default)]
struct FailBackend {
  inner: Rc<RefCell<FailBackendState>>,
}

impl FailBackend {
  fn stored(&self, key: &[u8]) -> Option<Vec<u8>> {
    self.inner.borrow().row_map.get(key).cloned()
  }
}

impl ReplBackend for FailBackend {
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
    if self.inner.borrow().fail_get {
      return Err(Error::Backend("injected get failure".into()));
    }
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
    if state.fail_cas {
      return Ok(false);
    }
    if state.row_map.get(key).map(Vec::as_slice) != expected {
      return Ok(false);
    }
    state.row_map.insert(key.to_vec(), new.to_vec());
    Ok(true)
  }

  async fn write_atomic(
    &self,
    guard_li: &[(Vec<u8>, Option<Vec<u8>>)],
    write_li: &[ReplWrite],
  ) -> Result<bool> {
    let mut state = self.inner.borrow_mut();
    if state.fail_write_atomic
      || (state.fail_write_atomic_on_delete
        && write_li
          .iter()
          .any(|write| matches!(write, ReplWrite::Delete { .. })))
    {
      return Err(Error::Backend("injected write_atomic failure".into()));
    }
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

  async fn delete(&self, key: &[u8]) -> Result<()> {
    self.inner.borrow_mut().row_map.remove(key);
    Ok(())
  }

  async fn poll(&mut self, _checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    Ok(None)
  }

  async fn table(&self, _phys_table_id: i64) -> Result<Option<TableMeta>> {
    Ok(Some(ext_table_meta()))
  }

  async fn schema_name(&self, _schema_id: u64) -> Result<String> {
    Ok("public".into())
  }

  async fn update_service_safe_point(
    &self,
    _service_id: &str,
    _safe_point: u64,
    _ttl: i64,
  ) -> Result<()> {
    if self.inner.borrow().fail_safe_point {
      return Err(Error::Backend("injected safe point failure".into()));
    }
    Ok(())
  }

  async fn delete_service_safe_point(&self, _service_id: &str) -> Result<()> {
    Ok(())
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    Ok(None)
  }
}

fn ext_table_meta() -> TableMeta {
  let id = ColId::new(1);
  let vec_col = ColId::new(2);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "ext_t".into(),
    pg_oid: 20_000,
    phys_table_id: 4_096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(id, "id", SqlType::Int8),
      ColumnMeta::new(vec_col, "v", SqlType::Vector),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "ext_t_pkey".into(),
      pg_oid: NonZeroU32::MIN,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![id],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn config() -> ReplConfig {
  ReplConfig::try_new(OrgId::new(1), DatabaseId::new(1), "app").expect("config")
}

fn session() -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    tenant_name: "org".into(),
    db_id: SpiDatabaseId::new(1),
    db_name: "app".into(),
    principal_id: PrincipalId::new(1).expect("principal"),
    principal_name: "repl".into(),
    is_superuser: true,
    is_system: false,
    can_replicate: true,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

fn setup() -> StreamSetup {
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
fn service_cleanup_and_create_rollback_propagate_errors() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = FailBackend::default();
  backend.inner.borrow_mut().tso = 1_000;
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let sess = session();

  runtime.block_on(Box::pin(async {
    service
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"tmp_err\" TEMPORARY LOGICAL pgoutput",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create temporary slot");
    backend.inner.borrow_mut().fail_write_atomic = true;
    service.cleanup().await;
    assert!(matches!(
      service.last_cleanup_error(),
      Some(Error::Backend(msg)) if msg == "injected write_atomic failure"
    ));

    {
      let mut state = backend.inner.borrow_mut();
      state.fail_write_atomic = false;
      state.fail_write_atomic_on_delete = true;
      state.fail_safe_point = true;
    }
    let diag = service
      .handle_command(
        &sess,
        "CREATE_REPLICATION_SLOT \"rb_err\" LOGICAL pgoutput",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .err()
      .expect("create_slot must propagate combined safe_point and rollback error");
    assert!(diag.message.contains("injected safe point failure"));
    assert!(diag.message.contains("injected write_atomic failure"));
  }));
}

#[test]
fn failed_stream_setup_and_persist_finish_failure_release_lease() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = FailBackend::default();
  let cfg = config();
  let key = slot_key(1, 1, "slot_leak");

  let insert_leased = |name: &str| {
    let mut slot = SlotState::try_new(name, "pgoutput", 0).expect("slot");
    slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
    backend
      .inner
      .borrow_mut()
      .row_map
      .insert(key.clone(), slot.encode().expect("encode"));
    slot
  };

  // 1. `PgReplStream::new` with invalid `start_lsn = 1` releases the KV lease on `finish()`.
  let slot = insert_leased("slot_leak");
  let mut bad_setup = setup();
  bad_setup.start_lsn = 1;
  let mut stream = PgReplStream::new(
    backend.clone(),
    cfg.clone(),
    slot.clone(),
    bad_setup.clone(),
  );
  let abort = AbortSource::new().token();
  let err = runtime
    .block_on(Box::pin(stream.finish(&abort)))
    .expect_err("finish surfaces deferred setup error after releasing lease");
  assert!(err.message.contains("LSN 1"));
  let released = SlotState::decode(&backend.stored(&key).expect("slot")).expect("decode");
  assert_eq!(released.lease_owner, 0);

  // 2. Dropping a failed `PgReplStream::new` without `finish()` also releases the KV lease.
  let slot2 = insert_leased("slot_leak");
  let stream2 = PgReplStream::new(backend.clone(), cfg.clone(), slot2, bad_setup);
  runtime.block_on(Box::pin(async {
    drop(stream2);
    for _ in 0..8 {
      hio::yield_now().await;
    }
  }));
  let released2 = SlotState::decode(&backend.stored(&key).expect("slot")).expect("decode");
  assert_eq!(released2.lease_owner, 0);

  // 3. If `persist_finish` fails in `next_frame`, `stream.finish()` still cleans up.
  let slot3 = insert_leased("slot_leak");
  let mut stream3 = PgReplStream::try_new(backend.clone(), cfg, slot3, setup()).expect("stream");
  runtime.block_on(Box::pin(async {
    let _ = stream3.next_frame(&abort).await.expect("CopyBothStart");
    backend.inner.borrow_mut().fail_get = true;
    let err = stream3
      .next_frame(&abort)
      .await
      .expect_err("persist_finish failure in next_frame must propagate");
    assert!(err.message.contains("injected get failure"));
    backend.inner.borrow_mut().fail_get = false;
    stream3
      .finish(&abort)
      .await
      .expect("finish retries cleanup");
  }));
  let released3 = SlotState::decode(&backend.stored(&key).expect("slot")).expect("decode");
  assert_eq!(released3.lease_owner, 0);
}

#[test]
fn ensure_relation_overflow_preserves_type_announcer_and_strict_codecs() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = FailBackend::default();
  let mut cfg = config();
  // Large enough for `Keepalive` (18) + `Relation` (69) and `Type` (44) + `Relation` (69) + `Insert` (49),
  // too small for `Keepalive` (18) + `Begin` (46) + `Type` (44) + `Relation` (69).
  cfg.max_buffer_len = 170;
  let slot = SlotState::try_new("slot_rel", "pgoutput", 0).expect("slot");
  backend
    .inner
    .borrow_mut()
    .row_map
    .insert(slot_key(1, 1, "slot_rel"), slot.encode().expect("encode"));
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");

  let mut row_key = record_prefix_arr(4_096).to_vec();
  row_key.extend_from_slice(b"\x00\x00\x00\x00\x00\x00\x00\x01");
  let aad = RowKeyAad::new(KeyspaceId::new(3).expect("ks"), &row_key);
  let value = encode_row_xmin(
    &[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Vector(vec![1.0, 2.0])),
    ],
    0,
    aad,
  )
  .expect("encode row");
  let change = RowChange {
    op: RowOp::Insert,
    key: &row_key,
    value: Some(&value),
    old_value: None,
    origin: CdcOrigin::Local,
  };

  runtime.block_on(Box::pin(async {
    assert!(sink.queue_keepalive().expect("keepalive"));
    sink.begin_txn(100, 10, false).expect("begin");
    let err = sink
      .apply_row(100, &change)
      .await
      .expect_err("overflow on Type+Relation must fail");
    assert!(matches!(err, Error::BufferOverflow(170)), "got {err:?}");
    // Drain the queued `Keepalive` and `Begin` frames so `Type` + `Relation` + `Insert` fit on retry.
    assert!(sink.pop_queued().is_some());
    assert!(sink.pop_queued().is_some());
    assert!(sink.pop_queued().is_none());
    sink.apply_row(100, &change).await.expect("retry succeeds");
  }));

  let mut seen_type = false;
  let mut seen_relation = false;
  while let Some(body) = sink.pop_queued() {
    let ReplMsg::XLogData { data, .. } = ReplMsg::parse(&body).expect("repl") else {
      continue;
    };
    match PgOutputMsg::parse(PgOutputVersion::V4, data).expect("pgoutput") {
      PgOutputMsg::Type {
        typname: "vector", ..
      } => {
        assert!(!seen_relation, "Type must precede Relation");
        seen_type = true;
      }
      PgOutputMsg::Relation {
        relname: "ext_t", ..
      } => {
        seen_relation = true;
      }
      _ => {}
    }
  }
  assert!(
    seen_type,
    "Type('Y') must still be emitted after overflow retry"
  );
  assert!(seen_relation, "Relation('R') must be emitted after retry");

  // Verify `encode_value_li`, `encode_row_cell_li`, `encode_row_cell_with`, and `InboundRow::is_binary`.
  let vals = vec![(ColId::new(1), OwnedDatum::Int8(1))];
  assert!(matches!(
    encode_value_li(&vals, &[], false),
    Err(Error::Protocol(_))
  ));
  assert!(matches!(
    encode_row_cell_with(&vals, &[], true, &[false]),
    Err(Error::Protocol(_))
  ));
  assert!(matches!(
    encode_row_cell_with(&vals, &[SqlType::Int8], true, &[]),
    Err(Error::Protocol(_))
  ));
  assert!(matches!(
    encode_row_cell_li(
      &ext_table_meta(),
      &[(ColId::new(999), OwnedDatum::Int8(1))],
      false
    ),
    Err(Error::Protocol(_))
  ));

  let row = InboundRow {
    value_li: vec![Some(b"1".to_vec())],
    binary_li: Vec::new(),
  };
  assert!(matches!(row.is_binary(0), Err(Error::Protocol(_))));
  let rel = InboundRelation {
    rel_id: 1,
    nspname: "public".into(),
    relname: "t".into(),
    replica_identity: b'd',
    col_li: vec![InboundColumn {
      name: "id".into(),
      flag: 1,
      remote_oid: 20,
      type_modifier: -1,
      sql_type: Some(SqlType::Int8),
      elem_type: None,
    }],
  };
  assert!(matches!(
    decode_inbound_row(&rel, &row, &DynamicOidMap::new()),
    Err(Error::Protocol(_))
  ));

  // Verify `fenced_error` propagates corrupt persisted slot state instead of epoch 0.
  let mut slot_f = SlotState::try_new("slot_corrupt", "pgoutput", 0).expect("slot");
  slot_f.acquire(11, 1, 10_000_000).expect("acquire");
  let corrupt_key = slot_key(1, 1, "slot_corrupt");
  backend
    .inner
    .borrow_mut()
    .row_map
    .insert(corrupt_key, b"corrupt".to_vec());
  backend.inner.borrow_mut().fail_cas = true;
  let mut corrupt_sink = PgReplSink::new(backend, config(), slot_f, setup()).expect("sink");
  let fence_res = runtime.block_on(Box::pin(corrupt_sink.persist_finish()));
  assert!(
    matches!(fence_res, Err(Error::Corrupt(_))),
    "expected Corrupt from fenced_error on corrupt slot row, got {fence_res:?}"
  );
}
