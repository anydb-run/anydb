//! Outbound plane alignment and the store snapshot cursor.

use core::future::Future;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, TenantId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp, MutationChange};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_queue::{AddId, QueueCfg, ValkeyQueue, XAddCfg};
use anydb_valkey_repl::{
  OutboundCfg, OutboundPlane, REPL_ID_LEN, RdbVersion, RdbWriter, ReplScope, SnapshotEntry,
  SnapshotValue, StoreSnapshotCursor, ValkeyCdcEncoder, decode_snapshot, is_repl_id,
};
use anydb_valkey_store::{
  PhysDb, SetCfg, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ValkeyType, View, ZAddCfg, ZItem,
  encode_meta, meta_key,
};
use hio::MockRuntime;

fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn scope() -> ReplScope {
  ReplScope::new(TenantId::new(1), DatabaseId::new(2))
}

fn plane() -> OutboundPlane {
  let mut plane = OutboundPlane::new();
  plane
    .ensure(scope(), PhysDb::identity(2), RespVersion::Resp2)
    .expect("outbound stream");
  plane
}

fn string_meta(version: u64, value: &[u8]) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::String,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: value.len() as i64,
    ext_header: value.to_vec(),
  })
  .expect("metadata")
}

#[test]
fn plane_appends_projected_rows_and_tracks_the_snapshot_boundary() {
  let mut plane = plane();
  let key = meta_key(TenantId::new(1), PhysDb::identity(2), b"user:1");
  let value = string_meta(5, b"value");
  let change_li = [CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  }];
  assert_eq!(plane.append_batch(10, &change_li).expect("append"), 1);
  let (offset, repl_id) = plane.identity(scope()).expect("identity");
  assert!(offset > 0);
  assert!(is_repl_id(&repl_id));
  assert_eq!(repl_id.len(), REPL_ID_LEN);

  // Rows committed at or below the watermark belong to the snapshot, so a full
  // resync starts after them.
  assert_eq!(plane.snapshot_offset(scope(), 10), Some(offset));
  let bytes = plane.slice_from(scope(), 0).expect("backlog");
  let frame = RespDecoder::new(&bytes).next_frame().unwrap().unwrap();
  assert_eq!(
    frame,
    RespFrame::Array(Some(vec![
      RespFrame::Bulk(Some(b"SELECT")),
      RespFrame::Bulk(Some(b"2")),
    ]))
  );
}

#[test]
fn plane_skips_a_resync_row_of_another_database() {
  let mut plane = plane();
  let key = meta_key(TenantId::new(1), PhysDb::identity(3), b"user:1");
  let value = string_meta(5, b"value");
  let change_li = [CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  }];
  assert_eq!(plane.append_batch(10, &change_li).expect("append"), 0);
  assert_eq!(plane.identity(scope()).expect("identity").0, 0);
}

#[test]
fn plane_registers_replica_links_and_acknowledgements() {
  let mut plane = plane();
  assert!(plane.attach(scope(), 7, "127.0.0.1", 6380));
  assert!(plane.wake(scope(), 7).is_some());
  assert!(plane.ack_client(7, 42));
  let replica_li = plane.replica_li(scope());
  assert_eq!(replica_li.len(), 1);
  assert_eq!(replica_li[0].port, 6380);
  assert_eq!(replica_li[0].ack_offset, 42);
  assert!(plane.detach_client(7));
  assert!(plane.replica_li(scope()).is_empty());
}

#[test]
fn cdc_encoder_emits_nothing_for_a_foreign_scope() {
  let mut encoder = ValkeyCdcEncoder::new(OutboundCfg::new(
    TenantId::new(1),
    DatabaseId::new(2),
    PhysDb::identity(2),
    RespVersion::Resp2,
  ));
  let key = meta_key(TenantId::new(9), PhysDb::identity(2), b"user:1");
  let value = string_meta(5, b"value");
  let mutation_li = [anydb_engine_spi::LogicalMutation {
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  }];
  let batch = anydb_engine_spi::LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts: Tso::new(10),
    mutation_li: &mutation_li,
  };
  assert!(encoder.encode_batch(&batch).expect("encode").is_none());
}

struct Fixture {
  store: Rc<ValkeyStore<MockTiKvClient>>,
  queue: Rc<ValkeyQueue<MockTiKvClient>>,
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("mock keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  let store = ValkeyStore::new(
    client.clone(),
    keyspace.clone(),
    TenantId::new(1),
    DatabaseId::new(2),
  )
  .expect("mock store");
  let queue = ValkeyQueue::new(
    client,
    keyspace,
    TenantId::new(1),
    DatabaseId::new(2),
    QueueCfg::default(),
  )
  .expect("mock queue");
  Fixture {
    store: Rc::new(store),
    queue: Rc::new(queue),
  }
}

fn seed(fixture: &Fixture) {
  let store = &fixture.store;
  block_on(async {
    store
      .set(b"str", b"hello", SetCfg::default())
      .await
      .expect("string");
    store
      .hset(b"hash", &[(b"f1".to_vec(), b"v1".to_vec())])
      .await
      .expect("hash");
    store.sadd(b"set", &[b"m1".to_vec()]).await.expect("set");
    store
      .zadd(
        b"zset",
        &[ZItem::new(1.0, b"one".to_vec())],
        ZAddCfg::default(),
      )
      .await
      .expect("zset");
    fixture
      .queue
      .rpush(b"list", &[b"a".to_vec(), b"b".to_vec()])
      .await
      .expect("list");
    fixture
      .queue
      .xadd(
        b"stream",
        AddId::Auto,
        &[b"f".to_vec(), b"v".to_vec()],
        &XAddCfg::default(),
      )
      .await
      .expect("stream");
  });
}

fn encode_entry(entry: &SnapshotEntry) -> Vec<u8> {
  let mut writer = RdbWriter::new(RdbVersion::V11);
  writer.select_db(entry.db_id);
  writer.entry(entry).expect("entry");
  writer.finish();
  writer.take_chunk()
}

#[test]
fn cursor_pages_every_container_and_round_trips_through_rdb() {
  let fixture = fixture();
  seed(&fixture);
  let ts = block_on(fixture.store.snapshot_view()).expect("snapshot");
  let ts = match ts {
    View::Snapshot { ts, .. } => ts,
    View::Txn(_) => panic!("standalone view expected"),
  };
  let mut cursor =
    StoreSnapshotCursor::open_at(Rc::clone(&fixture.store), Rc::clone(&fixture.queue), 1, ts)
      .expect("cursor");
  let mut key_li = Vec::new();
  let mut kind_li = Vec::new();
  while let Some(entry) = block_on(cursor.next_entry()).expect("entry") {
    key_li.push(entry.key.clone());
    kind_li.push(match &entry.value {
      SnapshotValue::String(_) => "string",
      SnapshotValue::Hash(_) => "hash",
      SnapshotValue::Set(_) => "set",
      SnapshotValue::ZSet(_) => "zset",
      SnapshotValue::List(_) => "list",
      SnapshotValue::Stream(_) => "stream",
    });
    let raw = encode_entry(&entry);
    let decoded = decode_snapshot(&raw).expect("snapshot decode");
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].key, entry.key);
  }
  key_li.sort();
  assert_eq!(
    key_li,
    vec![
      b"hash".to_vec(),
      b"list".to_vec(),
      b"set".to_vec(),
      b"str".to_vec(),
      b"stream".to_vec(),
      b"zset".to_vec(),
    ]
  );
  kind_li.sort_unstable();
  assert_eq!(
    kind_li,
    vec!["hash", "list", "set", "stream", "string", "zset"]
  );
}

#[test]
fn failed_projection_batch_publishes_nothing_and_retry_does_not_duplicate() {
  let mut plane = plane();
  let good_key = meta_key(TenantId::new(1), PhysDb::identity(2), b"user:1");
  let good = CdcChange {
    op: ChangeOp::Put,
    key: good_key,
    value: Some(string_meta(5, b"value")),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  };
  let bad_key = meta_key(TenantId::new(1), PhysDb::identity(2), b"bad");
  let corrupt = CdcChange {
    op: ChangeOp::Put,
    key: bad_key,
    value: Some(vec![0xff]),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(11),
    origin: CdcOrigin::Local,
  };
  let failed = plane.append_batch(11, &[good.clone(), corrupt]);
  assert!(
    failed.is_err(),
    "a corrupt metadata row must fail the batch"
  );
  assert_eq!(
    plane.identity(scope()).expect("identity").0,
    0,
    "a failed batch must not advance the stream offset"
  );

  let fixed = CdcChange {
    op: ChangeOp::Put,
    key: meta_key(TenantId::new(1), PhysDb::identity(2), b"bad"),
    value: Some(string_meta(6, b"fixed")),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(11),
    origin: CdcOrigin::Local,
  };
  let retried = [good, fixed];
  assert_eq!(plane.append_batch(11, &retried).expect("retry"), 2);

  let mut clean = self::plane();
  assert_eq!(clean.append_batch(11, &retried).expect("clean append"), 2);
  assert_eq!(
    plane.slice_from(scope(), 0),
    clean.slice_from(scope(), 0),
    "retrying a failed batch must not duplicate the group that encoded before the failure"
  );
}

#[test]
fn failed_scope_keeps_sibling_progress_and_retry_skips_it() {
  let scope_a = ReplScope::new(TenantId::new(1), DatabaseId::new(2));
  let scope_b = ReplScope::new(TenantId::new(3), DatabaseId::new(4));
  let mut plane = OutboundPlane::new();
  plane
    .ensure(scope_a, PhysDb::identity(2), RespVersion::Resp2)
    .expect("scope a");
  plane
    .ensure(scope_b, PhysDb::identity(4), RespVersion::Resp2)
    .expect("scope b");

  let row_a = CdcChange {
    op: ChangeOp::Put,
    key: meta_key(TenantId::new(1), PhysDb::identity(2), b"a"),
    value: Some(string_meta(5, b"a")),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  };
  let bad_b = CdcChange {
    op: ChangeOp::Put,
    key: meta_key(TenantId::new(3), PhysDb::identity(4), b"b"),
    value: Some(vec![0xff]),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  };
  assert!(plane.append_batch(10, &[row_a.clone(), bad_b]).is_err());
  assert!(plane.identity(scope_a).expect("a").0 > 0);
  assert_eq!(plane.identity(scope_b).expect("b").0, 0);

  let fixed_b = CdcChange {
    op: ChangeOp::Put,
    key: meta_key(TenantId::new(3), PhysDb::identity(4), b"b"),
    value: Some(string_meta(6, b"b")),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  };
  let retried = [row_a.clone(), fixed_b.clone()];
  assert_eq!(plane.append_batch(10, &retried).expect("retry"), 1);
  assert!(plane.identity(scope_b).expect("b").0 > 0);

  // Scope A already published the only group, so the retry must leave its
  // backlog byte-for-byte identical to a stream that saw the batch once.
  let mut clean_a = OutboundPlane::new();
  clean_a
    .ensure(scope_a, PhysDb::identity(2), RespVersion::Resp2)
    .expect("clean a");
  clean_a.append_batch(10, &[row_a]).expect("clean a append");
  assert_eq!(plane.slice_from(scope_a, 0), clean_a.slice_from(scope_a, 0));

  let mut clean_b = OutboundPlane::new();
  clean_b
    .ensure(scope_b, PhysDb::identity(4), RespVersion::Resp2)
    .expect("clean b");
  clean_b
    .append_batch(10, &[fixed_b])
    .expect("clean b append");
  assert_eq!(plane.slice_from(scope_b, 0), clean_b.slice_from(scope_b, 0));
}
