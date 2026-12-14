//! TDD tests for `r5v14`: sharded counter fencing, slot-scoped reads,
//! all-slot retirement protection, and `delta_by_slot.is_empty()` boundaries.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  slice,
  task::{Context, Poll, Waker},
};
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutOp, Route, ScanReq, TxnHeartbeatHub,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_store::{
  CounterDelta, DbMapEntry, Error, FieldExpireCond, KeyValue, PhysDb, SubTag, ValkeyKeyspace,
  ValkeyMeta, ValkeyStore, ZAddCfg, ZItem, counter_shard_of, counter_slot_key, db_map_encode,
  db_map_key, decode_meta, encode_meta, meta_key, parse_version_key, version_end, version_start,
};
use hio::{MockRuntime, spawn_local};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    // Let spawned phase-two commits settle before the runtime is dropped.
    hio::yield_now().await;
    out
  })
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

#[derive(Default)]
struct TraceState {
  read_key_li: Vec<Vec<u8>>,
  prewrite_op_li: Vec<(Vec<u8>, MutOp)>,
  pause_next_prewrite: bool,
  paused: bool,
  released: bool,
  waker: Option<Waker>,
}

/// Mock KV client wrapper recording reads/prewrites and supporting deterministic
/// pauses right before `prewrite` so two async commands overlap at one snapshot.
#[derive(Clone)]
struct TracingClient {
  inner: MockTiKvClient,
  state: Rc<RefCell<TraceState>>,
}

impl TracingClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      state: Rc::new(RefCell::new(TraceState::default())),
    }
  }

  fn reset_trace(&self) {
    let mut state = self.state.borrow_mut();
    state.read_key_li.clear();
    state.prewrite_op_li.clear();
  }

  fn counter_read_cnt(&self, version: u64) -> usize {
    self
      .state
      .borrow()
      .read_key_li
      .iter()
      .filter(|key| {
        parse_version_key(key)
          .is_some_and(|parsed| parsed.version == version && parsed.sub_tag == SubTag::Counter)
      })
      .count()
  }

  fn has_meta_prewrite(&self, key: &[u8]) -> bool {
    let target = meta_key(tenant(), phys(), key);
    self
      .state
      .borrow()
      .prewrite_op_li
      .iter()
      .any(|(entry_key, _)| entry_key == &target)
  }

  fn pause_next_prewrite(&self) {
    let mut state = self.state.borrow_mut();
    state.pause_next_prewrite = true;
    state.paused = false;
    state.released = false;
    state.waker = None;
  }

  async fn wait_until_paused(&self) {
    WaitFlag {
      state: Rc::clone(&self.state),
      check_paused: true,
    }
    .await;
  }

  fn release_prewrite(&self) {
    let mut state = self.state.borrow_mut();
    state.released = true;
    if let Some(waker) = state.waker.take() {
      waker.wake();
    }
  }
}

struct WaitFlag {
  state: Rc<RefCell<TraceState>>,
  check_paused: bool,
}

impl Future for WaitFlag {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let mut state = self.state.borrow_mut();
    let ready = if self.check_paused {
      state.paused
    } else {
      state.released
    };
    if ready {
      Poll::Ready(())
    } else {
      state.waker = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

impl KvIdentity for TracingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for TracingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let should_pause = {
      let mut state = self.state.borrow_mut();
      for entry in req.mutation_li.iter() {
        state.prewrite_op_li.push((entry.key.clone(), entry.op));
      }
      if state.pause_next_prewrite {
        state.pause_next_prewrite = false;
        state.paused = true;
        if let Some(waker) = state.waker.take() {
          waker.wake();
        }
        true
      } else {
        false
      }
    };
    if should_pause {
      WaitFlag {
        state: Rc::clone(&self.state),
        check_paused: false,
      }
      .await;
    }
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for TracingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    {
      let mut state = self.state.borrow_mut();
      state.read_key_li.extend(req.key_li.iter().cloned());
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }

  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    None
  }
}

struct Fixture {
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

impl Fixture {
  fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").unwrap();
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    Self { cluster, keyspace }
  }

  fn tracing_store(&self, db_id: DatabaseId) -> (ValkeyStore<TracingClient>, TracingClient) {
    let inner = MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone());
    let client = TracingClient::new(inner);
    let store = ValkeyStore::new(client.clone(), self.keyspace.clone(), tenant(), db_id)
      .unwrap()
      .with_clock(now_ms);
    (store, client)
  }

  fn plain_store(&self, db_id: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    let inner = MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone());
    ValkeyStore::new(inner, self.keyspace.clone(), tenant(), db_id)
      .unwrap()
      .with_clock(now_ms)
  }

  fn meta(&self, key: &[u8]) -> Option<ValkeyMeta> {
    let physical = self.keyspace.pack(&meta_key(tenant(), phys(), key));
    self
      .cluster
      .get_value(&physical, self.cluster.tso_one())
      .map(|raw| decode_meta(&raw).unwrap())
  }

  fn force_promote(&self, key: &[u8], slot_li: &[(u8, i64)]) {
    let mut meta = self.meta(key).unwrap();
    assert!(meta.owns_external_rows());
    meta.len_mode = 1;
    meta.exact_len = -1;
    let mut write_li = vec![(
      self.keyspace.pack(&meta_key(tenant(), phys(), key)),
      Some(encode_meta(&meta).unwrap()),
    )];
    for &(slot, value) in slot_li {
      write_li.push((
        self
          .keyspace
          .pack(&counter_slot_key(tenant(), phys(), meta.version, slot)),
        Some(CounterDelta::encode(value).to_vec()),
      ));
    }
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  }

  fn seed_db_map(&self, db_id: u64) {
    let key = self.keyspace.pack(&db_map_key(tenant(), db_id));
    let val = db_map_encode(DbMapEntry::identity(db_id));
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self
      .cluster
      .commit_write(vec![(key, Some(val.to_vec()))], start_ts, commit_ts, 0);
  }

  fn version_row_cnt(&self, version: u64) -> usize {
    let begin = self
      .keyspace
      .pack(&version_start(tenant(), phys(), version));
    let end = self.keyspace.pack(&version_end(tenant(), phys(), version));
    self
      .cluster
      .scan_range(&begin, &end, self.cluster.tso_one(), 4_096)
      .len()
  }
}

fn set_now(ms: u64) {
  NOW_MS.with(|cell| cell.set(ms));
}

fn drain_all(store: &ValkeyStore<MockTiKvClient>) {
  for _ in 0..64 {
    if block_on(store.drain_gc(16)).unwrap().task_cnt == 0 {
      break;
    }
  }
}

fn distinct_slot_pair() -> (Vec<u8>, u8, Vec<u8>, u8) {
  let first = b"alpha_slot_0".to_vec();
  let slot_a = counter_shard_of(&first);
  for idx in 0..1_000_u32 {
    let candidate = format!("beta_slot_{idx}").into_bytes();
    let slot_b = counter_shard_of(&candidate);
    if slot_b != slot_a {
      return (first, slot_a, candidate, slot_b);
    }
  }
  unreachable!("64 shards must produce two distinct slots")
}

fn wide_set_seed(cnt: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| {
      let mut member = vec![b's'; 1_024];
      member[..4].copy_from_slice(format!("{idx:04}").as_bytes());
      member
    })
    .collect()
}

fn wide_hash_seed(cnt: usize) -> Vec<KeyValue> {
  (0..cnt)
    .map(|idx| (format!("h{idx:04}").into_bytes(), vec![b'v'; 1_024]))
    .collect()
}

fn wide_zset_seed(cnt: usize) -> Vec<ZItem> {
  (0..cnt)
    .map(|idx| {
      let mut member = vec![b'z'; 1_024];
      member[..4].copy_from_slice(format!("{idx:04}").as_bytes());
      ZItem::new(idx as f64, member)
    })
    .collect()
}

#[test]
fn pure_add_reads_only_touched_counter_slots_and_avoids_meta_lock() {
  let fx = Fixture::new();
  let (store, client) = fx.tracing_store(db());
  let (m1, slot_a, m2, slot_b) = distinct_slot_pair();
  let mut m3 = b"gamma_extra".to_vec();
  while counter_shard_of(&m3) == slot_a || counter_shard_of(&m3) == slot_b {
    m3.push(b'x');
  }
  let slot_c = counter_shard_of(&m3);

  // Set: promote and verify single-slot and two-slot additions.
  block_on(store.sadd(b"s", &wide_set_seed(65))).unwrap();
  let s_ver = fx.meta(b"s").unwrap().version;
  fx.force_promote(b"s", &[(0, 65)]);
  client.reset_trace();
  assert_eq!(block_on(store.sadd(b"s", slice::from_ref(&m1))).unwrap(), 1);
  assert_eq!(client.counter_read_cnt(s_ver), 1);
  assert!(!client.has_meta_prewrite(b"s"));
  client.reset_trace();
  assert_eq!(
    block_on(store.sadd(b"s", &[m2.clone(), m3.clone()])).unwrap(),
    2
  );
  assert_eq!(client.counter_read_cnt(s_ver), 2);
  assert!(!client.has_meta_prewrite(b"s"));
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 68);

  // Hash: promote and verify single-slot addition avoids 64-slot read and meta write.
  block_on(store.hset(b"h", &wide_hash_seed(65))).unwrap();
  let h_ver = fx.meta(b"h").unwrap().version;
  fx.force_promote(b"h", &[(0, 65)]);
  client.reset_trace();
  assert_eq!(
    block_on(store.hset(b"h", &[(m1.clone(), b"v1".to_vec())])).unwrap(),
    1
  );
  assert_eq!(client.counter_read_cnt(h_ver), 1);
  assert!(!client.has_meta_prewrite(b"h"));
  assert_eq!(block_on(store.hlen(b"h")).unwrap(), 66);

  // ZSet: promote and verify single-slot addition avoids 64-slot read and meta write.
  block_on(store.zadd(b"z", &wide_zset_seed(65), ZAddCfg::default())).unwrap();
  let z_ver = fx.meta(b"z").unwrap().version;
  fx.force_promote(b"z", &[(0, 65)]);
  client.reset_trace();
  let outcome =
    block_on(store.zadd(b"z", &[ZItem::new(1.0, m1.clone())], ZAddCfg::default())).unwrap();
  assert_eq!(outcome.added, 1);
  assert_eq!(client.counter_read_cnt(z_ver), 1);
  assert!(!client.has_meta_prewrite(b"z"));
  assert_eq!(block_on(store.zcard(b"z")).unwrap(), 66);
  let _ = slot_c;
}

#[test]
fn concurrent_adds_on_distinct_shards_do_not_conflict_even_in_two_pc() {
  let fx = Fixture::new();
  fx.cluster.set_one_pc(false);
  let (m1, slot_a, m2, slot_b) = distinct_slot_pair();
  assert_ne!(slot_a, slot_b);

  // Set
  let (node_a, client_a) = fx.tracing_store(db());
  let node_b = fx.plain_store(db());
  block_on(node_b.sadd(b"s", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let m1_copy = m1.clone();
    let fut_a = spawn_local(async move { node_a.sadd(b"s", slice::from_ref(&m1_copy)).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.sadd(b"s", slice::from_ref(&m2)).await.unwrap(), 1);
    client_a.release_prewrite();
    assert_eq!(fut_a.await.unwrap().unwrap(), 1);
  });
  assert_eq!(block_on(node_b.scard(b"s")).unwrap(), 67);

  // Hash
  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.hset(b"h", &wide_hash_seed(65))).unwrap();
  fx.force_promote(b"h", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let m1_copy = m1.clone();
    let fut_a = spawn_local(async move { node_a.hset(b"h", &[(m1_copy, b"v1".to_vec())]).await });
    client_a.wait_until_paused().await;
    assert_eq!(
      node_b
        .hset(b"h", &[(m2.clone(), b"v2".to_vec())])
        .await
        .unwrap(),
      1
    );
    client_a.release_prewrite();
    assert_eq!(fut_a.await.unwrap().unwrap(), 1);
  });
  assert_eq!(block_on(node_b.hlen(b"h")).unwrap(), 67);

  // ZSet
  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.zadd(b"z", &wide_zset_seed(65), ZAddCfg::default())).unwrap();
  fx.force_promote(b"z", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let m1_copy = m1.clone();
    let fut_a = spawn_local(async move {
      node_a
        .zadd(b"z", &[ZItem::new(1.0, m1_copy)], ZAddCfg::default())
        .await
    });
    client_a.wait_until_paused().await;
    assert_eq!(
      node_b
        .zadd(b"z", &[ZItem::new(2.0, m2.clone())], ZAddCfg::default())
        .await
        .unwrap()
        .added,
      1
    );
    client_a.release_prewrite();
    assert_eq!(fut_a.await.unwrap().unwrap().added, 1);
  });
  assert_eq!(block_on(node_b.zcard(b"z")).unwrap(), 67);
}

#[test]
fn concurrent_last_two_deletes_at_same_snapshot_drop_container_cleanly() {
  let fx = Fixture::new();
  let (m1, _, m2, _) = distinct_slot_pair();
  let mut pad1 = m1.clone();
  pad1.resize(5_000, b'a');
  let mut pad2 = m2.clone();
  pad2.resize(5_000, b'b');
  let slot_a = counter_shard_of(&pad1);
  let slot_b = counter_shard_of(&pad2);
  assert_ne!(slot_a, slot_b);

  // Case 1: Set with two slots each holding 1 member, two nodes at same snapshot.
  let (node_a, client_a) = fx.tracing_store(db());
  let node_b = fx.plain_store(db());
  block_on(node_b.sadd(b"s1", &[pad1.clone(), pad2.clone()])).unwrap();
  fx.force_promote(b"s1", &[(slot_a, 1), (slot_b, 1)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let p1 = pad1.clone();
    let fut_a = spawn_local(async move { node_a.srem(b"s1", &[p1]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.srem(b"s1", slice::from_ref(&pad2)).await.unwrap(), 1);
    client_a.release_prewrite();
    let err = fut_a.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Kv(KvError::Conflict)));
  });
  // Retry on node_a deletes the final member and drops the container.
  assert_eq!(
    block_on(node_b.srem(b"s1", slice::from_ref(&pad1))).unwrap(),
    1
  );
  assert_eq!(block_on(node_b.exists(&[b"s1".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(node_b.type_of(b"s1")).unwrap(), None);
  assert_eq!(block_on(node_b.scard(b"s1")).unwrap(), 0);
  assert_eq!(block_on(node_b.ttl(b"s1")).unwrap(), -2);
  assert!(fx.meta(b"s1").is_none());

  // Case 2: Promoted base seeded in slot 0 (count=2) while pad1/pad2 live in non-zero slots.
  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.sadd(b"s2", &[pad1.clone(), pad2.clone()])).unwrap();
  fx.force_promote(b"s2", &[(0, 2)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let p1 = pad1.clone();
    let fut_a = spawn_local(async move { node_a.srem(b"s2", &[p1]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.srem(b"s2", slice::from_ref(&pad2)).await.unwrap(), 1);
    client_a.release_prewrite();
    let err = fut_a.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Kv(KvError::Conflict)));
  });
  assert_eq!(
    block_on(node_b.srem(b"s2", slice::from_ref(&pad1))).unwrap(),
    1
  );
  assert_eq!(block_on(node_b.exists(&[b"s2".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(node_b.type_of(b"s2")).unwrap(), None);
  assert_eq!(block_on(node_b.scard(b"s2")).unwrap(), 0);
  assert_eq!(block_on(node_b.ttl(b"s2")).unwrap(), -2);
  assert!(fx.meta(b"s2").is_none());

  // Case 3: Hash & ZSet last-two-deletes + GC drain + rebuild + CDC commit check.
  block_on(node_b.del(&[b"s1".to_vec()])).unwrap();

  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.hset(
    b"h1",
    &[
      (pad1.clone(), b"v1".to_vec()),
      (pad2.clone(), b"v2".to_vec()),
    ],
  ))
  .unwrap();
  let h_ver = fx.meta(b"h1").unwrap().version;
  fx.force_promote(b"h1", &[(slot_a, 1), (slot_b, 1)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let p1 = pad1.clone();
    let fut_a = spawn_local(async move { node_a.hdel(b"h1", &[p1]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.hdel(b"h1", slice::from_ref(&pad2)).await.unwrap(), 1);
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert_eq!(
    block_on(node_b.hdel(b"h1", slice::from_ref(&pad1))).unwrap(),
    1
  );
  assert_eq!(block_on(node_b.exists(&[b"h1".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(node_b.hlen(b"h1")).unwrap(), 0);
  assert_eq!(block_on(node_b.ttl(b"h1")).unwrap(), -2);
  drain_all(&node_b);
  assert_eq!(fx.version_row_cnt(h_ver), 0);

  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.zadd(
    b"z1",
    &[ZItem::new(1.0, pad1.clone()), ZItem::new(2.0, pad2.clone())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let z_ver = fx.meta(b"z1").unwrap().version;
  fx.force_promote(b"z1", &[(slot_a, 1), (slot_b, 1)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let p1 = pad1.clone();
    let fut_a = spawn_local(async move { node_a.zrem(b"z1", &[p1]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.zrem(b"z1", slice::from_ref(&pad2)).await.unwrap(), 1);
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert_eq!(
    block_on(node_b.zrem(b"z1", slice::from_ref(&pad1))).unwrap(),
    1
  );
  assert_eq!(block_on(node_b.exists(&[b"z1".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(node_b.zcard(b"z1")).unwrap(), 0);
  assert_eq!(block_on(node_b.ttl(b"z1")).unwrap(), -2);
  drain_all(&node_b);
  assert_eq!(fx.version_row_cnt(z_ver), 0);
  // Recreating after drop works cleanly.
  assert_eq!(
    block_on(node_b.zadd(
      b"z1",
      &[ZItem::new(3.0, b"rebuilt".to_vec())],
      ZAddCfg::default()
    ))
    .unwrap()
    .added,
    1
  );
  assert_eq!(block_on(node_b.zcard(b"z1")).unwrap(), 1);
}

#[test]
fn non_zero_crossing_concurrent_deletes_and_delta_empty_boundary() {
  let fx = Fixture::new();
  fx.seed_db_map(db().get());
  let (m1, slot_a, m2, slot_b) = distinct_slot_pair();
  let (node_a, client_a) = fx.tracing_store(db());
  let node_b = fx.plain_store(db());

  // Non-zero-crossing deletes in distinct slots do not conflict.
  let mut seed_li = wide_set_seed(65);
  let mut m1_b = m1.clone();
  while counter_shard_of(&m1_b) != slot_a || m1_b == m1 {
    m1_b.push(b'a');
  }
  let mut m2_b = m2.clone();
  while counter_shard_of(&m2_b) != slot_b || m2_b == m2 {
    m2_b.push(b'b');
  }
  seed_li.extend([m1.clone(), m1_b.clone(), m2.clone(), m2_b.clone()]);
  block_on(node_b.sadd(b"sc", &seed_li)).unwrap();
  fx.force_promote(b"sc", &[(slot_a, 2), (slot_b, 2), (0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let m1_copy = m1.clone();
    let fut_a = spawn_local(async move { node_a.srem(b"sc", &[m1_copy]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.srem(b"sc", slice::from_ref(&m2)).await.unwrap(), 1);
    client_a.release_prewrite();
    assert_eq!(fut_a.await.unwrap().unwrap(), 1);
  });
  assert_eq!(block_on(node_b.scard(b"sc")).unwrap(), 67);

  // `delta_by_slot.is_empty()` boundary on Hash/ZSet: pure overwrite reads 0 counter
  // shards, writes `meta_key`, and conflicts with `DEL`; no-ops stage zero prewrites.
  let (store, client) = fx.tracing_store(db());
  block_on(store.hset(b"he", &wide_hash_seed(65))).unwrap();
  let he_ver = fx.meta(b"he").unwrap().version;
  fx.force_promote(b"he", &[(0, 65)]);
  client.reset_trace();
  let prewrites_before = fx.cluster.prewrite_call_cnt();
  assert_eq!(block_on(store.hset(b"he", &[])).unwrap(), 0);
  assert_eq!(
    block_on(store.hdel(b"he", &[b"missing".to_vec()])).unwrap(),
    0
  );
  assert_eq!(
    block_on(store.sadd(b"sc", slice::from_ref(&m1_b))).unwrap(),
    0
  );
  assert_eq!(
    block_on(store.srem(b"sc", slice::from_ref(&m1))).unwrap(),
    0
  );
  assert_eq!(fx.cluster.prewrite_call_cnt(), prewrites_before);

  client.reset_trace();
  assert_eq!(
    block_on(store.hset(b"he", &[(b"h0000".to_vec(), b"new".to_vec())])).unwrap(),
    0
  );
  assert_eq!(client.counter_read_cnt(he_ver), 0);
  assert!(client.has_meta_prewrite(b"he"));

  // Transitioning a sharded Hash from persistent to field-TTL initializes `persist_cnt`
  // from all 64 shards and fences concurrent additions.
  assert_eq!(
    block_on(store.hpexpire(b"he", &[b"h0000".to_vec()], 5_000, FieldExpireCond::Always)).unwrap(),
    vec![1]
  );
  set_now(now_ms() + 6_000);
  assert_eq!(block_on(store.hlen(b"he")).unwrap(), 64);

  let mut staged = Vec::new();
  store.share_meta(b"he", &mut staged);
  assert_eq!(staged.len(), 1);
}
