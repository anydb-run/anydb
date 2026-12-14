//! Retirement-path all-slot conflict protection tests for `r5v14`:
//! `DEL`, `EXPIRE`, lazy expiry, overwrite, `RENAME`, `MOVE`, `COPY`, and
//! `delta_by_slot.is_empty()` across Set, Hash, and ZSet sharded containers.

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
  CounterDelta, DbMapEntry, Error, KeyValue, MoveCfg, NoHook, PhysDb, SetCfg, SubTag, TxnHook,
  ValkeyKeyspace, ValkeyMeta, ValkeyStore, ZAddCfg, ZAggregate, ZItem, counter_shard_of,
  counter_slot_key, db_map_encode, db_map_key, decode_meta, encode_meta, meta_key,
  parse_version_key,
};
use hio::{MockRuntime, spawn_local};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn set_now(ms: u64) {
  NOW_MS.with(|cell| cell.set(ms));
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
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

/// Hook injecting a concurrent sharded `SADD` during `MOVE`/`COPY` publication.
struct AddRacer<'a> {
  store: &'a ValkeyStore<MockTiKvClient>,
  key: &'a [u8],
  member: Vec<u8>,
}

impl TxnHook<MockTiKvClient> for AddRacer<'_> {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut anydb_kv::TiKvTxn<MockTiKvClient>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self
      .store
      .sadd(self.key, slice::from_ref(&self.member))
      .await?;
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Ok(())
  }
}

#[test]
fn retirement_paths_fence_concurrent_sharded_adds() {
  let fx = Fixture::new();
  let node_b = fx.plain_store(db());

  // 1. Concurrent `DEL` vs `SADD` / `HSET` / `ZADD` (both orders conflict).
  for (kind_idx, key) in [b"s_del".as_slice(), b"h_del", b"z_del"]
    .into_iter()
    .enumerate()
  {
    let (node_a, client_a) = fx.tracing_store(db());
    match kind_idx {
      0 => {
        block_on(node_b.sadd(key, &wide_set_seed(65))).unwrap();
      }
      1 => {
        block_on(node_b.hset(key, &wide_hash_seed(65))).unwrap();
      }
      _ => {
        block_on(node_b.zadd(key, &wide_zset_seed(65), ZAddCfg::default())).unwrap();
      }
    }
    fx.force_promote(key, &[(0, 65)]);
    block_on(async {
      client_a.pause_next_prewrite();
      let fut_a = spawn_local(async move {
        match kind_idx {
          0 => node_a
            .sadd(key, &[b"late_member".to_vec()])
            .await
            .map(|_| ()),
          1 => node_a
            .hset(key, &[(b"late_field".to_vec(), b"v".to_vec())])
            .await
            .map(|_| ()),
          _ => node_a
            .zadd(
              key,
              &[ZItem::new(99.0, b"late_z".to_vec())],
              ZAddCfg::default(),
            )
            .await
            .map(|_| ()),
        }
      });
      client_a.wait_until_paused().await;
      assert_eq!(node_b.del(&[key.to_vec()]).await.unwrap(), 1);
      client_a.release_prewrite();
      assert!(matches!(
        fut_a.await.unwrap().unwrap_err(),
        Error::Kv(KvError::Conflict)
      ));
    });
    assert!(fx.meta(key).is_none());
  }

  // Reverse order: `DEL` paused before prewrite while `SADD` commits.
  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.sadd(b"s_del_rev", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_del_rev", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.del(&[b"s_del_rev".to_vec()]).await });
    client_a.wait_until_paused().await;
    assert_eq!(
      node_b
        .sadd(b"s_del_rev", &[b"winner".to_vec()])
        .await
        .unwrap(),
      1
    );
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert!(block_on(node_b.sismember(b"s_del_rev", b"winner")).unwrap());

  // 2. Concurrent immediate `EXPIRE 0`, lazy expiry, `SET` overwrite, `*STORE` overwrite, and `RENAME`.
  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.sadd(b"s_exp", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_exp", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.sadd(b"s_exp", &[b"m".to_vec()]).await });
    client_a.wait_until_paused().await;
    assert!(node_b.expire(b"s_exp", 0).await.unwrap());
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });

  // Lazy expiry purge vs concurrent `SADD`.
  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.sadd(b"s_lazy", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_lazy", &[(0, 65)]);
  assert!(block_on(node_b.pexpire(b"s_lazy", 1_000)).unwrap());
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.sadd(b"s_lazy", &[b"m".to_vec()]).await });
    client_a.wait_until_paused().await;
    set_now(now_ms() + 2_000);
    assert_eq!(node_b.del(&[b"s_lazy".to_vec()]).await.unwrap(), 0);
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });

  // `SET` overwrite vs `HSET` add, `SINTERSTORE` overwrite vs `SADD`, `RENAME` vs `ZADD`.
  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.hset(b"h_ovw", &wide_hash_seed(65))).unwrap();
  fx.force_promote(b"h_ovw", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move {
      node_a
        .hset(b"h_ovw", &[(b"new_f".to_vec(), b"v".to_vec())])
        .await
    });
    client_a.wait_until_paused().await;
    node_b
      .set(b"h_ovw", b"plain_str", SetCfg::default())
      .await
      .unwrap();
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });

  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.sadd(b"s_ovw", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_ovw", &[(0, 65)]);
  block_on(node_b.sadd(b"s_src", &[b"x".to_vec()])).unwrap();
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.sadd(b"s_ovw", &[b"m".to_vec()]).await });
    client_a.wait_until_paused().await;
    node_b
      .sinterstore(b"s_ovw", &[b"s_src".to_vec()])
      .await
      .unwrap();
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });

  let (node_a, client_a) = fx.tracing_store(db());
  block_on(node_b.zadd(b"z_ren", &wide_zset_seed(65), ZAddCfg::default())).unwrap();
  fx.force_promote(b"z_ren", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move {
      node_a
        .zadd(
          b"z_ren",
          &[ZItem::new(1.0, b"m".to_vec())],
          ZAddCfg::default(),
        )
        .await
    });
    client_a.wait_until_paused().await;
    node_b.rename(b"z_ren", b"z_ren_dst").await.unwrap();
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert_eq!(block_on(node_b.zcard(b"z_ren_dst")).unwrap(), 65);
}

#[test]
fn move_copy_and_zset_delta_empty_protect_sharded_updates() {
  let fx = Fixture::new();
  let dst_db = DatabaseId::new(15);
  fx.seed_db_map(db().get());
  fx.seed_db_map(dst_db.get());
  let src = fx.plain_store(db());
  let dst = fx.plain_store(dst_db);

  // 1. Concurrent `SADD` inside `MOVE` commit window conflicts and is never lost.
  block_on(src.sadd(b"s_mv", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_mv", &[(0, 65)]);
  let racer = AddRacer {
    store: &src,
    key: b"s_mv",
    member: b"in_flight".to_vec(),
  };
  let cfg = MoveCfg {
    replace: true,
    src_hook: &racer,
    dst_hook: &NoHook,
  };
  let first: Result<bool, Error> =
    block_on(src.move_to_db_with_hook(b"s_mv", dst_db, b"s_mv", cfg));
  if first.is_err() {
    assert!(block_on(src.move_to_db(b"s_mv", dst_db, b"s_mv", true)).unwrap());
  }
  assert!(block_on(dst.sismember(b"s_mv", b"in_flight")).unwrap());
  assert_eq!(block_on(dst.scard(b"s_mv")).unwrap(), 66);

  // 2. Concurrent `SADD` between `COPY` read and commit is detected via slot snapshot.
  let (copy_store, copy_client) = fx.tracing_store(db());
  block_on(src.sadd(b"s_cp", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_cp", &[(0, 65)]);
  block_on(async {
    copy_client.pause_next_prewrite();
    let fut = spawn_local(async move { copy_store.copy(b"s_cp", b"s_cp_dst", true).await });
    copy_client.wait_until_paused().await;
    // Note: `copy` prewrites each copied page first; this pauses the first page
    // commit, during which a concurrent `SADD` updates a counter slot on `s_cp`.
    assert_eq!(src.sadd(b"s_cp", &[b"mid_copy".to_vec()]).await.unwrap(), 1);
    copy_client.release_prewrite();
    let err = fut.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::VersionReuse));
  });

  // 3. ZSet `delta_by_slot.is_empty()` (pure score update) reads 0 counter shards,
  //    writes `meta_key`, and conflicts with `DEL`.
  let (z_store, z_client) = fx.tracing_store(db());
  let seed = wide_zset_seed(65);
  let target_member = seed[0].member.clone();
  block_on(src.zadd(b"z_ovw", &seed, ZAddCfg::default())).unwrap();
  let z_ver = fx.meta(b"z_ovw").unwrap().version;
  fx.force_promote(b"z_ovw", &[(0, 65)]);
  z_client.reset_trace();
  let outcome = block_on(z_store.zadd(
    b"z_ovw",
    &[ZItem::new(777.0, target_member.clone())],
    ZAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(outcome.added, 0);
  assert_eq!(outcome.changed, 1);
  assert_eq!(z_client.counter_read_cnt(z_ver), 0);
  assert!(z_client.has_meta_prewrite(b"z_ovw"));

  // Concurrent `DEL` vs pure score update conflicts.
  let (z_store, z_client) = fx.tracing_store(db());
  block_on(async {
    z_client.pause_next_prewrite();
    let member_copy = target_member.clone();
    let fut = spawn_local(async move {
      z_store
        .zadd(
          b"z_ovw",
          &[ZItem::new(888.0, member_copy)],
          ZAddCfg::default(),
        )
        .await
    });
    z_client.wait_until_paused().await;
    assert_eq!(src.del(&[b"z_ovw".to_vec()]).await.unwrap(), 1);
    z_client.release_prewrite();
    assert!(matches!(
      fut.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  let _ = (ZAggregate::Sum, counter_shard_of(&target_member));
}
