//! Claim budget and deleted-entry cleanup contracts of `XCLAIM`/`XAUTOCLAIM`.

use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanReq, TiKvTxn, TxnCfg,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_queue::{
  AddId, Error, GroupReadId, GroupStart, QueueCfg, StreamId, ValkeyQueue, XAddCfg, XAutoClaimCfg,
  XClaimCfg, XReadGroupCfg,
};
use anydb_valkey_store::{PhysDb, ValkeyKeyspace, meta_key};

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
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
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

fn id(idx: u64) -> StreamId {
  StreamId::new(idx, 0)
}

struct Fixture<C: KvClient + 'static> {
  queue: ValkeyQueue<C>,
  cluster: MockCluster,
}

fn setup_with<C: KvClient + 'static>(
  cfg: QueueCfg,
  make: impl FnOnce(MockCluster, KeyspaceCodec) -> C,
) -> Fixture<C> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let queue = ValkeyQueue::new(make(cluster.clone(), codec), keyspace, tenant(), db(), cfg)
    .unwrap()
    .with_clock(now_ms);
  Fixture { queue, cluster }
}

fn setup() -> Fixture<MockTiKvClient> {
  setup_with(QueueCfg::default(), MockTiKvClient::new)
}

fn add<C: KvClient>(queue: &ValkeyQueue<C>, idx: u64) {
  block_on(queue.xadd(
    b"s",
    AddId::Explicit(id(idx)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
}

fn create_group<C: KvClient>(queue: &ValkeyQueue<C>) {
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
}

fn read_new<C: KvClient>(queue: &ValkeyQueue<C>, consumer: &str) -> Vec<StreamId> {
  block_on(queue.xreadgroup(
    b"g",
    consumer.as_bytes(),
    &[b"s".to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg::default(),
  ))
  .unwrap()
  .map(|read_li| {
    read_li
      .into_iter()
      .flat_map(|read| read.entry_li)
      .map(|entry| entry.id)
      .collect()
  })
  .unwrap_or_default()
}

fn group_pending<C: KvClient>(queue: &ValkeyQueue<C>) -> u64 {
  block_on(queue.xinfo_groups(b"s")).unwrap()[0].pending
}

fn consumer_pending<C: KvClient>(queue: &ValkeyQueue<C>, consumer: &[u8]) -> u64 {
  block_on(queue.xinfo_consumers(b"s", b"g"))
    .unwrap()
    .into_iter()
    .find(|info| info.name == consumer)
    .map_or(0, |info| info.pending)
}

fn consumer_name_li<C: KvClient>(queue: &ValkeyQueue<C>) -> Vec<Vec<u8>> {
  block_on(queue.xinfo_consumers(b"s", b"g"))
    .unwrap()
    .into_iter()
    .map(|info| info.name)
    .collect()
}

fn auto_claim<C: KvClient>(
  queue: &ValkeyQueue<C>,
  consumer: &str,
  start: StreamId,
  count: usize,
  min_idle_ms: u64,
) -> anydb_valkey_queue::XAutoClaimOutcome {
  block_on(queue.xautoclaim(
    b"s",
    b"g",
    consumer.as_bytes(),
    start,
    &XAutoClaimCfg {
      count,
      min_idle_ms,
      justid: false,
    },
  ))
  .unwrap()
}

#[test]
fn deleted_entry_spends_the_reply_budget_before_the_next_claim() {
  let Fixture { queue, .. } = setup();
  add(&queue, 1);
  add(&queue, 9);
  create_group(&queue);
  assert_eq!(read_new(&queue, "a"), vec![id(1), id(9)]);
  assert_eq!(block_on(queue.xdel(b"s", &[id(1)])).unwrap(), 1);

  // Freshly delivered rows are far below the idle threshold; the deleted
  // identifier must still be cleared, and it spends the only reply slot.
  let first = auto_claim(&queue, "b", StreamId::ZERO, 1, 60_000);
  assert!(first.entry_li.is_empty());
  assert_eq!(first.deleted_id_li, vec![id(1)]);
  assert_eq!(first.next_start, id(9));
  assert_eq!(group_pending(&queue), 1);
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 1);
  assert_eq!(pending.min_id, Some(id(9)));
  assert_eq!(pending.max_id, Some(id(9)));
  assert_eq!(pending.consumer_pending_li.len(), 1);
  assert_eq!(pending.consumer_pending_li[0].name, b"a".to_vec());
  assert_eq!(pending.consumer_pending_li[0].cnt, 1);
  assert_eq!(consumer_pending(&queue, b"a"), 1);

  // The second call resumes from the reported cursor and only now transfers.
  let second = auto_claim(&queue, "b", first.next_start, 1, 0);
  assert_eq!(
    second
      .entry_li
      .iter()
      .map(|entry| entry.id)
      .collect::<Vec<_>>(),
    vec![id(9)]
  );
  assert!(second.deleted_id_li.is_empty());
  assert_eq!(second.next_start, StreamId::ZERO);
  assert_eq!(group_pending(&queue), 1);
  assert_eq!(consumer_pending(&queue, b"a"), 0);
  assert_eq!(consumer_pending(&queue, b"b"), 1);
}

#[test]
fn xclaim_clears_a_deleted_entry_before_the_idle_filter() {
  let Fixture { queue, .. } = setup();
  add(&queue, 1);
  add(&queue, 9);
  create_group(&queue);
  assert_eq!(read_new(&queue, "a"), vec![id(1), id(9)]);
  assert_eq!(block_on(queue.xdel(b"s", &[id(1)])).unwrap(), 1);

  // The idle filter cannot keep a vanished identifier in the pending list.
  let cleaned = block_on(queue.xclaim(
    b"s",
    b"g",
    b"b",
    &[id(1)],
    &XClaimCfg {
      min_idle_ms: 60_000,
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert!(cleaned.is_empty());
  assert_eq!(group_pending(&queue), 1);
  assert_eq!(consumer_pending(&queue, b"a"), 1);

  // The live identifier is still gated by its idle time.
  let gated = block_on(queue.xclaim(
    b"s",
    b"g",
    b"b",
    &[id(9)],
    &XClaimCfg {
      min_idle_ms: 60_000,
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert!(gated.is_empty());
  assert_eq!(consumer_pending(&queue, b"a"), 1);

  let claimed = block_on(queue.xclaim(
    b"s",
    b"g",
    b"b",
    &[id(9)],
    &XClaimCfg {
      min_idle_ms: 0,
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(
    claimed.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![id(9)]
  );
  assert_eq!(group_pending(&queue), 1);
  assert_eq!(consumer_pending(&queue, b"a"), 0);
  assert_eq!(consumer_pending(&queue, b"b"), 1);
}

#[test]
fn cross_page_deletions_stop_exactly_at_the_reply_budget() {
  let cfg = QueueCfg {
    // A four-row page and a four-reply budget make every batch end on a page
    // boundary, which forces the cursor to be resolved from the next page.
    max_item_cnt: 4,
    ..QueueCfg::default()
  };
  let Fixture { queue, .. } = setup_with(cfg, MockTiKvClient::new);
  for idx in 1..=10_u64 {
    add(&queue, idx);
  }
  create_group(&queue);
  let mut delivered = Vec::new();
  loop {
    let batch = read_new(&queue, "a");
    if batch.is_empty() {
      break;
    }
    delivered.extend(batch);
  }
  assert_eq!(delivered, (1..=10_u64).map(id).collect::<Vec<_>>());
  let deleted: Vec<StreamId> = (1..=8_u64).map(id).collect();
  assert_eq!(block_on(queue.xdel(b"s", &deleted)).unwrap(), 8);

  let first = auto_claim(&queue, "b", StreamId::ZERO, 4, u64::MAX);
  assert_eq!(first.deleted_id_li, (1..=4_u64).map(id).collect::<Vec<_>>());
  assert!(first.entry_li.is_empty());
  assert_eq!(first.next_start, id(5));

  let second = auto_claim(&queue, "b", first.next_start, 4, u64::MAX);
  assert_eq!(
    second.deleted_id_li,
    (5..=8_u64).map(id).collect::<Vec<_>>()
  );
  assert!(second.entry_li.is_empty());
  assert_eq!(second.next_start, id(9));

  // The remaining rows survive the idle filter, so the scan reaches the end
  // and reports the zero cursor instead of a guessed successor.
  let third = auto_claim(&queue, "b", second.next_start, 4, u64::MAX);
  assert!(third.deleted_id_li.is_empty());
  assert!(third.entry_li.is_empty());
  assert_eq!(third.next_start, StreamId::ZERO);
  assert_eq!(group_pending(&queue), 2);
  assert_eq!(consumer_pending(&queue, b"a"), 2);
}

#[test]
fn recreated_consumer_rows_are_cleared_without_a_transfer() {
  let Fixture { queue, .. } = setup();
  add(&queue, 1);
  add(&queue, 9);
  create_group(&queue);
  assert_eq!(read_new(&queue, "a"), vec![id(1), id(9)]);
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"a")).unwrap(),
    2
  );
  assert!(block_on(queue.xgroup_createconsumer(b"s", b"g", b"a")).unwrap());

  // Both group rows are stale tombstones: their payloads still exist, so they
  // are cleaned without a transfer and without recreating consumer `b`.
  let outcome = auto_claim(&queue, "b", StreamId::ZERO, 10, 0);
  assert!(outcome.entry_li.is_empty());
  assert!(outcome.deleted_id_li.is_empty());
  assert_eq!(outcome.next_start, StreamId::ZERO);
  assert_eq!(group_pending(&queue), 0);
  assert_eq!(consumer_name_li(&queue), vec![b"a".to_vec()]);
  assert_eq!(consumer_pending(&queue, b"a"), 0);
  let summary = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(summary.cnt, 0);
  assert!(summary.consumer_pending_li.is_empty());
  assert!(
    block_on(queue.xreadgroup(
      b"g",
      b"a",
      &[b"s".to_vec()],
      &[GroupReadId::History(StreamId::ZERO)],
      &XReadGroupCfg::default(),
    ))
    .unwrap()
    .is_none()
  );

  // The recreated consumer still reads and counts exactly once.
  add(&queue, 11);
  assert_eq!(read_new(&queue, "a"), vec![id(11)]);
  assert_eq!(group_pending(&queue), 1);
  assert_eq!(consumer_pending(&queue, b"a"), 1);
}

#[test]
fn justid_returns_ids_after_deleted_cleanup() {
  let Fixture { queue, .. } = setup();
  add(&queue, 1);
  add(&queue, 9);
  create_group(&queue);
  assert_eq!(read_new(&queue, "a"), vec![id(1), id(9)]);
  assert_eq!(block_on(queue.xdel(b"s", &[id(1)])).unwrap(), 1);

  let first = block_on(queue.xautoclaim(
    b"s",
    b"g",
    b"b",
    StreamId::ZERO,
    &XAutoClaimCfg {
      count: 1,
      min_idle_ms: 0,
      justid: true,
    },
  ))
  .unwrap();
  assert!(first.entry_li.is_empty());
  assert_eq!(first.deleted_id_li, vec![id(1)]);
  assert_eq!(first.next_start, id(9));

  let second = block_on(queue.xautoclaim(
    b"s",
    b"g",
    b"b",
    first.next_start,
    &XAutoClaimCfg {
      count: 1,
      min_idle_ms: 0,
      justid: true,
    },
  ))
  .unwrap();
  assert_eq!(second.entry_li.len(), 1);
  assert_eq!(second.entry_li[0].id, id(9));
  assert!(second.entry_li[0].entry.is_none());
  assert!(second.deleted_id_li.is_empty());
  assert_eq!(second.next_start, StreamId::ZERO);
  assert_eq!(group_pending(&queue), 1);
  assert_eq!(consumer_pending(&queue, b"a"), 0);
  assert_eq!(consumer_pending(&queue, b"b"), 1);
}

/// Shared on/off state of one injected multi-row read fault.
struct FaultState {
  /// Whether the next multi-row read fails; a point read never consumes it.
  armed: Cell<bool>,
}

impl FaultState {
  /// Arms one fault for the next multi-row read.
  fn arm(&self) {
    self.armed.set(true);
  }
}

/// Forwards every call to the simulator and consumes one armed read fault.
#[derive(Clone)]
struct FaultClient {
  inner: MockTiKvClient,
  state: Rc<FaultState>,
}

impl FaultClient {
  fn new(inner: MockTiKvClient, state: Rc<FaultState>) -> Self {
    Self { inner, state }
  }
}

impl KvIdentity for FaultClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for FaultClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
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

impl KvClient for FaultClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    if req.key_li.len() >= 2 && self.state.armed.get() {
      self.state.armed.set(false);
      return Err(KvError::Coprocessor("injected batch read failure"));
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
}

#[test]
fn batch_read_failure_leaves_the_pending_list_untouched() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let state = Rc::new(FaultState {
    armed: Cell::new(false),
  });
  let client = FaultClient::new(MockTiKvClient::new(cluster, codec), Rc::clone(&state));
  let queue = ValkeyQueue::new(client, keyspace, tenant(), db(), QueueCfg::default())
    .unwrap()
    .with_clock(now_ms);
  add(&queue, 1);
  add(&queue, 9);
  create_group(&queue);
  assert_eq!(read_new(&queue, "a"), vec![id(1), id(9)]);
  assert_eq!(block_on(queue.xdel(b"s", &[id(1)])).unwrap(), 1);

  state.arm();
  let failed = block_on(queue.xautoclaim(
    b"s",
    b"g",
    b"b",
    StreamId::ZERO,
    &XAutoClaimCfg {
      count: 1,
      min_idle_ms: 60_000,
      justid: false,
    },
  ));
  assert!(matches!(failed, Err(Error::Kv(_))));

  // Nothing was removed or transferred by the failed batch.
  assert_eq!(group_pending(&queue), 2);
  assert_eq!(consumer_pending(&queue, b"a"), 2);
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 2);
  assert_eq!(pending.min_id, Some(id(1)));

  let retried = auto_claim(&queue, "b", StreamId::ZERO, 1, 60_000);
  assert_eq!(retried.deleted_id_li, vec![id(1)]);
  assert!(retried.entry_li.is_empty());
  assert_eq!(retried.next_start, id(9));
  assert_eq!(group_pending(&queue), 1);
  assert_eq!(consumer_pending(&queue, b"a"), 1);
  assert_eq!(consumer_pending(&queue, b"b"), 0);

  let claimed = auto_claim(&queue, "b", retried.next_start, 1, 0);
  assert_eq!(
    claimed
      .entry_li
      .iter()
      .map(|entry| entry.id)
      .collect::<Vec<_>>(),
    vec![id(9)]
  );
  assert_eq!(group_pending(&queue), 1);
  assert_eq!(consumer_pending(&queue, b"a"), 0);
  assert_eq!(consumer_pending(&queue, b"b"), 1);
}

#[test]
fn concurrent_ack_conflict_keeps_counts_exact_once() {
  let Fixture { queue, cluster } = setup();
  add(&queue, 1);
  add(&queue, 9);
  create_group(&queue);
  assert_eq!(read_new(&queue, "a"), vec![id(1), id(9)]);
  assert_eq!(block_on(queue.xdel(b"s", &[id(1)])).unwrap(), 1);

  // An in-flight XACK holds the shared metadata lock while the claim runs.
  let codec = cluster.codec("anydb").unwrap();
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let mut ack_txn = block_on(TiKvTxn::begin(
    client,
    TxnCfg::optimistic(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  let meta = meta_key(tenant(), phys(), b"s");
  ack_txn.ensure_primary(&meta);
  block_on(ack_txn.lock(&[meta], true)).unwrap();

  let conflicted = block_on(queue.xautoclaim(
    b"s",
    b"g",
    b"b",
    StreamId::ZERO,
    &XAutoClaimCfg {
      count: 1,
      min_idle_ms: 0,
      justid: false,
    },
  ));
  assert!(matches!(conflicted, Err(Error::Kv(KvError::Conflict))));
  assert_eq!(group_pending(&queue), 2);
  assert_eq!(consumer_pending(&queue, b"a"), 2);

  block_on(ack_txn.rollback()).unwrap();

  // The retry performs the deletion and one transfer, each counted once.
  let first = auto_claim(&queue, "b", StreamId::ZERO, 1, 0);
  assert_eq!(first.deleted_id_li, vec![id(1)]);
  assert!(first.entry_li.is_empty());
  assert_eq!(first.next_start, id(9));
  assert_eq!(group_pending(&queue), 1);
  assert_eq!(consumer_pending(&queue, b"a"), 1);

  let second = auto_claim(&queue, "b", first.next_start, 1, 0);
  assert_eq!(
    second
      .entry_li
      .iter()
      .map(|entry| entry.id)
      .collect::<Vec<_>>(),
    vec![id(9)]
  );
  assert_eq!(second.next_start, StreamId::ZERO);
  assert_eq!(group_pending(&queue), 1);
  assert_eq!(consumer_pending(&queue, b"a"), 0);
  assert_eq!(consumer_pending(&queue, b"b"), 1);
}

#[test]
fn idle_filter_alone_never_transfers_or_clears() {
  let Fixture { queue, .. } = setup();
  add(&queue, 1);
  add(&queue, 9);
  create_group(&queue);
  assert_eq!(read_new(&queue, "a"), vec![id(1), id(9)]);

  // Live entries below the threshold stay with their owner.
  let gated = auto_claim(&queue, "b", StreamId::ZERO, 1, 60_000);
  assert!(gated.entry_li.is_empty());
  assert!(gated.deleted_id_li.is_empty());
  assert_eq!(gated.next_start, StreamId::ZERO);
  assert_eq!(group_pending(&queue), 2);
  assert_eq!(consumer_pending(&queue, b"a"), 2);
  assert!(
    consumer_name_li(&queue)
      .iter()
      .all(|name| name.as_slice() != b"b")
  );

  set_now(now_ms().saturating_add(60_000));
  let claimed = auto_claim(&queue, "b", StreamId::ZERO, 10, 60_000);
  assert_eq!(
    claimed
      .entry_li
      .iter()
      .map(|entry| entry.id)
      .collect::<Vec<_>>(),
    vec![id(1), id(9)]
  );
  assert_eq!(claimed.next_start, StreamId::ZERO);
  assert_eq!(group_pending(&queue), 2);
  assert_eq!(consumer_pending(&queue, b"a"), 0);
  assert_eq!(consumer_pending(&queue, b"b"), 2);
}

#[test]
fn empty_pending_list_reports_the_zero_cursor() {
  let Fixture { queue, .. } = setup();
  add(&queue, 1);
  assert_eq!(block_on(queue.xdel(b"s", &[id(1)])).unwrap(), 1);
  create_group(&queue);
  let outcome = auto_claim(&queue, "a", StreamId::ZERO, 10, 0);
  assert!(outcome.entry_li.is_empty());
  assert!(outcome.deleted_id_li.is_empty());
  assert_eq!(outcome.next_start, StreamId::ZERO);
  assert_eq!(group_pending(&queue), 0);
}
