use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, GroupReadId, GroupStart, QueueCfg, StreamId, ValkeyQueue, XAddCfg, XReadGroupCfg,
};
use anydb_valkey_store::{
  GcTask, PhysDb, SetCfg, ValkeyKeyspace, ValkeyStore, gc_queue_end, gc_queue_prefix, version_end,
  version_start,
};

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

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn setup() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(
    client,
    keyspace.clone(),
    tenant(),
    db(),
    QueueCfg::default(),
  )
  .unwrap()
  .with_clock(now_ms);
  Fixture {
    queue,
    cluster,
    keyspace,
  }
}

fn store_for(fixture: &Fixture) -> ValkeyStore<MockTiKvClient> {
  let codec = fixture.cluster.codec("anydb").unwrap();
  let client = MockTiKvClient::new(fixture.cluster.clone(), codec);
  ValkeyStore::new(client, fixture.keyspace.clone(), tenant(), db())
    .unwrap()
    .with_clock(now_ms)
}

fn gc_task_li(fixture: &Fixture) -> Vec<GcTask> {
  let begin = fixture.keyspace.pack(&gc_queue_prefix(tenant(), phys()));
  let end = fixture.keyspace.pack(&gc_queue_end(tenant(), phys()));
  fixture
    .cluster
    .scan_range(&begin, &end, fixture.cluster.tso_one(), 64)
    .into_iter()
    .map(|(_, raw)| GcTask::decode(&raw).unwrap())
    .collect()
}

fn version_row_cnt(fixture: &Fixture, version: u64) -> usize {
  let begin = fixture
    .keyspace
    .pack(&version_start(tenant(), phys(), version));
  let end = fixture
    .keyspace
    .pack(&version_end(tenant(), phys(), version));
  fixture
    .cluster
    .scan_range(&begin, &end, fixture.cluster.tso_one(), 256)
    .len()
}

fn add(queue: &ValkeyQueue<MockTiKvClient>, idx: u64) {
  block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(idx, 0)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
}

fn read_new(queue: &ValkeyQueue<MockTiKvClient>, group: &str, consumer: &str) -> usize {
  block_on(queue.xreadgroup(
    group.as_bytes(),
    consumer.as_bytes(),
    &[b"s".to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg::default(),
  ))
  .unwrap()
  .map(|read_li| read_li[0].entry_li.len())
  .unwrap_or(0)
}

#[test]
fn set_overwrite_reclaims_every_stream_group_version() {
  let fixture = setup();
  let queue = &fixture.queue;
  for idx in 1..=3_u64 {
    add(queue, idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(queue, "g", "c1"), 3);

  let store = store_for(&fixture);
  block_on(store.set(b"s", b"plain", SetCfg::default())).unwrap();

  let task_li = gc_task_li(&fixture);
  // The stream version, its group version and the consumer pending index.
  assert!(task_li.len() >= 3, "tasks: {task_li:?}");
  assert!(block_on(store.drain_gc(32)).unwrap().task_cnt >= task_li.len());
  for task in &task_li {
    assert_eq!(version_row_cnt(&fixture, task.version.get()), 0);
  }
  assert_eq!(block_on(store.get(b"s")).unwrap(), Some(b"plain".to_vec()));
}

#[test]
fn expire_zero_reclaims_every_stream_group_version() {
  let fixture = setup();
  let queue = &fixture.queue;
  for idx in 1..=3_u64 {
    add(queue, idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(queue, "g", "c1"), 3);

  let store = store_for(&fixture);
  assert!(block_on(store.expire(b"s", 0)).unwrap());

  let task_li = gc_task_li(&fixture);
  assert!(task_li.len() >= 3, "tasks: {task_li:?}");
  assert!(block_on(store.drain_gc(32)).unwrap().task_cnt >= task_li.len());
  for task in &task_li {
    assert_eq!(version_row_cnt(&fixture, task.version.get()), 0);
  }
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
}

#[test]
fn lazy_expiry_reclaims_every_stream_group_version() {
  let fixture = setup();
  let queue = &fixture.queue;
  for idx in 1..=3_u64 {
    add(queue, idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(queue, "g", "c1"), 3);
  let store = store_for(&fixture);
  assert!(block_on(store.expire(b"s", 1)).unwrap());
  set_now(now_ms().saturating_add(2_000));
  assert_eq!(block_on(store.get(b"s")).unwrap(), None);
  // The foreground read defers cleanup; the next GC drain commits it.
  assert!(block_on(store.drain_gc(32)).unwrap().task_cnt >= 3);
  for task in &gc_task_li(&fixture) {
    assert_eq!(version_row_cnt(&fixture, task.version.get()), 0);
  }
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
}
