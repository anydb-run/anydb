use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, CONSUMER_INACTIVE_NONE, Error, GroupReadId, GroupStart, QueueCfg, StreamId, StreamReadId,
  ValkeyQueue, XAddCfg, XAutoClaimCfg, XReadCfg, XReadGroupCfg,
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
fn delconsumer_is_o1_and_reclaims_its_index_version() {
  let fixture = setup();
  let queue = &fixture.queue;
  for idx in 1..=3_u64 {
    add(queue, idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(queue, "g", "c1"), 3);

  let scans_before = fixture.cluster.scan_call_cnt();
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"c1")).unwrap(),
    3
  );
  // Deleting a consumer never sweeps the pending list.
  assert_eq!(fixture.cluster.scan_call_cnt(), scans_before);

  let task_li = gc_task_li(&fixture);
  assert_eq!(task_li.len(), 1);
  let consumer_version = task_li[0].version.get();
  assert!(version_row_cnt(&fixture, consumer_version) > 0);

  let store = store_for(&fixture);
  assert!(block_on(store.drain_gc(16)).unwrap().task_cnt >= 1);
  assert_eq!(version_row_cnt(&fixture, consumer_version), 0);
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 0);
  assert!(
    block_on(queue.xinfo_consumers(b"s", b"g"))
      .unwrap()
      .is_empty()
  );
}

#[test]
fn stream_del_reclaims_every_group_and_consumer_version() {
  let fixture = setup();
  let queue = &fixture.queue;
  for idx in 1..=3_u64 {
    add(queue, idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(queue, "g", "c1"), 3);

  assert_eq!(block_on(queue.del(&[b"s".to_vec()])).unwrap(), 1);
  let task_li = gc_task_li(&fixture);
  // The stream version, the group version and the consumer index version.
  assert!(task_li.len() >= 3);
  for task in &task_li {
    assert!(version_row_cnt(&fixture, task.version.get()) > 0);
  }

  let store = store_for(&fixture);
  assert!(block_on(store.drain_gc(32)).unwrap().task_cnt >= task_li.len());
  for task in &task_li {
    assert_eq!(version_row_cnt(&fixture, task.version.get()), 0);
  }
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
  assert!(matches!(
    block_on(queue.xgroup_create(b"s", b"g", GroupStart::Last, false, None)),
    Err(Error::NoStream)
  ));
}

#[test]
fn created_consumer_reports_the_never_active_sentinel() {
  let fixture = setup();
  let queue = &fixture.queue;
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Last, true, None)).unwrap();
  assert!(block_on(queue.xgroup_createconsumer(b"s", b"g", b"c1")).unwrap());
  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  assert_eq!(consumer_li[0].idle_ms, 0);
  assert_eq!(consumer_li[0].inactive_ms, CONSUMER_INACTIVE_NONE);

  add(queue, 1);
  assert_eq!(read_new(queue, "g", "c1"), 1);
  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  assert_eq!(consumer_li[0].inactive_ms, 0);
}

#[test]
fn xautoclaim_small_count_resumes_without_skipping() {
  let fixture = setup();
  let queue = &fixture.queue;
  for idx in 1..=10_u64 {
    add(queue, idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(queue, "g", "c1"), 10);
  set_now(now_ms().saturating_add(1_000));

  let mut claimed = Vec::new();
  let mut start = StreamId::ZERO;
  loop {
    let outcome = block_on(queue.xautoclaim(
      b"s",
      b"g",
      b"c2",
      start,
      &XAutoClaimCfg {
        count: 2,
        min_idle_ms: 500,
        justid: false,
      },
    ))
    .unwrap();
    claimed.extend(outcome.entry_li.iter().map(|entry| entry.id));
    if outcome.next_start == StreamId::ZERO {
      break;
    }
    start = outcome.next_start;
  }
  assert_eq!(
    claimed,
    (1..=10_u64)
      .map(|idx| StreamId::new(idx, 0))
      .collect::<Vec<_>>()
  );
}

#[test]
fn xread_rejects_non_stream_keys() {
  let fixture = setup();
  let queue = &fixture.queue;
  block_on(queue.rpush(b"l", &[b"a".to_vec()])).unwrap();
  assert!(matches!(
    block_on(queue.xread(
      &[b"l".to_vec()],
      &[StreamReadId::Id(StreamId::ZERO)],
      &XReadCfg::default(),
    )),
    Err(Error::WrongType)
  ));

  let store = store_for(&fixture);
  block_on(store.set(b"str", b"v", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(queue.xread(
      &[b"str".to_vec()],
      &[StreamReadId::Id(StreamId::ZERO)],
      &XReadCfg::default(),
    )),
    Err(Error::WrongType)
  ));
}

#[test]
fn xreadgroup_multi_key_rejects_before_writing() {
  let fixture = setup();
  let queue = &fixture.queue;
  add(queue, 1);
  add(queue, 2);
  block_on(queue.xadd(
    b"t",
    AddId::Explicit(StreamId::new(1, 0)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();

  assert!(matches!(
    block_on(queue.xreadgroup(
      b"g",
      b"c1",
      &[b"s".to_vec(), b"t".to_vec()],
      &[GroupReadId::New, GroupReadId::New],
      &XReadGroupCfg::default(),
    )),
    Err(Error::NoGroup)
  ));
  // The valid key was not delivered before the missing group was reported.
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 0);
  let read = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &[b"s".to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg::default(),
  ))
  .unwrap()
  .unwrap();
  assert_eq!(read[0].entry_li.len(), 2);
  assert!(matches!(
    block_on(queue.xgroup_create(b"t", b"g", GroupStart::Last, false, None)),
    Ok(true)
  ));
}
