use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, IdBound, QueueCfg, StreamId, TrimBy, TrimCfg, ValkeyQueue, XAddCfg,
};
use anydb_valkey_store::ValkeyKeyspace;
use hio::MockRuntime;

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
  static RT: hio::MockRuntime = MockRuntime::new().expect("mock runtime");
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn block_on<F: Future>(fut: F) -> F::Output {
  RT.with(|rt| {
    rt.block_on(async {
      let out = fut.await;
      hio::yield_now().await;
      out
    })
  })
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn setup() -> ValkeyQueue<MockTiKvClient> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  ValkeyQueue::new(client, keyspace, tenant(), db(), QueueCfg::default())
    .unwrap()
    .with_clock(now_ms)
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

#[test]
fn exact_xtrim_removes_more_than_one_work_window() {
  let queue = setup();
  for idx in 1..=16_385_u64 {
    add(&queue, idx);
  }
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 16_385);
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(1),
      approx: false,
      limit: None,
    },
  ))
  .unwrap();
  assert_eq!(removed, 16_384);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 1);
  let entry_li = block_on(queue.xrange(
    b"s",
    IdBound::Included(StreamId::new(16_385, 0)),
    IdBound::Included(StreamId::new(16_385, 0)),
    None,
  ))
  .unwrap();
  assert_eq!(entry_li.len(), 1);
  assert_eq!(entry_li[0].id, StreamId::new(16_385, 0));
}

#[test]
fn approximate_xtrim_honours_the_explicit_limit() {
  let queue = setup();
  for idx in 1..=200_u64 {
    add(&queue, idx);
  }
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(1),
      approx: true,
      limit: Some(10),
    },
  ))
  .unwrap();
  assert_eq!(removed, 10);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 190);
}
