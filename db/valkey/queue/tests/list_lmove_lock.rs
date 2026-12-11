use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{KvError, TiKvTxn, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, QueueCfg, ValkeyQueue};
use anydb_valkey_store::{PhysDb, ValkeyKeyspace, meta_key};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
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
}

fn setup() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(client, keyspace, tenant(), db(), QueueCfg::default())
    .unwrap()
    .with_clock(now_ms);
  Fixture { queue, cluster }
}

fn optimistic_txn(fixture: &Fixture) -> TiKvTxn<MockTiKvClient> {
  let codec = fixture.cluster.codec("anydb").unwrap();
  let client = MockTiKvClient::new(fixture.cluster.clone(), codec);
  block_on(TiKvTxn::begin(
    client,
    TxnCfg::optimistic(),
    TimeoutBudget::empty(),
  ))
  .unwrap()
}

#[test]
fn same_chunk_rotation_conflicts_with_an_in_flight_del() {
  let fixture = setup();
  let queue = &fixture.queue;
  // Three large items keep the list chunked in one physical chunk, so `LMOVE`
  // rotates the chunk in place instead of rewriting the metadata row.
  let item_li = (*b"abc").map(|byte| vec![byte; 30_000]);
  block_on(queue.rpush(b"l", &item_li)).unwrap();
  assert_eq!(
    block_on(queue.lrange(b"l", 0, -1)).unwrap(),
    item_li.to_vec()
  );

  let meta = meta_key(tenant(), phys(), b"l");
  let mut del_txn = optimistic_txn(&fixture);
  del_txn.ensure_primary(&meta);
  block_on(del_txn.lock(&[meta], true)).unwrap();

  assert!(matches!(
    block_on(queue.lmove(b"l", b"l", true, false)),
    Err(Error::Kv(KvError::Conflict))
  ));

  block_on(del_txn.rollback()).unwrap();
  assert_eq!(
    block_on(queue.lmove(b"l", b"l", true, false)).unwrap(),
    Some(item_li[0].clone())
  );
  assert_eq!(
    block_on(queue.lrange(b"l", 0, -1)).unwrap(),
    vec![item_li[1].clone(), item_li[2].clone(), item_li[0].clone()]
  );
}
