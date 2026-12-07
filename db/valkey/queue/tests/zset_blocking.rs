use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::time::Duration;

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{QueueCfg, ValkeyQueue};
use anydb_valkey_store::{ValkeyKeyspace, decode_meta, meta_key};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let cx_waker = Waker::noop();
  let mut cx = Context::from_waker(cx_waker);
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

fn join2<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
  let mut a = pin!(a);
  let mut b = pin!(b);
  let cx_waker = Waker::noop();
  let mut cx = Context::from_waker(cx_waker);
  let mut a_out = None;
  let mut b_out = None;
  loop {
    if a_out.is_none()
      && let Poll::Ready(value) = a.as_mut().poll(&mut cx)
    {
      a_out = Some(value);
    }
    if b_out.is_none()
      && let Poll::Ready(value) = b.as_mut().poll(&mut cx)
    {
      b_out = Some(value);
    }
    match (a_out, b_out) {
      (Some(a_value), Some(b_value)) => return (a_value, b_value),
      (a_value, b_value) => {
        a_out = a_value;
        b_out = b_value;
      }
    }
  }
}

struct YieldOnce(bool);

impl Future for YieldOnce {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.0 {
      return Poll::Ready(());
    }
    self.0 = true;
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

async fn yield_once() {
  YieldOnce(false).await;
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn setup() -> (ValkeyQueue<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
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
  (queue, cluster, keyspace)
}

fn v(text: &str) -> Vec<u8> {
  text.as_bytes().to_vec()
}

fn pair(score: f64, member: &str) -> (f64, Vec<u8>) {
  (score, v(member))
}

#[test]
fn zadd_and_inline_pop_order() {
  let (queue, ..) = setup();
  assert_eq!(
    block_on(queue.zadd(b"z", &[pair(1.0, "a"), pair(2.0, "b"), pair(1.0, "c")])).unwrap(),
    3
  );
  assert_eq!(block_on(queue.zadd(b"z", &[pair(3.0, "a")])).unwrap(), 0);
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 3);
  assert_eq!(
    block_on(queue.zpopmin(b"z", 2)).unwrap(),
    vec![pair(1.0, "c"), pair(2.0, "b")]
  );
  assert_eq!(
    block_on(queue.zpopmax(b"z", 1)).unwrap(),
    vec![pair(3.0, "a")]
  );
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 0);
}

#[test]
fn large_sorted_set_promotes_to_external_rows() {
  let (queue, cluster, keyspace) = setup();
  let pair_li: Vec<(f64, Vec<u8>)> = (0..100)
    .map(|idx| (f64::from(idx), v(&format!("m{idx}"))))
    .collect();
  assert_eq!(block_on(queue.zadd(b"z", &pair_li)).unwrap(), 100);
  let physical = keyspace.pack(&meta_key(tenant(), db(), b"z"));
  let raw = cluster.get_value(&physical, cluster.tso_one()).unwrap();
  let meta = decode_meta(&raw).unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  let low = block_on(queue.zpopmin(b"z", 3)).unwrap();
  assert_eq!(low, vec![pair(0.0, "m0"), pair(1.0, "m1"), pair(2.0, "m2")]);
  let high = block_on(queue.zpopmax(b"z", 3)).unwrap();
  assert_eq!(
    high,
    vec![pair(99.0, "m99"), pair(98.0, "m98"), pair(97.0, "m97")]
  );
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 94);
}

#[test]
fn external_ties_follow_member_order() {
  let (queue, ..) = setup();
  let pair_li: Vec<(f64, Vec<u8>)> = (0..100)
    .map(|idx| (0.0, v(&format!("m{idx:03}"))))
    .collect();
  block_on(queue.zadd(b"z", &pair_li)).unwrap();
  assert_eq!(
    block_on(queue.zpopmin(b"z", 3)).unwrap(),
    vec![pair(0.0, "m000"), pair(0.0, "m001"), pair(0.0, "m002")]
  );
  assert_eq!(
    block_on(queue.zpopmax(b"z", 3)).unwrap(),
    vec![pair(0.0, "m099"), pair(0.0, "m098"), pair(0.0, "m097")]
  );
}

#[test]
fn negative_scores_sort_before_positive_ones() {
  let (queue, ..) = setup();
  block_on(queue.zadd(
    b"z",
    &[pair(1.0, "pos"), pair(-2.5, "neg"), pair(0.0, "zero")],
  ))
  .unwrap();
  assert_eq!(
    block_on(queue.zpopmin(b"z", 1)).unwrap(),
    vec![pair(-2.5, "neg")]
  );
  assert_eq!(
    block_on(queue.zpopmax(b"z", 1)).unwrap(),
    vec![pair(1.0, "pos")]
  );
}

#[test]
fn bzpopmin_wakes_on_zadd() {
  let (queue, ..) = setup();
  let key_li = [b"z".to_vec()];
  let consumer = queue.bzpopmin(&key_li, None);
  let producer = async {
    yield_once().await;
    queue.zadd(b"z", &[pair(2.0, "b")]).await.unwrap();
  };
  let (pop, ()) = join2(consumer, producer);
  let pop = pop.unwrap().unwrap();
  assert_eq!(pop.key, b"z".to_vec());
  assert_eq!(pop.pair_li, vec![pair(2.0, "b")]);
}

#[test]
fn bzpopmax_wakes_with_the_highest_score() {
  let (queue, ..) = setup();
  let key_li = [b"z".to_vec()];
  let consumer = queue.bzpopmax(&key_li, None);
  let producer = async {
    yield_once().await;
    queue
      .zadd(b"z", &[pair(1.0, "low"), pair(4.0, "high")])
      .await
      .unwrap();
  };
  let (pop, ()) = join2(consumer, producer);
  let pop = pop.unwrap().unwrap();
  assert_eq!(pop.pair_li, vec![pair(4.0, "high")]);
}

#[test]
fn bzmpop_waits_and_expires() {
  let (queue, ..) = setup();
  let key_li = [b"a".to_vec(), b"b".to_vec()];
  let consumer = queue.bzmpop(&key_li, false, 1, None);
  let producer = async {
    yield_once().await;
    queue
      .zadd(b"b", &[pair(1.0, "low"), pair(5.0, "high")])
      .await
      .unwrap();
  };
  let (pop, ()) = join2(consumer, producer);
  let pop = pop.unwrap().unwrap();
  assert_eq!(pop.key, b"b".to_vec());
  assert_eq!(pop.pair_li, vec![pair(5.0, "high")]);

  let timeout =
    block_on(queue.bzpopmax(&[b"empty".to_vec()], Some(Duration::from_millis(5)))).unwrap();
  assert!(timeout.is_none());
}
