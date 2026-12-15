use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{rc::Rc, time::Duration};

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, KeyWakeInbox, ListPop, QueueCfg, ValkeyQueue};
use anydb_valkey_store::ValkeyKeyspace;
use hio::MockRuntime;
use hio_sync::AbortSource;

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

thread_local! {
  static RT: hio::MockRuntime = MockRuntime::new().expect("mock runtime");
}

fn block_on<F: Future>(fut: F) -> F::Output {
  RT.with(|rt| rt.block_on(fut))
}

fn join2<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
  RT.with(|rt| rt.block_on(hio::join(a, b)))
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

fn org() -> OrgId {
  OrgId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn setup() -> (ValkeyQueue<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(client, keyspace.clone(), org(), db(), QueueCfg::default())
    .unwrap()
    .with_clock(now_ms);
  (queue, cluster, keyspace)
}

fn setup_pair() -> (
  ValkeyQueue<MockTiKvClient>,
  ValkeyQueue<MockTiKvClient>,
  MockCluster,
  ValkeyKeyspace,
) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let first_inbox = Rc::new(KeyWakeInbox::new());
  let second_inbox = Rc::new(KeyWakeInbox::new());
  let first_handle = first_inbox.handle();
  let second_handle = second_inbox.handle();
  let first = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace.clone(),
    org(),
    db(),
    QueueCfg::default(),
  )
  .unwrap()
  .with_clock(now_ms)
  .with_wake_inbox(first_inbox)
  .with_wake_fanout(vec![second_handle]);
  let second = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace.clone(),
    org(),
    db(),
    QueueCfg::default(),
  )
  .unwrap()
  .with_clock(now_ms)
  .with_wake_inbox(second_inbox)
  .with_wake_fanout(vec![first_handle]);
  (first, second, cluster, keyspace)
}

fn require_send<T: Send>(value: T) -> T {
  value
}

fn v(text: &str) -> Vec<u8> {
  text.as_bytes().to_vec()
}

fn poll_until_blocked<F: Future>(
  fut: &mut Pin<&mut F>,
  queue: &ValkeyQueue<MockTiKvClient>,
  want: usize,
) -> bool {
  let cx_waker = Waker::noop();
  let mut cx = Context::from_waker(cx_waker);
  for _ in 0..256 {
    if fut.as_mut().poll(&mut cx).is_ready() {
      return false;
    }
    if queue.blocked_cnt() >= want {
      return true;
    }
  }
  false
}

#[test]
fn blpop_wakes_on_push() {
  let (queue, ..) = setup();
  let key_li = [b"q".to_vec()];
  let consumer = queue.blpop(&key_li, None);
  let producer = async {
    yield_once().await;
    queue.rpush(b"q", &[v("a")]).await.unwrap();
  };
  let (pop, ()) = join2(consumer, producer);
  let pop = pop.unwrap().unwrap();
  assert_eq!(
    pop,
    ListPop {
      key: b"q".to_vec(),
      item_li: vec![v("a")]
    }
  );
  assert_eq!(queue.blocked_cnt(), 0);
}

#[test]
fn brpop_and_blmove_wake_on_push() {
  let (queue, ..) = setup();
  let consumer = queue.blmove(b"src", b"dst", true, false, None);
  let producer = async {
    yield_once().await;
    queue.rpush(b"src", &[v("x")]).await.unwrap();
  };
  let (item, ()) = join2(consumer, producer);
  assert_eq!(item.unwrap(), Some(v("x")));
  assert_eq!(block_on(queue.lrange(b"dst", 0, -1)).unwrap(), vec![v("x")]);

  let key_li = [b"tail".to_vec()];
  let consumer = queue.brpop(&key_li, None);
  let producer = async {
    yield_once().await;
    queue.rpush(b"tail", &[v("1"), v("2")]).await.unwrap();
  };
  let (pop, ()) = join2(consumer, producer);
  assert_eq!(pop.unwrap().unwrap().item_li, vec![v("2")]);
}

#[test]
fn blmpop_waits_on_every_key() {
  let (queue, ..) = setup();
  let key_li = [b"a".to_vec(), b"b".to_vec()];
  let consumer = queue.blmpop(&key_li, true, 2, None);
  let producer = async {
    yield_once().await;
    queue.rpush(b"b", &[v("1"), v("2"), v("3")]).await.unwrap();
  };
  let (pop, ()) = join2(consumer, producer);
  let pop = pop.unwrap().unwrap();
  assert_eq!(pop.key, b"b".to_vec());
  assert_eq!(pop.item_li, vec![v("1"), v("2")]);
}

#[test]
fn timeout_expires_without_a_push() {
  let (queue, ..) = setup();
  let key_li = [b"q".to_vec()];
  let pop = block_on(queue.blpop(&key_li, Some(Duration::from_millis(5)))).unwrap();
  assert!(pop.is_none());
  assert_eq!(queue.blocked_cnt(), 0);
}

#[test]
fn dropped_consumer_unregisters_and_keeps_the_item() {
  let (queue, ..) = setup();
  let key_li = [b"q".to_vec()];
  {
    let mut fut = pin!(queue.blpop(&key_li, None));
    assert!(poll_until_blocked(&mut fut, &queue, 1));
  }
  assert_eq!(queue.blocked_cnt(), 0);
  assert_eq!(block_on(queue.rpush(b"q", &[v("kept")])).unwrap(), 1);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 1);
}

#[test]
fn fifo_fairness_across_multiple_keys() {
  let (queue, ..) = setup();
  let first_key_li = [b"a".to_vec(), b"b".to_vec()];
  let second_key_li = [b"b".to_vec(), b"c".to_vec()];
  let mut first = pin!(queue.blpop(&first_key_li, None));
  let mut second = pin!(queue.blpop(&second_key_li, None));
  assert!(poll_until_blocked(&mut first, &queue, 1));
  assert!(poll_until_blocked(&mut second, &queue, 2));

  block_on(queue.rpush(b"b", &[v("one")])).unwrap();
  assert_eq!(queue.blocked_cnt(), 1);
  let cx_waker = Waker::noop();
  let mut cx = Context::from_waker(cx_waker);
  let first_pop = loop {
    if let Poll::Ready(value) = first.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(first_pop.item_li, vec![v("one")]);

  block_on(queue.rpush(b"b", &[v("two")])).unwrap();
  assert_eq!(queue.blocked_cnt(), 0);
  let second_pop = loop {
    if let Poll::Ready(value) = second.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(second_pop.item_li, vec![v("two")]);
}

#[test]
fn cross_core_key_wake_reaches_another_engine() {
  let (producer, consumer, _cluster, _keyspace) = setup_pair();
  let key_li = [b"q".to_vec()];
  let mut waiting = pin!(consumer.blpop(&key_li, None));
  assert!(poll_until_blocked(&mut waiting, &consumer, 1));

  block_on(producer.rpush(b"q", &[v("remote")])).unwrap();
  let cx_waker = Waker::noop();
  let mut cx = Context::from_waker(cx_waker);
  assert!(waiting.as_mut().poll(&mut cx).is_pending());
  assert!(consumer.wake_pending());

  let abort = AbortSource::new();
  let token = abort.token();
  abort.abort();
  assert_eq!(consumer.pump_wake_abort(&token), 0);
  assert!(consumer.wake_pending());
  let _handle = require_send(consumer.wake_handle());
  assert_eq!(consumer.pump_wake(), 1);
  let pop = loop {
    if let Poll::Ready(value) = waiting.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(pop.item_li, vec![v("remote")]);
}

#[test]
fn a_dispatched_but_dropped_consumer_hands_the_wake_to_the_next() {
  let (queue, ..) = setup();
  let key_li = [b"q".to_vec()];
  let mut first = Some(Box::pin(queue.blpop(&key_li, None)));
  let mut second = Some(Box::pin(queue.blpop(&key_li, None)));
  let cx_waker = Waker::noop();
  let mut cx = Context::from_waker(cx_waker);
  for want in 1..=2 {
    let fut = match want {
      1 => first.as_mut(),
      _ => second.as_mut(),
    };
    let fut = fut.unwrap();
    let mut registered = false;
    for _ in 0..256 {
      assert!(fut.as_mut().poll(&mut cx).is_pending());
      if queue.blocked_cnt() >= want {
        registered = true;
        break;
      }
    }
    assert!(registered);
  }

  block_on(queue.rpush(b"q", &[v("handoff")])).unwrap();
  assert_eq!(queue.blocked_cnt(), 1);
  first.take();
  assert_eq!(queue.blocked_cnt(), 0);

  let second = second.as_mut().unwrap();
  let pop = loop {
    if let Poll::Ready(value) = second.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(pop.item_li, vec![v("handoff")]);
}

#[test]
fn handoff_only_retargets_the_key_that_triggered_the_wake() {
  let (queue, ..) = setup();
  let a_li = [b"a".to_vec()];
  let ab_li = [b"a".to_vec(), b"b".to_vec()];
  let mut on_a = Some(Box::pin(queue.blpop(&a_li, None)));
  let mut on_ab = Some(Box::pin(queue.blpop(&ab_li, None)));
  let cx_waker = Waker::noop();
  let mut cx = Context::from_waker(cx_waker);
  for (want, fut) in [(1, on_a.as_mut()), (2, on_ab.as_mut())] {
    let fut = fut.unwrap();
    let mut registered = false;
    for _ in 0..256 {
      assert!(fut.as_mut().poll(&mut cx).is_pending());
      if queue.blocked_cnt() >= want {
        registered = true;
        break;
      }
    }
    assert!(registered);
  }

  block_on(queue.rpush(b"b", &[v("for-ab")])).unwrap();
  assert_eq!(queue.blocked_cnt(), 1);
  on_ab.take();
  assert_eq!(queue.blocked_cnt(), 1);

  block_on(queue.rpush(b"a", &[v("for-a")])).unwrap();
  assert_eq!(queue.blocked_cnt(), 0);
  let fut = on_a.as_mut().unwrap();
  let pop = loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(pop.key, b"a".to_vec());
  assert_eq!(pop.item_li, vec![v("for-a")]);
}

#[test]
fn watch_event_wakes_a_blocked_consumer() {
  let (queue, ..) = setup();
  let key_li = [b"q".to_vec()];
  let mut waiting = pin!(queue.blpop(&key_li, None));
  assert!(poll_until_blocked(&mut waiting, &queue, 1));

  let event = WatchEvent {
    payload: WatchPayload::Key(b"q".to_vec()),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::BlockingList,
  };
  assert_eq!(queue.on_watch_event(&event).expect("watch wake"), 1);
  assert_eq!(queue.blocked_cnt(), 0);
  let other = WatchEvent {
    kind: WatchKind::Generic,
    ..event
  };
  assert_eq!(queue.on_watch_event(&other).expect("ignored kind"), 0);
}

#[test]
fn stale_binding_wakes_a_blocked_consumer() {
  let (queue, ..) = setup();
  let mut waiting = pin!(queue.blmove(b"src", b"dst", true, false, None));
  assert!(poll_until_blocked(&mut waiting, &queue, 1));

  // A rotation or flush drops the engine from the backend and wakes its
  // waiters. The blocked command must observe the invalidated binding and
  // reopen instead of re-parking where no wake can reach it.
  queue.mark_binding_stale();
  queue.wake_all_blocked();
  assert!(matches!(block_on(waiting), Err(Error::StaleBinding)));
  assert_eq!(queue.blocked_cnt(), 0);
}

#[test]
fn blocked_wake_reuses_the_same_cpu_budget() {
  use std::num::NonZeroU32;

  use anydb_base::{
    Error as BaseError,
    cpu::{CpuClock, CpuMeter},
  };

  struct StepClock;

  thread_local! {
    static TICK: Cell<u64> = const { Cell::new(0) };
  }

  impl CpuClock for StepClock {
    fn thread_ns() -> anydb_base::Result<u64> {
      TICK.with(|tick| {
        let next = tick.get().saturating_add(100_000);
        tick.set(next);
        Ok(next)
      })
    }
  }

  let (queue, ..) = setup();
  let many_keys: Vec<Vec<u8>> = (0..2_000_u32)
    .map(|idx| format!("missing:{idx}").into_bytes())
    .collect();
  let mut meter = CpuMeter::with_clock::<StepClock>(NonZeroU32::new(1));
  let consumer = async {
    meter
      .track(async {
        let gate = [v("gate")];
        queue.blpop(&gate, None).await?;
        queue.blpop(&many_keys, None).await
      })
      .await
  };
  let producer = async {
    yield_once().await;
    queue.rpush(b"gate", &[v("a")]).await.unwrap();
  };
  let (result, ()) = join2(consumer, producer);
  let err = match result {
    Ok(Ok(_)) => panic!("post-wake heavy attempt must exhaust the shared budget"),
    Ok(Err(err)) => err,
    Err(err) => panic!("meter unexpectedly failed before the queue checkpoint: {err:?}"),
  };
  assert!(matches!(err, Error::Base(BaseError::CpuLimit)), "{err:?}");
  assert!(meter.used_ns() >= 1_000_000);
  assert_eq!(queue.blocked_cnt(), 0);
}
