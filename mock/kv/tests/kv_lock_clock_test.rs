mod common;

use core::{
  cell::Cell,
  future::Future,
  mem::forget,
  pin::pin,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use std::{rc::Rc, time::Duration};

use anydb_mock_kv::{
  conformance,
  spi::{MemKvStore, MockKvCluster},
};
use anydb_spi_kv::{
  CdcCursor, CdcOp, CdcSource, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond,
  WriteItem, WriteOp,
};
use anydb_spi_type::DeadlineMs;
use common::{SleepWake, block_on};
use hio_exec::{Executor, sleep, spawn_local, try_now_ms, yield_now};
use hio_trait::{Clock, IoDriver, IoResult};
use hlc_clock::HlcTs;

#[test]
fn kv_conformance_suite_passes() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    conformance::verify_kv_store(&store).await.unwrap();
    conformance::verify_kv_scan_into_reuse(&store)
      .await
      .unwrap();
    conformance::verify_cdc_source(&store).await.unwrap();
    conformance::verify_cdc_source_with_writes(&store)
      .await
      .unwrap();
  }));
}

fn counting_waker(hits: Rc<Cell<usize>>) -> Waker {
  unsafe fn clone_fn(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` originates from `Rc::into_raw` and remains valid while refcount > 0.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    let cloned = Rc::clone(&rc);
    forget(rc);
    RawWaker::new(Rc::into_raw(cloned).cast(), &VTABLE)
  }
  unsafe fn wake_fn(ptr: *const ()) {
    // SAFETY: `wake` consumes one strong `Rc` ownership created by `into_raw`.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    rc.set(rc.get() + 1);
  }
  unsafe fn wake_by_ref_fn(ptr: *const ()) {
    // SAFETY: `wake_by_ref` borrows the existing `Rc` without consuming ownership.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    rc.set(rc.get() + 1);
    forget(rc);
  }
  unsafe fn drop_fn(ptr: *const ()) {
    // SAFETY: `drop` releases the strong `Rc` ownership created by `into_raw`.
    drop(unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) });
  }
  const VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);
  let raw = RawWaker::new(Rc::into_raw(hits).cast(), &VTABLE);
  // SAFETY: `VTABLE` fulfills `RawWaker` refcounting on this single-threaded test core.
  unsafe { Waker::from_raw(raw) }
}

#[test]
fn if36_high_logical_and_physical_key_versions_do_not_overflow() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let fence = store.shard_fence(b"hi").unwrap();

    // Logical ticks 262143, 262144, 262145 at a fixed physical_ms must all be readable via get_versioned.
    store.set_clock(HlcTs::new(500, 262_142));
    store
      .write_batch(
        &[fence],
        &[WriteItem {
          key: b"hi".to_vec(),
          op: WriteOp::Put(vec![1]),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .unwrap();
    let v1 = store
      .get_versioned(b"hi", None, None)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(v1.val, vec![1]);
    assert_eq!(v1.version.get(), HlcTs::new(500, 262_143));

    store
      .write_batch(
        &[fence],
        &[WriteItem {
          key: b"hi".to_vec(),
          op: WriteOp::Put(vec![2]),
          cond: WriteCond::IfVersion(v1.version),
        }],
        None,
      )
      .await
      .unwrap();
    let v2 = store
      .get_versioned(b"hi", None, None)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(v2.val, vec![2]);
    assert_eq!(v2.version.get(), HlcTs::new(500, 262_144));
    assert_ne!(v1.version, v2.version);

    store
      .write_batch(
        &[fence],
        &[WriteItem {
          key: b"hi".to_vec(),
          op: WriteOp::Put(vec![3]),
          cond: WriteCond::IfVersion(v2.version),
        }],
        None,
      )
      .await
      .unwrap();
    let v3 = store
      .get_versioned(b"hi", None, None)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(v3.val, vec![3]);
    assert_eq!(v3.version.get(), HlcTs::new(500, 262_145));

    // Physical millisecond 1 << 46 must also encode losslessly.
    store.set_clock(HlcTs::new(1_u64 << 46, 7));
    store
      .write_batch(
        &[fence],
        &[WriteItem {
          key: b"hi".to_vec(),
          op: WriteOp::Put(vec![4]),
          cond: WriteCond::IfVersion(v3.version),
        }],
        None,
      )
      .await
      .unwrap();
    let v4 = store
      .get_versioned(b"hi", None, None)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(v4.val, vec![4]);
    assert_eq!(v4.version.get(), HlcTs::new(1_u64 << 46, 8));

    // Historical snapshot still observes v1 at 262143.
    let snap_v1 = store
      .get_versioned(b"hi", Some(HlcTs::new(500, 262_143)), None)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(snap_v1, v1);
  }));
}

#[test]
fn if55_txn_source_low_byte_propagates_without_saturation() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let fence = store.shard_fence(b"src").unwrap();
    for (idx, raw) in [0_u64, 1, 15, 0x101].into_iter().enumerate() {
      let mut tx = store.begin(None).await.unwrap();
      tx.set_txn_source(raw);
      tx.put(format!("src/{idx}").into_bytes(), b"v".to_vec())
        .unwrap();
      tx.commit(&[fence], None).await.unwrap();
    }
    let mut rolled_back = store.begin(None).await.unwrap();
    rolled_back.set_txn_source(9);
    rolled_back.put(b"src/rb".to_vec(), b"v".to_vec()).unwrap();
    rolled_back.rollback().await.unwrap();

    let page = store.poll_cdc(CdcCursor::ZERO, 16, None).await.unwrap();
    let got: Vec<(Vec<u8>, u8)> = page
      .event_li
      .into_iter()
      .map(|ev| (ev.key, ev.txn_source))
      .collect();
    assert_eq!(
      got,
      vec![
        (b"src/0".to_vec(), 0),
        (b"src/1".to_vec(), 1),
        (b"src/2".to_vec(), 15),
        (b"src/3".to_vec(), 1),
      ]
    );
  }));
}

#[test]
fn if56_cancel_and_timeout_remove_waiters_and_avoid_stale_wakeups() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let mut holder = store.begin(None).await.unwrap();
    holder
      .lock_keys(&[b"hot"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await
      .unwrap();

    // 1000 independent pending waiters cancelled before unlock -> 0 residue.
    for _ in 0..1000 {
      let mut waiter = store.begin(None).await.unwrap();
      let hits = Rc::new(Cell::new(0_usize));
      {
        let fut = waiter.lock_keys(&[b"hot"], LockMode::Exclusive, LockWaitPolicy::Block, None);
        let mut pinned = pin!(fut);
        let waker = counting_waker(Rc::clone(&hits));
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(pinned.as_mut().poll(&mut cx), Poll::Pending));
      }
      waiter.rollback().await.unwrap();
    }
    assert_eq!(store.active_waiter_cnt(), 0);
    assert_eq!(store.waiter_cnt_on(b"hot"), 0);

    // Timeout path also removes waiter without waiting for unlock.
    let expired_soon = DeadlineMs::new(try_now_ms().unwrap().saturating_add(5));
    let mut timeout_tx = store.begin(None).await.unwrap();
    assert_eq!(
      timeout_tx
        .lock_keys(
          &[b"hot"],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          Some(expired_soon),
        )
        .await,
      Err(KvErr::LockTimeout)
    );
    assert_eq!(store.active_waiter_cnt(), 0);

    // Polling same wait with a new waker replaces the prior waker; cancelling one does not block survivor.
    let mut w1_tx = store.begin(None).await.unwrap();
    let w1_hits_old = Rc::new(Cell::new(0_usize));
    let w1_hits_new = Rc::new(Cell::new(0_usize));
    {
      let fut = w1_tx.lock_keys(&[b"hot"], LockMode::Exclusive, LockWaitPolicy::Block, None);
      let mut pinned = pin!(fut);
      let waker_old = counting_waker(Rc::clone(&w1_hits_old));
      let mut cx_old = Context::from_waker(&waker_old);
      assert!(matches!(pinned.as_mut().poll(&mut cx_old), Poll::Pending));
      let waker_new = counting_waker(Rc::clone(&w1_hits_new));
      let mut cx_new = Context::from_waker(&waker_new);
      assert!(matches!(pinned.as_mut().poll(&mut cx_new), Poll::Pending));
      assert_eq!(store.waiter_cnt_on(b"hot"), 1);
    }
    assert_eq!(store.active_waiter_cnt(), 0);
    w1_tx.rollback().await.unwrap();

    let s_store = store.clone();
    let survivor = spawn_local(async move {
      let mut tx = s_store.begin(None).await.unwrap();
      tx.lock_keys(&[b"hot"], LockMode::Exclusive, LockWaitPolicy::Block, None)
        .await
        .unwrap();
      tx.rollback().await.unwrap();
    });
    sleep(Duration::from_millis(2)).await;
    holder.rollback().await.unwrap();
    survivor.await.unwrap();
    assert_eq!(w1_hits_old.get(), 0);
    assert_eq!(w1_hits_new.get(), 0);
    assert_eq!(store.active_waiter_cnt(), 0);
  }));
}

#[test]
fn if39_missing_runtime_clock_rejects_positive_deadline() {
  let store = MemKvStore::new();
  let fut = store.get(b"k", None, Some(DeadlineMs::new(100)));
  let mut pinned = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(Err(KvErr::Internal(_))) => {}
    other => panic!("expected Internal error without runtime clock, got {other:?}"),
  }
}

struct SimClockDriver {
  now_ns: Cell<u64>,
}

impl SimClockDriver {
  fn new(start_ms: u64) -> Self {
    Self {
      now_ns: Cell::new(start_ms.saturating_mul(1_000_000)),
    }
  }
}

impl Clock for SimClockDriver {
  fn now_ns(&self) -> u64 {
    self.now_ns.get()
  }
}

impl IoDriver for SimClockDriver {
  type Wake = SleepWake;

  fn local_wake(&self) -> Self::Wake {
    SleepWake
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      let step_ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX).max(1);
      self.now_ns.set(self.now_ns.get().saturating_add(step_ns));
    }
    Ok(0)
  }

  fn reclaim_idle(&self) {}
}

#[test]
fn if39_controllable_clock_exact_deadline_boundary() {
  let driver = Rc::new(SimClockDriver::new(100));
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    assert_eq!(try_now_ms(), Ok(100));
    let store = MemKvStore::new();

    let mut holder = store.begin(None).await.unwrap();
    holder
      .lock_keys(
        &[b"sim_k"],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .unwrap();

    // Deadline 120ms (= 100ms + 20ms). Unlock at 119ms must succeed.
    let deadline = DeadlineMs::new(try_now_ms().unwrap().saturating_add(20));
    assert_eq!(deadline, DeadlineMs::new(120));

    let s1 = store.clone();
    let ok_wait = spawn_local(async move {
      let mut waiter = s1.begin(None).await.unwrap();
      let res = waiter
        .lock_keys(
          &[b"sim_k"],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          Some(deadline),
        )
        .await;
      waiter.rollback().await.unwrap();
      res
    });

    // Advance 15ms -> 115ms: waiter is still pending.
    yield_now().await;
    sleep(Duration::from_millis(15)).await;
    assert_eq!(try_now_ms(), Ok(115));
    assert_eq!(store.waiter_cnt_on(b"sim_k"), 1);

    // Advance to 119ms and unlock -> waiter acquires lock cleanly before 120ms deadline.
    sleep(Duration::from_millis(4)).await;
    assert_eq!(try_now_ms(), Ok(119));
    holder.rollback().await.unwrap();
    assert_eq!(ok_wait.await.unwrap(), Ok(()));
    assert_eq!(store.active_waiter_cnt(), 0);

    // Exact boundary at 120ms: start fresh waiter with deadline 140ms (120 + 20ms) and do not unlock.
    sleep(Duration::from_millis(1)).await;
    assert_eq!(try_now_ms(), Ok(120));
    let mut holder2 = store.begin(None).await.unwrap();
    holder2
      .lock_keys(
        &[b"sim_k2"],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .unwrap();
    let deadline2 = DeadlineMs::new(try_now_ms().unwrap().saturating_add(20));
    let mut tx_to = store.begin(None).await.unwrap();
    assert_eq!(
      tx_to
        .lock_keys(
          &[b"sim_k2"],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          Some(deadline2),
        )
        .await,
      Err(KvErr::LockTimeout)
    );
    assert!(try_now_ms().unwrap() >= 140);
    assert_eq!(store.waiter_cnt_on(b"sim_k2"), 0);
    tx_to.rollback().await.unwrap();
    holder2.rollback().await.unwrap();
  }));
}

#[test]
fn rv13_04_scoped_cdc_skips_other_keyspace_history_without_quadratic_rescan() {
  block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let noisy = cluster.scoped_by_name("noisy_ks").unwrap();
    let target = cluster.scoped_by_name("target_ks").unwrap();
    let noisy_fence = noisy.shard_fence(b"n").unwrap();
    let target_fence = target.shard_fence(b"t").unwrap();

    // Seed 20_000 events across noisy keyspace in chunks.
    for batch_idx in 0..20_u32 {
      let items: Vec<WriteItem> = (0..1_000_u32)
        .map(|i| WriteItem {
          key: format!("n/{batch_idx:02}/{i:04}").into_bytes(),
          op: WriteOp::Put(vec![1]),
          cond: WriteCond::None,
        })
        .collect();
      noisy
        .write_batch(&[noisy_fence], &items, None)
        .await
        .unwrap();
    }

    // Emit 3 target events separated by trailing noisy events.
    target
      .write_batch(
        &[target_fence],
        &[
          WriteItem {
            key: b"t/1".to_vec(),
            op: WriteOp::Put(b"v1".to_vec()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: b"t/2".to_vec(),
            op: WriteOp::Put(b"v2".to_vec()),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await
      .unwrap();
    noisy
      .write_batch(
        &[noisy_fence],
        &[WriteItem {
          key: b"n/tail".to_vec(),
          op: WriteOp::Put(vec![2]),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .unwrap();
    target
      .write_batch(
        &[target_fence],
        &[WriteItem {
          key: b"t/3".to_vec(),
          op: WriteOp::Delete,
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .unwrap();

    // First poll across 20k noisy events returns only target's first 2 events with `has_more = true`.
    let page1 = target.poll_cdc(CdcCursor::ZERO, 2, None).await.unwrap();
    assert!(page1.has_more);
    assert_eq!(page1.event_li.len(), 2);
    assert_eq!(page1.event_li[0].key, b"t/1");
    assert_eq!(page1.event_li[1].key, b"t/2");

    // Second poll resumes from `page1.next_cursor` and yields `t/3` with `has_more = false`.
    let page2 = target.poll_cdc(page1.next_cursor, 2, None).await.unwrap();
    assert!(!page2.has_more);
    assert_eq!(page2.event_li.len(), 1);
    assert_eq!(page2.event_li[0].key, b"t/3");
    assert_eq!(page2.event_li[0].op, CdcOp::Delete);

    // Polling noisy tail from `page2.next_cursor` finds no further events and preserves cursor.
    let empty_page = target.poll_cdc(page2.next_cursor, 8, None).await.unwrap();
    assert!(!empty_page.has_more);
    assert!(empty_page.event_li.is_empty());
    assert_eq!(empty_page.next_cursor, page2.next_cursor);
  }));
}
