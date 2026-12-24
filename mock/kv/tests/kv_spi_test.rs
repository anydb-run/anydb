use core::{
  cell::Cell,
  future::Future,
  mem::{forget, size_of},
  pin::pin,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use std::{rc::Rc, thread, time::Duration};

use anydb_mock_kv::{
  conformance,
  spi::{MemKvStore, MockKvCluster},
};
use anydb_spi_kv::{
  CdcCursor, CdcOp, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ScanStop, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId};
use hio_exec::{Executor, sleep, spawn_local, try_now_ms, yield_now};
use hio_trait::{Clock, CoreId, IoDriver, IoResult, RemoteWake};
use hlc_clock::{HlcClock, HlcErr, HlcTs, MockWallClock};

#[derive(Clone)]
struct SleepWake;

impl RemoteWake for SleepWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

struct SleepDriver;

impl IoDriver for SleepDriver {
  type Wake = SleepWake;

  fn local_wake(&self) -> Self::Wake {
    SleepWake
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      thread::sleep(dur);
    }
    Ok(0)
  }

  fn reclaim_idle(&self) {}
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let exec = Executor::new(Rc::new(SleepDriver));
  exec.block_on(fut)
}

#[test]
fn kv_err_size_and_hlc_ordering() {
  assert!(size_of::<KvErr>() <= 96);

  let mut ts = HlcTs::new(100, 0);
  let t1 = ts.tick(100).unwrap();
  let t2 = ts.tick(90).unwrap();
  let t3 = ts.merge(HlcTs::new(120, 5), 110).unwrap();
  assert!(t1 < t2);
  assert_eq!(t1, HlcTs::new(100, 1));
  assert_eq!(t2, HlcTs::new(100, 2));
  assert_eq!(t3, HlcTs::new(120, 6));
  assert!(t2 < t3);
  assert_eq!(
    ts.merge(HlcTs::new(130, u32::MAX), 110),
    Err(HlcErr::LogicalOverflow { physical_ms: 130 })
  );
  assert_eq!(ts, t3);

  let mut overflow = HlcTs::new(100, u32::MAX);
  assert_eq!(
    overflow.tick(100),
    Err(HlcErr::LogicalOverflow { physical_ms: 100 })
  );
  assert_eq!(overflow, HlcTs::new(100, u32::MAX));
  assert_eq!(overflow.tick(101), Ok(HlcTs::new(101, 0)));
}

#[test]
fn hlc_recovery_respects_drift_bound() {
  let clock = HlcClock::new(MockWallClock::new(100), 10).unwrap();
  let restored = HlcTs::new(110, 7);
  let next = clock.observe(restored).unwrap();
  assert_eq!(next, HlcTs::new(110, 8));
  assert_eq!(
    clock.observe(HlcTs::new(111, 0)),
    Err(HlcErr::ClockDriftExceeded {
      remote_ms: 111,
      local_ms: 100,
      max_drift_ms: 10,
    })
  );
  assert_eq!(clock.last(), next);
  assert!(clock.now().unwrap() > next);
}

#[test]
fn point_batch_scan_and_snapshot_isolation() {
  block_on(async {
    let store = MemKvStore::new().with_max_key_len(16);
    let fence = store.shard_fence(b"a1").unwrap();

    // Seed initial keys via write_batch.
    let ts1 = store
      .write_batch(
        &[fence],
        &[
          WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"v1".to_vec()),
            cond: WriteCond::IfAbsent,
          },
          WriteItem {
            key: b"a2".to_vec(),
            op: WriteOp::Put(b"v2".to_vec()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: b"a3".to_vec(),
            op: WriteOp::Put(b"v3".to_vec()),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await
      .unwrap();

    // Point and batch reads.
    assert_eq!(
      store.get(b"a1", None, None).await.unwrap(),
      Some(b"v1".to_vec())
    );
    assert_eq!(
      store
        .batch_get(
          &[b"a1".as_slice(), b"missing".as_slice(), b"a3".as_slice()],
          None,
          None
        )
        .await
        .unwrap(),
      vec![Some(b"v1".to_vec()), None, Some(b"v3".to_vec())]
    );

    // Forward and reverse bounded scans.
    let fwd = store
      .scan(&KeyRange::forward(b"a1", b"a9", 2), None, None)
      .await
      .unwrap();
    assert_eq!(
      fwd,
      vec![
        KvPair {
          key: b"a1".to_vec(),
          val: b"v1".to_vec()
        },
        KvPair {
          key: b"a2".to_vec(),
          val: b"v2".to_vec()
        },
      ]
    );
    let rev = store
      .scan(&KeyRange::reverse(b"a1", b"a9", 2), None, None)
      .await
      .unwrap();
    assert_eq!(
      rev,
      vec![
        KvPair {
          key: b"a3".to_vec(),
          val: b"v3".to_vec()
        },
        KvPair {
          key: b"a2".to_vec(),
          val: b"v2".to_vec()
        },
      ]
    );

    // Invalid range and oversized key errors.
    assert_eq!(
      store
        .scan(&KeyRange::forward(b"z", b"a", 10), None, None)
        .await,
      Err(KvErr::InvalidRange)
    );
    assert_eq!(
      store
        .write_batch(
          &[fence],
          &[WriteItem {
            key: vec![b'x'; 32],
            op: WriteOp::Put(b"v".to_vec()),
            cond: WriteCond::None,
          }],
          None
        )
        .await,
      Err(KvErr::KeyTooLarge)
    );

    // Snapshot isolation across concurrent transactions + conflict detection.
    let mut tx_old = store.begin(None).await.unwrap();
    let mut tx_new = store.begin(None).await.unwrap();
    tx_new.put(b"a1".to_vec(), b"v1-new".to_vec()).unwrap();
    let res_new = tx_new.commit(&[fence], None).await.unwrap();
    assert!(res_new.commit_ts > ts1);

    // tx_old still observes the old snapshot.
    assert_eq!(tx_old.get(b"a1", None).await.unwrap(), Some(b"v1".to_vec()));
    // Read-your-own-writes inside tx_old scan.
    tx_old.put(b"a4".to_vec(), b"v4".to_vec()).unwrap();
    let own = tx_old
      .scan(&KeyRange::forward(b"a3", b"a9", 5), None)
      .await
      .unwrap();
    assert_eq!(own.len(), 2);
    assert_eq!(own[1].key, b"a4");
    // Writing the same key touched by tx_new triggers KvErr::Conflict.
    tx_old.put(b"a1".to_vec(), b"v1-stale".to_vec()).unwrap();
    assert_eq!(tx_old.commit(&[fence], None).await, Err(KvErr::Conflict));

    // Historical snapshot read at ts1 sees original value.
    assert_eq!(
      store.get(b"a1", Some(ts1), None).await.unwrap(),
      Some(b"v1".to_vec())
    );
  });
}

#[test]
fn conditional_fence_2pc_deadline_cdc_and_usage() {
  block_on(async {
    let store = MemKvStore::new();
    store.set_epoch(8);
    store.set_owner(NodeId::new(2));

    let fence = store.shard_fence(b"a1").unwrap();
    assert_eq!(fence.epoch, Epoch::new(8));
    assert_eq!(fence.owner, NodeId::new(2));

    // Stale (7) and future (9) epochs must both be rejected under exact match, with expected=8.
    assert_eq!(
      store
        .write_batch(
          &[ShardFence::new(fence.shard, fence.owner, Epoch::new(7))],
          &[WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"1".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await,
      Err(KvErr::StaleEpoch {
        expected: Epoch::new(8),
        actual: Epoch::new(7),
      })
    );
    assert_eq!(
      store
        .write_batch(
          &[ShardFence::new(fence.shard, fence.owner, Epoch::new(9))],
          &[WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"1".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await,
      Err(KvErr::StaleEpoch {
        expected: Epoch::new(8),
        actual: Epoch::new(9),
      })
    );
    assert_eq!(
      store
        .write_batch(
          &[ShardFence::new(fence.shard, NodeId::new(3), Epoch::new(8))],
          &[WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"1".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await,
      Err(KvErr::NotOwner {
        expected: NodeId::new(2),
        actual: NodeId::new(3),
      })
    );

    // Atomic multi-key transaction visibility under authoritative shard fence.
    let s1_row = [b"s\x08tenant-1".as_slice(), b"r1"].concat();
    let s1_idx = [b"s\x08tenant-1".as_slice(), b"i1"].concat();
    let s2_row = [b"s\x08tenant-2".as_slice(), b"r1"].concat();

    let mut tx_coloc = store.begin(None).await.unwrap();
    tx_coloc.put(s1_row.clone(), b"rv1".to_vec()).unwrap();
    tx_coloc.put(s1_idx, b"iv1".to_vec()).unwrap();
    let res_coloc = tx_coloc.commit(&[fence], None).await.unwrap();
    assert_eq!(
      store.get(&s1_row, None, None).await.unwrap(),
      Some(b"rv1".to_vec())
    );

    let mut tx_cross_coloc = store.begin(None).await.unwrap();
    tx_cross_coloc.put(s1_row.clone(), b"rv2".to_vec()).unwrap();
    tx_cross_coloc.put(s2_row.clone(), b"rv3".to_vec()).unwrap();
    let res_cross_coloc = tx_cross_coloc.commit(&[fence], None).await.unwrap();
    assert!(res_cross_coloc.commit_ts > res_coloc.commit_ts);
    assert_eq!(
      store.get(&s2_row, None, None).await.unwrap(),
      Some(b"rv3".to_vec())
    );

    let mut tx = store.begin(None).await.unwrap();
    tx.put(b"a1".to_vec(), b"1".to_vec()).unwrap();
    tx.put(b"b1".to_vec(), b"2".to_vec()).unwrap();
    let res = tx.commit(&[fence], None).await.unwrap();
    assert!(res.commit_ts > res_cross_coloc.commit_ts);

    // IfAbsent rejects duplicate key even when second write in same txn is unconditional.
    assert_eq!(
      store
        .write_batch(
          &[fence],
          &[WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"dup".to_vec()),
            cond: WriteCond::IfAbsent,
          }],
          None
        )
        .await,
      Err(KvErr::AlreadyExists)
    );

    // KeyVersion conditional write & ABA safety with actual writes.
    let ver1 = store.get_versioned(b"a1", None, None).await.unwrap().unwrap();
    assert_eq!(ver1.val, b"1");
    store
      .write_batch(
        &[fence],
        &[WriteItem {
          key: b"a1".to_vec(),
          op: WriteOp::Put(b"2".to_vec()),
          cond: WriteCond::IfVersion(ver1.version),
        }],
        None,
      )
      .await
      .unwrap();
    let ver2 = store.get_versioned(b"a1", None, None).await.unwrap().unwrap();
    assert_eq!(ver2.val, b"2");
    assert_ne!(ver1.version, ver2.version);
    assert_eq!(
      store
        .write_batch(
          &[fence],
          &[WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"bad".to_vec()),
            cond: WriteCond::IfVersion(ver1.version),
          }],
          None,
        )
        .await,
      Err(KvErr::VersionMismatch)
    );

    // Delete emits tombstone CDC event.
    let mut tx_del = store.begin(None).await.unwrap();
    tx_del.delete(b"b1".to_vec()).unwrap();
    let del_res = tx_del.commit(&[fence], None).await.unwrap();

    // Expired explicit deadline returns LockTimeout.
    assert_eq!(
      store.get(b"a1", None, Some(DeadlineMs::new(0))).await,
      Err(KvErr::LockTimeout)
    );

    // Poll CDC events ordered after CdcCursor::ZERO.
    let page = store.poll_cdc(CdcCursor::ZERO, 32, None).await.unwrap();
    assert_eq!(page.event_li.len(), 8);
    let last = page.event_li.last().unwrap();
    assert_eq!(last.commit_ts, del_res.commit_ts);
    assert_eq!(last.op, CdcOp::Delete);
    assert_eq!(last.key, b"b1");
    assert_eq!(last.val, None);
  });
}

#[test]
fn if_present_delete_range_and_lock_lifecycle() {
  block_on(async {
    let store = MemKvStore::new();
    let fence = store.shard_fence(b"missing").unwrap();

    // IfPresent fails on missing key, succeeds once present.
    assert_eq!(
      store
        .write_batch(
          &[fence],
          &[WriteItem {
            key: b"missing".to_vec(),
            op: WriteOp::Put(b"v".to_vec()),
            cond: WriteCond::IfPresent,
          }],
          None,
        )
        .await,
      Err(KvErr::KeyNotFound)
    );
    store
      .write_batch(
        &[fence],
        &[
          WriteItem {
            key: b"r:1".to_vec(),
            op: WriteOp::Put(b"v1".to_vec()),
            cond: WriteCond::IfAbsent,
          },
          WriteItem {
            key: b"r:2".to_vec(),
            op: WriteOp::Put(b"v2".to_vec()),
            cond: WriteCond::IfAbsent,
          },
          WriteItem {
            key: b"r:3".to_vec(),
            op: WriteOp::Put(b"v3".to_vec()),
            cond: WriteCond::IfAbsent,
          },
          WriteItem {
            key: b"z:1".to_vec(),
            op: WriteOp::Put(b"vz".to_vec()),
            cond: WriteCond::IfAbsent,
          },
        ],
        None,
      )
      .await
      .unwrap();

    let mut tx_up = store.begin(None).await.unwrap();
    tx_up
      .put_cond(b"r:1".to_vec(), b"v1-up".to_vec(), WriteCond::IfPresent)
      .unwrap();
    tx_up
      .delete_cond(b"r:3".to_vec(), WriteCond::IfPresent)
      .unwrap();
    tx_up.commit(&[fence], None).await.unwrap();
    assert_eq!(
      store.get(b"r:1", None, None).await.unwrap(),
      Some(b"v1-up".to_vec())
    );
    assert_eq!(store.get(b"r:3", None, None).await.unwrap(), None);

    // Shared locks coexist; exclusive lock and writes conflict.
    let mut tx_s1 = store.begin(None).await.unwrap();
    let mut tx_s2 = store.begin(None).await.unwrap();
    tx_s1
      .lock_keys(&[b"r:1"], LockMode::Shared, LockWaitPolicy::NoWait, None)
      .await
      .unwrap();
    tx_s2
      .lock_keys(&[b"r:1"], LockMode::Shared, LockWaitPolicy::NoWait, None)
      .await
      .unwrap();
    assert_eq!(
      tx_s1
        .lock_keys(&[b"r:1"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
        .await,
      Err(KvErr::KeyLocked)
    );
    assert_eq!(
      store
        .write_batch(
          &[fence],
          &[WriteItem {
            key: b"r:1".to_vec(),
            op: WriteOp::Put(b"x".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await,
      Err(KvErr::KeyLocked)
    );
    tx_s2.unlock_keys(&[b"r:1"]).await.unwrap();

    // Savepoint downgrade simulation: upgrade to exclusive, then unlock + re-acquire shared.
    tx_s1
      .lock_keys(&[b"r:1"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await
      .unwrap();
    assert_eq!(
      tx_s2
        .lock_keys(&[b"r:1"], LockMode::Shared, LockWaitPolicy::NoWait, None)
        .await,
      Err(KvErr::KeyLocked)
    );
    tx_s1.unlock_keys(&[b"r:1"]).await.unwrap();
    tx_s1
      .lock_keys(&[b"r:1"], LockMode::Shared, LockWaitPolicy::NoWait, None)
      .await
      .unwrap();
    tx_s2
      .lock_keys(&[b"r:1"], LockMode::Shared, LockWaitPolicy::NoWait, None)
      .await
      .unwrap();

    // Block policy times out when lock stays held.
    let short_dl = DeadlineMs::new(try_now_ms().unwrap_or(0).saturating_add(5));
    assert_eq!(
      tx_s2
        .lock_keys(
          &[b"r:1"],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          Some(short_dl),
        )
        .await,
      Err(KvErr::LockTimeout)
    );

    // Range delete rejects locked range, succeeds once released.
    assert_eq!(
      store.delete_range(&[fence], b"r:", b"s", None).await,
      Err(KvErr::KeyLocked)
    );
    tx_s1.rollback().await.unwrap();
    tx_s2.rollback().await.unwrap();
    assert_eq!(store.active_lock_cnt(), 0);

    let removed = store.delete_range(&[fence], b"r:", b"s", None).await.unwrap();
    assert_eq!(removed, 2);
    assert_eq!(
      store.delete_range(&[fence], b"r:", b"s", None).await.unwrap(),
      0
    );
    assert_eq!(
      store.get(b"z:1", None, None).await.unwrap(),
      Some(b"vz".to_vec())
    );
  });
}

#[test]
fn block_wait_unblocks_and_mock_kv_cluster_isolates_keyspaces() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let sys = cluster.scoped_by_name("demo_sys").unwrap();
    let pg = cluster.scoped_by_name("demo_pg").unwrap();
    let sys_fence = sys.shard_fence(b"k1").unwrap();
    let pg_fence = pg.shard_fence(b"k1").unwrap();

    // Same logical key across two keyspaces stays isolated.
    sys
      .write_batch(
        &[sys_fence],
        &[WriteItem {
          key: b"k1".to_vec(),
          op: WriteOp::Put(b"sys-val".to_vec()),
          cond: WriteCond::IfAbsent,
        }],
        None,
      )
      .await
      .unwrap();
    pg.write_batch(
      &[pg_fence],
      &[WriteItem {
        key: b"k1".to_vec(),
        op: WriteOp::Put(b"pg-val".to_vec()),
        cond: WriteCond::IfAbsent,
      }],
      None,
    )
    .await
    .unwrap();

    assert_eq!(
      sys.get(b"k1", None, None).await.unwrap(),
      Some(b"sys-val".to_vec())
    );
    assert_eq!(
      pg.get(b"k1", None, None).await.unwrap(),
      Some(b"pg-val".to_vec())
    );
    assert_eq!(pg.delete_range(&[pg_fence], b"", b"", None).await.unwrap(), 1);
    assert_eq!(pg.get(b"k1", None, None).await.unwrap(), None);
    assert_eq!(
      sys.get(b"k1", None, None).await.unwrap(),
      Some(b"sys-val".to_vec())
    );

    let pg_cdc = pg.poll_cdc(CdcCursor::ZERO, 10, None).await.unwrap();
    assert_eq!(pg_cdc.event_li.len(), 2);
    assert_eq!(pg_cdc.event_li[0].key, b"k1");
    assert_eq!(pg_cdc.event_li[1].op, CdcOp::Delete);

    // Concurrent Block waiter succeeds once holder unlocks.
    let mut holder = sys.begin(None).await.unwrap();
    holder
      .lock_keys(&[b"k1"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await
      .unwrap();
    let sys_waiter = sys.clone();
    let long_dl = DeadlineMs::new(try_now_ms().unwrap_or(0).saturating_add(1_000));
    let waiter_task = spawn_local(async move {
      let mut waiter = sys_waiter.begin(None).await.unwrap();
      waiter
        .lock_keys(
          &[b"k1"],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          Some(long_dl),
        )
        .await
        .unwrap();
      waiter.commit(&[sys_fence], None).await.unwrap();
    });
    sleep(Duration::from_millis(5)).await;
    holder.rollback().await.unwrap();
    waiter_task.await.unwrap();
  });
}

#[test]
fn scan_into_reuses_kv_batch_without_growth_after_warmup() {
  block_on(async {
    let store = MemKvStore::new();
    let fence = store.shard_fence(b"k/00").unwrap();
    let item_li: Vec<WriteItem> = (0..16_u8)
      .map(|i| WriteItem {
        key: format!("k/{i:02}").into_bytes(),
        op: WriteOp::Put(format!("v/{i:02}").into_bytes()),
        cond: WriteCond::None,
      })
      .collect();
    store.write_batch(&[fence], &item_li, None).await.unwrap();

    let mut batch = KvBatch::new();
    let range = KeyRange::forward(b"k/".to_vec(), b"k0".to_vec(), 8);
    let status = store.scan_into(&range, None, &mut batch, None).await.unwrap();
    assert_eq!(status, ScanStatus::More(ScanStop::Limit));
    assert_eq!(batch.len(), 8);
    let cap_arena = batch.arena_capacity();
    let cap_entry = batch.entry_capacity();

    for _ in 0..8 {
      batch.clear();
      let status_again = store.scan_into(&range, None, &mut batch, None).await.unwrap();
      assert_eq!(status_again, ScanStatus::More(ScanStop::Limit));
      assert_eq!(batch.len(), 8);
      assert_eq!(batch.arena_capacity(), cap_arena);
      assert_eq!(batch.entry_capacity(), cap_entry);
    }

    let first = batch.iter().next().unwrap();
    assert_eq!(first, (b"k/00".as_slice(), b"v/00".as_slice()));

    // Reverse pagination across BatchFull boundary must emit all 16 items without drops.
    let mut rev_batch = KvBatch::with_max_byte(24);
    let mut cursor_end = b"k0".to_vec();
    let mut seen = Vec::new();
    loop {
      let s = store
        .scan_into(
          &KeyRange::reverse(b"k/".to_vec(), cursor_end.clone(), 16),
          None,
          &mut rev_batch,
          None,
        )
        .await
        .unwrap();
      for (k, _) in rev_batch.iter() {
        seen.push(k.to_vec());
        cursor_end = k.to_vec();
      }
      if s == ScanStatus::Exhausted {
        break;
      }
    }
    let expected: Vec<Vec<u8>> = (0..16_u8).rev().map(|i| format!("k/{i:02}").into_bytes()).collect();
    assert_eq!(seen, expected);
  });
}

#[test]
fn kv_conformance_suite_passes() {
  block_on(async {
    let store = MemKvStore::new();
    conformance::verify_kv_store(&store).await.unwrap();
    conformance::verify_kv_scan_into_reuse(&store)
      .await
      .unwrap();
    conformance::verify_cdc_source(&store).await.unwrap();
    conformance::verify_cdc_source_with_writes(&store)
      .await
      .unwrap();
  });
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
  const VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);
  let raw = RawWaker::new(Rc::into_raw(hits).cast(), &VTABLE);
  // SAFETY: `VTABLE` fulfills `RawWaker` refcounting on this single-threaded test core.
  unsafe { Waker::from_raw(raw) }
}

#[test]
fn if36_high_logical_and_physical_key_versions_do_not_overflow() {
  block_on(async {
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
    let v1 = store.get_versioned(b"hi", None, None).await.unwrap().unwrap();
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
    let v2 = store.get_versioned(b"hi", None, None).await.unwrap().unwrap();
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
    let v3 = store.get_versioned(b"hi", None, None).await.unwrap().unwrap();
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
    let v4 = store.get_versioned(b"hi", None, None).await.unwrap().unwrap();
    assert_eq!(v4.val, vec![4]);
    assert_eq!(v4.version.get(), HlcTs::new(1_u64 << 46, 8));

    // Historical snapshot still observes v1 at 262143.
    let snap_v1 = store
      .get_versioned(b"hi", Some(HlcTs::new(500, 262_143)), None)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(snap_v1, v1);
  });
}

#[test]
fn if55_txn_source_low_byte_propagates_without_saturation() {
  block_on(async {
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
  });
}

#[test]
fn if56_cancel_and_timeout_remove_waiters_and_avoid_stale_wakeups() {
  block_on(async {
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
  });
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
  exec.block_on(async move {
    assert_eq!(try_now_ms(), Ok(100));
    let store = MemKvStore::new();

    let mut holder = store.begin(None).await.unwrap();
    holder
      .lock_keys(&[b"sim_k"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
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
      .lock_keys(&[b"sim_k2"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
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
  });
}
