use std::{future::Future, mem::size_of, rc::Rc, thread, time::Duration};

use anydb_mock_kv::{
  conformance,
  spi::{MemKvStore, MockKvCluster},
};
use anydb_spi_kv::{
  CdcCursor, CdcOp, CdcSource, CommitMode, KeyRange, KeyVersion, KvBatch, KvErr, KvPair, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ScanStop, ShardFence, TenantUsage, UsageSink,
  WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, TenantId};
use hio_exec::{Executor, sleep, spawn_local, try_now_ms};
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};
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

    // Seed initial keys via write_batch.
    let ts1 = store
      .write_batch(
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
    let res_new = tx_new.commit(None).await.unwrap();
    assert_eq!(res_new.mode, CommitMode::SingleShard);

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
    assert_eq!(tx_old.commit(None).await, Err(KvErr::Conflict));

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
        .write_batch_fenced(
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
        .write_batch_fenced(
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
        .write_batch_fenced(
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

    // Cross-shard 2PC detection vs colocated SingleShard (even when keys share leading b's').
    let s1_row = [b"s\x08tenant-1".as_slice(), b"r1"].concat();
    let s1_idx = [b"s\x08tenant-1".as_slice(), b"i1"].concat();
    let s2_row = [b"s\x08tenant-2".as_slice(), b"r1"].concat();

    let mut tx_coloc = store.begin(None).await.unwrap();
    tx_coloc.put(s1_row.clone(), b"rv1".to_vec()).unwrap();
    tx_coloc.put(s1_idx, b"iv1".to_vec()).unwrap();
    let res_coloc = tx_coloc.commit_fenced(&[fence], None).await.unwrap();
    assert_eq!(res_coloc.mode, CommitMode::SingleShard);

    let mut tx_cross_coloc = store.begin(None).await.unwrap();
    tx_cross_coloc.put(s1_row, b"rv2".to_vec()).unwrap();
    tx_cross_coloc.put(s2_row, b"rv3".to_vec()).unwrap();
    let res_cross_coloc = tx_cross_coloc.commit_fenced(&[fence], None).await.unwrap();
    assert_eq!(res_cross_coloc.mode, CommitMode::CrossShard2pc);

    let mut tx = store.begin(None).await.unwrap();
    tx.put(b"a1".to_vec(), b"1".to_vec()).unwrap();
    tx.put(b"b1".to_vec(), b"2".to_vec()).unwrap();
    let res = tx.commit_fenced(&[fence], None).await.unwrap();
    assert_eq!(res.mode, CommitMode::CrossShard2pc);

    // IfAbsent rejects duplicate key even when second write in same txn is unconditional.
    assert_eq!(
      store
        .write_batch(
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

    // KeyVersion conditional write & ABA safety.
    let ver = store.get_versioned(b"a1", None, None).await.unwrap().unwrap();
    assert_eq!(ver.val, b"1");
    let bad_ver = KeyVersion::new(ver.version.get().saturating_add(9));
    assert_eq!(
      store
        .write_batch(
          &[WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"bad".to_vec()),
            cond: WriteCond::IfVersion(bad_ver),
          }],
          None,
        )
        .await,
      Err(KvErr::VersionMismatch)
    );
    store
      .write_batch(
        &[WriteItem {
          key: b"a1".to_vec(),
          op: WriteOp::Put(b"2".to_vec()),
          cond: WriteCond::IfVersion(ver.version),
        }],
        None,
      )
      .await
      .unwrap();

    // Delete emits tombstone CDC event.
    let mut tx_del = store.begin(None).await.unwrap();
    tx_del.delete(b"b1".to_vec()).unwrap();
    let del_res = tx_del.commit(None).await.unwrap();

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

    // Usage reporting.
    let sample = TenantUsage {
      tenant_id: TenantId::new(42).unwrap(),
      read_byte: 1024,
      write_byte: 256,
      op_count: 7,
    };
    store.report_usage(sample, None).await.unwrap();
    assert_eq!(store.usage_log(), vec![sample]);
  });
}

#[test]
fn if_present_delete_range_and_lock_lifecycle() {
  block_on(async {
    let store = MemKvStore::new();

    // IfPresent fails on missing key, succeeds once present.
    assert_eq!(
      store
        .write_batch(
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
    tx_up.commit(None).await.unwrap();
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
      store.delete_range(b"r:", b"s", None).await,
      Err(KvErr::KeyLocked)
    );
    tx_s1.rollback().await.unwrap();
    tx_s2.rollback().await.unwrap();
    assert_eq!(store.active_lock_cnt(), 0);

    let removed = store.delete_range(b"r:", b"s", None).await.unwrap();
    assert_eq!(removed, 2);
    assert_eq!(store.delete_range(b"r:", b"s", None).await.unwrap(), 0);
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

    // Same logical key across two keyspaces stays isolated.
    sys
      .write_batch(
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
    assert_eq!(pg.delete_range(b"", b"", None).await.unwrap(), 1);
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
      waiter.commit(None).await.unwrap();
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
    let item_li: Vec<WriteItem> = (0..16_u8)
      .map(|i| WriteItem {
        key: format!("k/{i:02}").into_bytes(),
        op: WriteOp::Put(format!("v/{i:02}").into_bytes()),
        cond: WriteCond::None,
      })
      .collect();
    store.write_batch(&item_li, None).await.unwrap();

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
