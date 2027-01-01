#[path = "support/t06_cdc.rs"]
mod t06_cdc;
#[path = "support/t06_env.rs"]
mod t06_env;
#[path = "support/t06_pause.rs"]
mod t06_pause;

use core::{
  cell::RefCell,
  pin::Pin,
  slice::from_ref,
  task::{Context, Poll, Waker},
};
use std::{fs, rc::Rc, time::Duration};

use anydb_kv_format::WalOp;
use anydb_kv_txn::{CommitUsageMeter, NamespaceUsageDelta, encode_mvcc_key, encode_mvcc_val_owned};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcSource, KvErr, KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use hio::{spawn_local, time::timeout};
use hio_exec::yield_now;
use t06_cdc::drain_all;
use t06_env::{collect_fences, next_dir, open_store};
use t06_pause::PauseWalObj;

const BUDGET: Duration = Duration::from_secs(2);

#[hio::test]
async fn t06_same_ts_merge_cache_and_wal_cache_invalidate_on_watermark_advance() {
  use hlc_clock::HlcTs;

  let dir = next_dir("cache_inv");
  let obj = MemObjStore::new();
  let store = open_store(&dir, 4, 1, obj, 60_000).await;
  let fences = collect_fences(&store, 4);

  // Batch 1 at ts1 (seq 1 per shard).
  let ts1 = store
    .write_batch(
      &fences,
      &(0..8_u32)
        .map(|i| WriteItem {
          key: format!("b1:{i:02}").into_bytes(),
          op: WriteOp::Put(vec![1]),
          cond: WriteCond::None,
        })
        .collect::<Vec<_>>(),
      None,
    )
    .await
    .unwrap();

  // Batch 2 at same commit_ts ts2 across all 4 shards (40 keys, seq 2 per shard).
  let ts2 = store
    .write_batch(
      &fences,
      &(0..40_u32)
        .map(|i| WriteItem {
          key: format!("b2:{i:02}").into_bytes(),
          op: WriteOp::Put(vec![2]),
          cond: WriteCond::None,
        })
        .collect::<Vec<_>>(),
      None,
    )
    .await
    .unwrap();
  assert!(ts2 > ts1);

  // Batch 3 at ts3 (seq 3 per shard).
  let ts3 = store
    .write_batch(
      &fences,
      &(0..8_u32)
        .map(|i| WriteItem {
          key: format!("b3:{i:02}").into_bytes(),
          op: WriteOp::Put(vec![3]),
          cond: WriteCond::None,
        })
        .collect::<Vec<_>>(),
      None,
    )
    .await
    .unwrap();
  assert!(ts3 > ts2);

  // Paginate into the middle of ts2 (populating both ShardWalCdcCache and SameTsMergeCache).
  let p1 = store.poll_cdc(CdcCursor::ZERO, 10, None).await.unwrap();
  assert_eq!(p1.event_li.len(), 10);
  assert!(p1.has_more);
  assert_eq!(p1.next_cursor.commit_ts, ts2);

  let p2 = store.poll_cdc(p1.next_cursor, 7, None).await.unwrap();
  assert_eq!(p2.event_li.len(), 7);
  assert!(p2.has_more);
  assert_eq!(p2.next_cursor.commit_ts, ts2);
  let mid_ts2_cursor = p2.next_cursor;

  // Advance watermark on shard 0 to the WAL record for ts2: deletes ts1 while retaining ts2.
  let s0 = store.shard(0).unwrap();
  let meta1 = s0.list_wal_window_meta().await.unwrap();
  let mut s0_wm = None;
  for (first_seq, key) in meta1.sealed_seg_li.iter() {
    if let Some(seg) = s0.read_wal_segment(*first_seq, key).await.unwrap()
      && let Some(seq) = seg
        .iter()
        .find(|r| {
          r.op_li()
            .iter()
            .any(|op| op.key.windows(3).any(|w| w == b"b2:"))
        })
        .map(|r| r.seq)
    {
      s0_wm = Some(seq);
      break;
    }
  }
  let s0_wm = s0_wm.expect("wal seq for b2");
  assert!(s0_wm >= 3);
  assert!(s0.truncate_wal_before(s0_wm).await.unwrap() >= 2);

  // Expired cursors at ZERO and ts1 must error repeatedly without advancing (ShardWalCdcCache invalidated).
  for _ in 0..3 {
    for cur in [CdcCursor::ZERO, CdcCursor::new(ts1, 1)] {
      let err = store
        .poll_cdc(cur, 7, None)
        .await
        .expect_err("expired cursor must fail consistently");
      assert!(
        matches!(err, KvErr::CdcCursorExpired { .. }),
        "unexpected poll_cdc error: {err:?}"
      );
    }
  }

  // Continuing from mid_ts2_cursor invalidates SameTsMergeCache cleanly and drains remaining ts2 + ts3.
  let mut actual: Vec<(HlcTs, Vec<u8>)> = p1
    .event_li
    .into_iter()
    .chain(p2.event_li)
    .map(|e| (e.commit_ts, e.key))
    .collect();
  for ev in drain_all(&store, mid_ts2_cursor, 7).await {
    actual.push((ev.commit_ts, ev.key));
  }
  assert_eq!(actual.len(), 56);
  for pair in actual.windows(2) {
    assert!(
      pair[0] < pair[1],
      "events out of order: {:?} vs {:?}",
      pair[0],
      pair[1]
    );
  }

  // Now truncate past ts2 on shard 0: SameTsMergeCache for mid_ts2_cursor must also be invalidated.
  let meta2 = s0.list_wal_window_meta().await.unwrap();
  let mut s0_wm3 = None;
  for (first_seq, key) in meta2.sealed_seg_li.iter() {
    if let Some(seg) = s0.read_wal_segment(*first_seq, key).await.unwrap()
      && let Some(seq) = seg
        .iter()
        .find(|r| {
          r.op_li()
            .iter()
            .any(|op| op.key.windows(3).any(|w| w == b"b3:"))
        })
        .map(|r| r.seq)
    {
      s0_wm3 = Some(seq);
      break;
    }
  }
  let s0_wm3 = s0_wm3.expect("wal seq for b3");
  assert!(s0.truncate_wal_before(s0_wm3).await.unwrap() >= 1);
  for _ in 0..3 {
    let err = store
      .poll_cdc(mid_ts2_cursor, 7, None)
      .await
      .expect_err("truncated same-ts cursor must fail consistently");
    assert!(
      matches!(err, KvErr::CdcCursorExpired { .. }),
      "unexpected same-ts poll_cdc error: {err:?}"
    );
  }

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t06_commit_ts_guard_async_cancel_and_pending_intent_no_leak() {
  use hlc_clock::HlcTs;

  type FlagSlot = Rc<RefCell<(bool, Option<Waker>)>>;
  struct FlagFut(FlagSlot);
  impl Future for FlagFut {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
      let mut s = self.0.borrow_mut();
      if s.0 {
        Poll::Ready(())
      } else {
        s.1 = Some(cx.waker().clone());
        Poll::Pending
      }
    }
  }
  fn signal(slot: &FlagSlot) {
    let w = {
      let mut s = slot.borrow_mut();
      s.0 = true;
      s.1.take()
    };
    if let Some(wk) = w {
      wk.wake();
    }
  }

  let dir = next_dir("guard_cancel");
  let obj = PauseWalObj::new();
  let store = open_store(&dir, 2, 1, obj.clone(), 70_000).await;

  let k_s0 = (0..1024_u32)
    .map(|i| format!("gs0:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 0)
    .unwrap();
  let k_s1 = (0..1024_u32)
    .map(|i| format!("gs1:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 1)
    .unwrap();
  let f0 = [store.shard_fence(&k_s0).unwrap()];
  let f1 = [store.shard_fence(&k_s1).unwrap()];

  let ts_head = store
    .write_batch(
      &f0,
      &[WriteItem {
        key: k_s0.clone(),
        op: WriteOp::Put(b"head".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .unwrap();
  let head_cur = CdcCursor::new(ts_head, 1);
  assert_eq!(
    store
      .poll_cdc(CdcCursor::ZERO, 10, None)
      .await
      .unwrap()
      .next_cursor,
    head_cur
  );

  // Pre-IO cancel: block on the held key gate before any WAL upload starts.
  let pre_gate = store
    .key_gates()
    .acquire_key_gate_li(1, from_ref(&k_s1))
    .await;
  let pre_cancel: FlagSlot = Rc::new(RefCell::new((false, None)));
  let pre_done: FlagSlot = Rc::new(RefCell::new((false, None)));
  let store_pre = store.clone();
  let k_pre = k_s1.clone();
  let c_pre = Rc::clone(&pre_cancel);
  let d_pre = Rc::clone(&pre_done);
  let _pre_task = spawn_local(async move {
    let commit_fut = async {
      let mut tx = store_pre.begin(None).await.unwrap();
      tx.put(k_pre, b"pre_cancel_val".to_vec()).unwrap();
      tx.commit(&f1, None).await
    };
    let _ = hio::select(FlagFut(c_pre), commit_fut).await;
    let w = {
      let mut d = d_pre.borrow_mut();
      d.0 = true;
      d.1.take()
    };
    if let Some(wk) = w {
      wk.wake();
    }
  });
  for _ in 0..1024 {
    if store.shard(1).unwrap().min_in_flight_commit_ts().is_some() {
      break;
    }
    yield_now().await;
  }
  assert!(store.shard(1).unwrap().min_in_flight_commit_ts().is_some());
  signal(&pre_cancel);
  FlagFut(pre_done).await;
  drop(pre_gate);
  // A pre-IO cancel never touches storage, so the guard drops immediately with no uncertain floor.
  assert_eq!(store.shard(1).unwrap().min_in_flight_commit_ts(), None);
  let quiet = timeout(BUDGET, store.poll_cdc(head_cur, 10, None))
    .await
    .unwrap()
    .unwrap();
  assert!(quiet.event_li.is_empty());
  assert_eq!(quiet.next_cursor, head_cur);

  // Arm WAL pause on shard 1 during single-shard commit so CommitTsGuard is active mid-upload.
  obj.arm_pause_next_wal();
  let cancelled: FlagSlot = Rc::new(RefCell::new((false, None)));
  let done: FlagSlot = Rc::new(RefCell::new((false, None)));
  let store_c = store.clone();
  let k_s1_cancel = k_s1.clone();
  let k_cancel_task = k_s1_cancel.clone();
  let c_flag = Rc::clone(&cancelled);
  let d_flag = Rc::clone(&done);
  let _guard_task = spawn_local(async move {
    let commit_fut = async {
      let mut tx = store_c.begin(None).await.unwrap();
      tx.put(k_cancel_task, b"cancelled_val".to_vec()).unwrap();
      tx.commit(&f1, None).await
    };
    let _ = hio::select(FlagFut(c_flag), commit_fut).await;
    let w = {
      let mut d = d_flag.borrow_mut();
      d.0 = true;
      d.1.take()
    };
    if let Some(wk) = w {
      wk.wake();
    }
  });
  obj.wait_paused().await;

  let (ms, log) = store
    .shard(1)
    .unwrap()
    .min_in_flight_commit_ts()
    .expect("CommitTsGuard must be registered while commit awaits WAL");
  let inflight_ts = HlcTs::new(ms, log);
  assert!(inflight_ts > ts_head);

  // Commit on shard 0 at a later timestamp while shard 1's commit is paused.
  let ts_later = store
    .write_batch(
      &f0,
      &[WriteItem {
        key: k_s0.clone(),
        op: WriteOp::Put(b"later".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .unwrap();
  assert!(ts_later > inflight_ts);

  // While CommitTsGuard is active, shard 0's later commit is held back without cursor advancement.
  let held = store.poll_cdc(head_cur, 10, None).await.unwrap();
  assert!(held.event_li.is_empty());
  assert_eq!(held.next_cursor, head_cur);

  // Cancel the in-flight commit future via select drop, wait for task cleanup, then release WAL mock.
  signal(&cancelled);
  FlagFut(done).await;
  obj.release();
  yield_now().await;

  // A post-WAL-start cancel fails closed: the uncertain timestamp bound remains until reconciled.
  assert_eq!(
    store.shard(1).unwrap().min_in_flight_commit_ts(),
    Some((ms, log))
  );
  let still_held = store.poll_cdc(head_cur, 10, None).await.unwrap();
  assert!(still_held.event_li.is_empty());
  assert_eq!(still_held.next_cursor, head_cur);

  // Settle the exact retry segment with a durable acknowledgement to retire the uncertain floor.
  let s1 = store.shard(1).unwrap();
  let retry_op = WalOp::put(
    encode_mvcc_key(&k_s1_cancel, inflight_ts),
    encode_mvcc_val_owned(WriteOp::Put(b"cancelled_val".to_vec()), 0),
  );
  s1.write_registered_sync(
    vec![retry_op],
    Some(s1.begin_commit_ts(ms, log)),
    Vec::new(),
  )
  .await
  .unwrap();
  assert_eq!(s1.min_in_flight_commit_ts(), None);
  let unblocked = store.poll_cdc(head_cur, 10, None).await.unwrap();
  assert_eq!(unblocked.event_li.len(), 2);
  assert_eq!(unblocked.event_li[0].commit_ts, inflight_ts);
  assert_eq!(unblocked.event_li[0].key, k_s1_cancel);
  assert_eq!(
    unblocked.event_li[0].val.as_deref(),
    Some(b"cancelled_val".as_slice())
  );
  assert_eq!(unblocked.event_li[1].commit_ts, ts_later);
  assert_eq!(unblocked.event_li[1].key, k_s0);
  assert_eq!(
    unblocked.event_li[1].val.as_deref(),
    Some(b"later".as_slice())
  );
  let cur_after = unblocked.next_cursor;

  // Handover case: a second post-WAL-start cancel keeps the uncertain floor and blocks CDC.
  let k_s1_drop = (0..1024_u32)
    .map(|i| format!("gd1:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 1)
    .unwrap();
  let f1_drop = [store.shard_fence(&k_s1_drop).unwrap()];
  obj.arm_pause_next_wal();
  let cancelled2: FlagSlot = Rc::new(RefCell::new((false, None)));
  let done2: FlagSlot = Rc::new(RefCell::new((false, None)));
  let store_drop = store.clone();
  let k_drop = k_s1_drop.clone();
  let c_flag2 = Rc::clone(&cancelled2);
  let d_flag2 = Rc::clone(&done2);
  let _drop_task = spawn_local(async move {
    let commit_fut = async {
      let mut tx = store_drop.begin(None).await.unwrap();
      tx.put(k_drop, b"dropped_val".to_vec()).unwrap();
      tx.commit(&f1_drop, None).await
    };
    let _ = hio::select(FlagFut(c_flag2), commit_fut).await;
    let w = {
      let mut d = d_flag2.borrow_mut();
      d.0 = true;
      d.1.take()
    };
    if let Some(wk) = w {
      wk.wake();
    }
  });
  obj.wait_paused().await;
  let (ms2, log2) = store
    .shard(1)
    .unwrap()
    .min_in_flight_commit_ts()
    .expect("second paused commit must register a guard");
  let inflight2 = HlcTs::new(ms2, log2);
  assert!(inflight2 > ts_later);
  signal(&cancelled2);
  FlagFut(done2).await;
  obj.release();
  yield_now().await;
  assert_eq!(
    store.shard(1).unwrap().min_in_flight_commit_ts(),
    Some((ms2, log2))
  );
  let ts_after = store
    .write_batch(
      &f0,
      &[WriteItem {
        key: k_s0.clone(),
        op: WriteOp::Put(b"after_drop".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .unwrap();
  assert!(ts_after > inflight2);
  let blocked = store.poll_cdc(cur_after, 10, None).await.unwrap();
  assert!(blocked.event_li.is_empty());
  assert_eq!(blocked.next_cursor, cur_after);

  // Reopening at epoch 2 drops volatile uncertain state; only durable WAL survives and drops the cancelled write.
  for idx in 0..2 {
    store.shard(idx).unwrap().close().await.unwrap();
  }
  drop(store);
  yield_now().await;
  let store_e2 = open_store(&dir, 2, 2, obj, ts_after.physical_ms + 1).await;
  assert_eq!(store_e2.shard(1).unwrap().min_in_flight_commit_ts(), None);
  let reopened = timeout(BUDGET, store_e2.poll_cdc(cur_after, 10, None))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(reopened.event_li.len(), 1);
  assert_eq!(reopened.event_li[0].commit_ts, ts_after);
  assert_eq!(reopened.event_li[0].key, k_s0);
  assert_eq!(
    reopened.event_li[0].val.as_deref(),
    Some(b"after_drop".as_slice())
  );
  assert!(
    reopened
      .event_li
      .iter()
      .all(|ev| ev.val.as_deref() != Some(b"dropped_val".as_slice()))
  );
  assert_eq!(
    store_e2
      .get(&k_s1_cancel, None, None)
      .await
      .unwrap()
      .as_deref(),
    Some(b"cancelled_val".as_slice())
  );
  assert_eq!(store_e2.get(&k_s1_drop, None, None).await.unwrap(), None);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t06_commit_boundary_namespace_metering_same_ts_100_by_7_and_idempotent_replay() {
  let dir = next_dir("meter");
  let obj = MemObjStore::new();
  let store = open_store(&dir, 4, 1, obj, 50_000).await;
  let meter = Rc::new(CommitUsageMeter::new());
  store.set_commit_meter(Rc::clone(&meter));
  let fences = collect_fences(&store, 4);

  // 1. Cross-shard + single-shard commits classify b't', b'm', b'o' precisely and ignore other keys.
  let mut tx = store.begin(None).await.unwrap();
  tx.put(b"t_row_01".to_vec(), b"payload_t1".to_vec())
    .unwrap(); // 8 + 10 = 18, row +1
  tx.put(b"m_cat_01".to_vec(), b"cat_m1".to_vec()).unwrap(); // 8 + 6 = 14, row +1
  tx.put(b"o_obj_01".to_vec(), b"obj_o1".to_vec()).unwrap(); // 8 + 6 = 14, row +1
  tx.put(b"z_ignored".to_vec(), b"ignored_val".to_vec())
    .unwrap(); // unclassified
  tx.commit(&fences, None).await.unwrap();

  let snap1 = meter.snapshot();
  assert_eq!(
    snap1,
    NamespaceUsageDelta {
      data_bytes: 18,
      catalog_meta_bytes: 14,
      obj_meta_bytes: 14,
      write_rows: 3,
    }
  );

  // 2. Rollback and conflict must emit zero CDC events and zero meter delta.
  let mut tx_rb = store.begin(None).await.unwrap();
  tx_rb
    .put(b"t_rb".to_vec(), b"rollback_val".to_vec())
    .unwrap();
  tx_rb
    .put(b"m_rb".to_vec(), b"rollback_meta".to_vec())
    .unwrap();
  tx_rb.rollback().await.unwrap();
  assert_eq!(meter.snapshot(), snap1);

  // 3. Overwrite & delete track signed net bytes and row deltas accurately.
  let mut tx_upd = store.begin(None).await.unwrap();
  tx_upd.put(b"t_row_01".to_vec(), b"v2".to_vec()).unwrap(); // (8+2) - 18 = -8, row 0
  tx_upd.delete(b"o_obj_01".to_vec()).unwrap(); // 0 - 14 = -14, row -1
  tx_upd.commit(&fences, None).await.unwrap();
  let snap2 = meter.snapshot();
  assert_eq!(
    snap2,
    NamespaceUsageDelta {
      data_bytes: 10,
      catalog_meta_bytes: 14,
      obj_meta_bytes: 0,
      write_rows: 2,
    }
  );

  // 4. Replaying an already-committed txn_id must leave totals invariant.
  assert!(!meter.record_commit(1, snap1));
  assert_eq!(meter.snapshot(), snap2);
  let meter2 = Rc::new(CommitUsageMeter::new());
  let d = NamespaceUsageDelta {
    data_bytes: 10,
    catalog_meta_bytes: 14,
    obj_meta_bytes: 0,
    write_rows: 2,
  };
  assert!(meter2.record_commit(42, d));
  assert!(!meter2.record_commit(42, d));
  assert_eq!(meter2.snapshot(), d);

  // 5. Same-timestamp 100 events fetched in pages of 7 + checkpoint restart with zero loss/duplication.
  let head_before = store
    .poll_cdc(CdcCursor::default(), 64, None)
    .await
    .unwrap()
    .next_cursor;
  let mut items = Vec::with_capacity(100);
  for i in 0..100_u32 {
    items.push(WriteItem {
      key: format!("t_same_{i:03}").into_bytes(),
      op: WriteOp::Put(b"val".to_vec()),
      cond: WriteCond::None,
    });
  }
  store.write_batch(&fences, &items, None).await.unwrap();
  let mut all_events = Vec::new();
  let mut cur = head_before;
  let mut first_half_cur = None;
  loop {
    let page = store.poll_cdc(cur, 7, None).await.unwrap();
    assert!(page.event_li.len() <= 7);
    all_events.extend(page.event_li);
    cur = page.next_cursor;
    if first_half_cur.is_none() && all_events.len() >= 49 {
      first_half_cur = Some((cur, all_events.len()));
    }
    if !page.has_more {
      break;
    }
  }
  assert_eq!(all_events.len(), 100);
  // Resuming from mid-stream checkpoint cursor yields exact remaining events with zero dups/gaps.
  let (resume_cur, prefix_len) = first_half_cur.unwrap();
  let tail = drain_all(&store, resume_cur, 7).await;
  assert_eq!(prefix_len + tail.len(), 100);
  assert_eq!(tail[0].key, all_events[prefix_len].key);

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn t06_meter_shard_commit_and_unkeyed_dedup_semantics() {
  let meter = CommitUsageMeter::new();
  let d0 = NamespaceUsageDelta {
    data_bytes: 12,
    catalog_meta_bytes: 0,
    obj_meta_bytes: 0,
    write_rows: 1,
  };
  let d1 = NamespaceUsageDelta {
    data_bytes: 0,
    catalog_meta_bytes: 7,
    obj_meta_bytes: 5,
    write_rows: 2,
  };

  // Same txn_id across distinct shards must both accumulate; same (shard, txn_id) is idempotent.
  assert!(meter.record_shard_commit(0, 77, d0));
  assert!(meter.record_shard_commit(1, 77, d1));
  assert!(!meter.record_shard_commit(0, 77, d0));
  assert!(!meter.record_shard_commit(1, 77, d1));
  assert_eq!(meter.commit_cnt(), 2);

  // Unkeyed point commits apply repeatedly for non-zero deltas and skip zero deltas.
  assert!(!meter.record_unkeyed_commit(NamespaceUsageDelta::default()));
  assert!(meter.record_unkeyed_commit(d0));
  assert!(meter.record_unkeyed_commit(d0));
  assert_eq!(meter.commit_cnt(), 4);
  assert_eq!(
    meter.snapshot(),
    NamespaceUsageDelta {
      data_bytes: 36,
      catalog_meta_bytes: 7,
      obj_meta_bytes: 5,
      write_rows: 5,
    }
  );
}

#[test]
fn t06_meter_take_delta_resets_counters_and_preserves_dedup_window() {
  let meter = CommitUsageMeter::new();
  assert_eq!(meter.take_delta(), (NamespaceUsageDelta::default(), 0));

  let d0 = NamespaceUsageDelta {
    data_bytes: 16,
    catalog_meta_bytes: 0,
    obj_meta_bytes: 0,
    write_rows: 1,
  };
  let d1 = NamespaceUsageDelta {
    data_bytes: 0,
    catalog_meta_bytes: 9,
    obj_meta_bytes: 5,
    write_rows: 2,
  };
  let d2 = NamespaceUsageDelta {
    data_bytes: -4,
    catalog_meta_bytes: 3,
    obj_meta_bytes: 0,
    write_rows: -1,
  };

  assert!(meter.record_shard_commit(0, 77, d0));
  assert!(meter.record_shard_commit(1, 77, d1));
  assert!(meter.record_commit(88, d2));
  assert!(meter.record_unkeyed_commit(d0));
  assert_eq!(meter.commit_cnt(), 4);

  let (taken, cnt) = meter.take_delta();
  assert_eq!(cnt, 4);
  assert_eq!(
    taken,
    NamespaceUsageDelta {
      data_bytes: 28,
      catalog_meta_bytes: 12,
      obj_meta_bytes: 5,
      write_rows: 3,
    }
  );
  assert!(meter.snapshot().is_zero());
  assert_eq!(meter.commit_cnt(), 0);
  assert_eq!(meter.take_delta(), (NamespaceUsageDelta::default(), 0));

  // Replays inside the dedup window must remain suppressed after take_delta().
  assert!(!meter.record_shard_commit(0, 77, d0));
  assert!(!meter.record_shard_commit(1, 77, d1));
  assert!(!meter.record_commit(88, d2));
  assert!(meter.snapshot().is_zero());
  assert_eq!(meter.commit_cnt(), 0);

  // Fresh commits after take_delta() accumulate cleanly from zero.
  assert!(meter.record_shard_commit(0, 78, d0));
  assert!(meter.record_shard_commit(2, 77, d1));
  assert!(meter.record_unkeyed_commit(d2));
  assert_eq!(meter.commit_cnt(), 3);
  assert_eq!(
    meter.snapshot(),
    NamespaceUsageDelta {
      data_bytes: 12,
      catalog_meta_bytes: 12,
      obj_meta_bytes: 5,
      write_rows: 2,
    }
  );
  assert_eq!(
    meter.take_delta(),
    (
      NamespaceUsageDelta {
        data_bytes: 12,
        catalog_meta_bytes: 12,
        obj_meta_bytes: 5,
        write_rows: 2,
      },
      3,
    )
  );
  assert!(meter.snapshot().is_zero());

  // Bounded dedup window evicts only the oldest entry once capacity is exceeded.
  let capped = CommitUsageMeter::with_dedup_cap(2);
  assert!(capped.record_shard_commit(0, 1, d0));
  assert!(capped.record_shard_commit(0, 2, d1));
  assert_eq!(capped.take_delta().1, 2);
  assert!(capped.record_shard_commit(0, 3, d0));
  assert!(!capped.record_shard_commit(0, 2, d1));
  assert!(!capped.record_shard_commit(0, 3, d0));
  assert!(capped.record_shard_commit(0, 1, d0));
  assert_eq!(capped.take_delta().1, 2);
}
