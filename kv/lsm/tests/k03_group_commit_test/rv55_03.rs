//! Split-WAL leader cancellation regression test extracted from `k03_group_commit_test`.

use core::{
  pin::pin,
  task::{Context, Waker},
};
use std::{fs, time::Duration};

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmErr};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::Epoch;
use hio::time::sleep;

use super::{CountingObjStore, open_with_cfg};

#[hio::test]
async fn rv55_03_leader_cancel_preserves_durable_wal_prefix_and_prevents_seq_overwrite() {
  let obj = CountingObjStore::new(0);
  let mut cfg = LsmCfg::new(10, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.wal_group_max_bytes = 64 * 1024;
  cfg.wal_group_flush_interval_ms = 0;
  let (dir1, e1) = open_with_cfg("rv55_03_a", cfg, obj.clone()).await;

  assert_eq!(
    e1.put(b"seg1_async".to_vec(), b"v1".to_vec())
      .await
      .unwrap(),
    1
  );

  // Pause flush at SST write so `in_flight_flush.flushed_seq == 1` splits WAL writes across seg1 (1) & seg2 (2).
  obj.state.borrow_mut().pause_next_sst = true;
  {
    let flush_fut = e1.flush();
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pinned = pin!(flush_fut);
    assert!(pinned.as_mut().poll(&mut cx).is_pending());
    assert!(pinned.as_mut().poll(&mut cx).is_pending());
  }

  // Let seg1 (`wal/1`) complete durably, then block inside seg2 (`wal/2`) `obj.put`.
  {
    let mut st = obj.state.borrow_mut();
    st.wal_gate_blocked = true;
    st.pause_wal_suffix = Some(format!("{:020}", 2));
  }

  {
    let leader_fut = e1.write_batch(
      vec![WalOp::put(b"seg2_cancelled".to_vec(), b"bad".to_vec())],
      Some(DurabilityMode::SyncWal),
    );
    let mut pinned = pin!(leader_fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    // Drive through synchronous yield/seg1 write until blocked on seg2 `GateFut`.
    for _ in 0..8 {
      if pinned.as_mut().poll(&mut cx).is_ready() {
        panic!("leader should be paused on seg2 WAL write");
      }
      if obj.state.borrow().wal_gate_waker.is_some() {
        break;
      }
      sleep(Duration::from_millis(1)).await;
    }
    assert!(
      obj.state.borrow().wal_gate_waker.is_some(),
      "seg2 writer must register GateFut waker"
    );
    assert_eq!(obj.wal_puts(), 2);
    // Dropping `pinned` cancels the group-commit leader AFTER seg1 persisted but BEFORE seg2 completed.
  }

  // LeaderGuard::drop must immediately commit durable prefix state (`seq 1`) and prevent reuse.
  assert_eq!(e1.durable_wal_seq(), 1);
  assert_eq!(e1.next_seq(), 2);
  assert!(e1.needs_fenced_reopen());
  assert_eq!(e1.async_loss_window().unpersisted_bytes, 0);

  // Release seg2 gate; bare writes on the uncertain instance must fail closed until fenced reopen.
  {
    let mut st = obj.state.borrow_mut();
    st.wal_gate_blocked = false;
    st.pause_wal_suffix = None;
    st.wal_gate_waker = None;
  }
  assert_eq!(
    e1.write_batch(
      vec![WalOp::put(b"after_cancel".to_vec(), b"ok".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await,
    Err(LsmErr::Uncertain)
  );

  // Fenced reopen clears uncertain state and confirms subsequent write takes seq 2 (not 1).
  let (dir2, e2) = open_with_cfg("rv55_03_b", LsmCfg::new(10, Epoch(2)), obj.clone()).await;
  assert!(!e2.needs_fenced_reopen());
  let s2 = e2
    .write_batch(
      vec![WalOp::put(b"after_cancel".to_vec(), b"ok".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();
  assert_eq!(s2, 2);
  assert_eq!(e2.get(b"seg1_async").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e2.get(b"seg2_cancelled").await.unwrap(), None);
  assert_eq!(e2.get(b"after_cancel").await.unwrap(), Some(b"ok".to_vec()));

  // Verify wal/.../1 was NOT overwritten by seg2 or after_cancel, and survives reopen cleanly.
  let wal1_key = ObjKey::parse(&format!("shard/10/wal/{:020}", 1)).unwrap();
  let wal1_data = obj.inner.get(&wal1_key).await.unwrap().data;
  let wal1_rec = anydb_kv_format::decode_wal_stream(&wal1_data).unwrap();
  assert_eq!(wal1_rec.record_li.len(), 1);
  assert_eq!(wal1_rec.record_li[0].seq, 1);

  let (dir3, e3) = open_with_cfg("rv55_03_c", LsmCfg::new(10, Epoch(3)), obj).await;
  assert_eq!(e3.get(b"seg1_async").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e3.get(b"seg2_cancelled").await.unwrap(), None);
  assert_eq!(e3.get(b"after_cancel").await.unwrap(), Some(b"ok".to_vec()));
  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
  let _ = fs::remove_dir_all(dir3);
}
