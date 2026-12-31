//! Regression checks for FD1_03: O(U + 1) WAL recovery boundary without full-history prefix scans.

use core::{
  pin::pin,
  task::{Context, Waker},
};
use std::fs;

use anydb_cache_hybrid::HybridCache;
use anydb_kv_format::{FormatErr, MIN_BLOCK_SIZE, WalOp, decode_wal_stream};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, wal_key_str};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjKey, ObjStore};
use anydb_spi_type::Epoch;

use super::{FaultObjStore, open_engine, temp_disk_cache};

pub(super) enum SealedPrefix {
  Empty,
  Kept,
  Truncated,
}

pub(super) async fn check_reverse_flush(prefix: SealedPrefix) {
  let shard = 37;
  let obj = FaultObjStore::new();
  let (dir, engine) = open_engine("reverse", shard, 1, DurabilityMode::SyncWal, obj.clone()).await;
  let (start, ack) = match prefix {
    SealedPrefix::Empty => (1_u64, 2),
    SealedPrefix::Kept | SealedPrefix::Truncated => {
      assert_eq!(
        engine.put(b"seed".to_vec(), b"0".to_vec()).await.unwrap(),
        1
      );
      (2, 4)
    }
  };
  for seq in start..ack {
    let written = engine
      .write_batch(
        vec![WalOp::put(b"a".to_vec(), seq.to_le_bytes().to_vec())],
        Some(DurabilityMode::AsyncBatch),
      )
      .await
      .unwrap();
    assert_eq!(written, seq);
  }
  assert_eq!(engine.durable_wal_seq(), start - 1);

  // The crossing segment is stored, but its final synchronous record
  // is still invisible to the concurrent memtable freeze.
  let initial_puts = obj.state.borrow().wal_puts;
  obj.state.borrow_mut().delay_wal_reply = true;
  {
    let mut sync = pin!(engine.put(b"b".to_vec(), b"2".to_vec()));
    let mut flush = pin!(engine.flush());
    {
      let mut cx = Context::from_waker(Waker::noop());
      for _ in 0..16 {
        assert!(sync.as_mut().poll(&mut cx).is_pending());
        if obj.state.borrow().wal_puts != initial_puts {
          break;
        }
      }
      assert_eq!(obj.state.borrow().wal_puts, initial_puts + 1);
      assert!(sync.as_mut().poll(&mut cx).is_pending());
      assert_eq!(engine.durable_wal_seq(), start - 1);
      assert!(flush.as_mut().poll(&mut cx).is_pending());
      obj.state.borrow_mut().delay_wal_reply = false;
    }
    assert_eq!(sync.await.unwrap(), ack);
    assert!(flush.await.unwrap().is_some());
  }
  assert_eq!(engine.durable_wal_seq(), ack);
  assert_eq!(engine.manifest_snapshot().wal_flushed_seq, ack - 1);
  let first = ObjKey::parse(&wal_key_str(shard, 1)).unwrap();
  match prefix {
    SealedPrefix::Empty => {}
    SealedPrefix::Kept => {
      obj.head(&first).await.unwrap();
    }
    SealedPrefix::Truncated => {
      // The low watermark lies inside the crossing segment. Only the
      // preceding segment may be removed.
      assert_eq!(engine.truncate_wal_before(ack).await.unwrap(), 1);
      assert_eq!(engine.manifest_snapshot().low_watermark_seq, ack);
      assert_eq!(engine.manifest_snapshot().wal_flushed_seq, ack - 1);
      assert!(matches!(obj.head(&first).await, Err(ObjErr::NotFound)));
    }
  }
  let crossing = ObjKey::parse(&wal_key_str(shard, start)).unwrap();
  let raw = obj.get(&crossing).await.unwrap().data;
  let records = decode_wal_stream(&raw).unwrap().record_li;
  assert!(records.iter().map(|record| record.seq).eq(start..=ack));
  for seq in start + 1..=ack {
    let key = ObjKey::parse(&wal_key_str(shard, seq)).unwrap();
    assert!(matches!(obj.head(&key).await, Err(ObjErr::NotFound)));
  }
  drop(engine);
  fs::remove_dir_all(dir).unwrap();

  // A complete listing recovers the acknowledged record.
  let (dir, reader) = open_engine("complete", shard, 2, DurabilityMode::SyncWal, obj.clone()).await;
  assert_eq!(reader.durable_wal_seq(), ack);
  assert_eq!(reader.get(b"b").await.unwrap().as_deref(), Some(&b"2"[..]));
  drop(reader);
  fs::remove_dir_all(dir).unwrap();

  // Omit only the crossing segment from enumeration. Direct reads still work.
  obj.state.borrow_mut().omit_from_list = Some(crossing.clone());
  let (dir, disk) = temp_disk_cache("omitted").await;
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::new(shard, Epoch(3));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let reopened = LsmEngine::open(cfg, obj.clone(), cache).await;
  let observed = match reopened {
    Ok(reader) => Some((
      reader.durable_wal_seq(),
      reader.next_seq(),
      reader.get(b"b").await.unwrap(),
    )),
    Err(LsmErr::Format(FormatErr::InvalidBlock(_)) | LsmErr::WalSequence { .. }) => None,
    Err(err) => panic!("unexpected reopen error: {err:?}"),
  };
  fs::remove_dir_all(dir).unwrap();
  assert!(obj.state.borrow().omitted_cnt > 0);
  assert_eq!(obj.get(&crossing).await.unwrap().data, raw);
  if let Some(state) = observed {
    assert_eq!(
      state,
      (ack, ack + 1, Some(b"2".to_vec())),
      "lost acknowledged WAL"
    );
  }
}

async fn seed_flushed_history(shard_id: u64, seg_cnt: u64, obj: &FaultObjStore) -> u64 {
  let (dir, eng) = open_engine("hist", shard_id, 1, DurabilityMode::SyncWal, obj.clone()).await;
  for i in 1..=seg_cnt {
    let seq = eng
      .put(
        format!("h:{i:04}").into_bytes(),
        format!("v:{i:04}").into_bytes(),
      )
      .await
      .unwrap();
    assert_eq!(seq, i);
  }
  if seg_cnt > 0 {
    assert!(eng.flush().await.unwrap().is_some());
  }
  let snap = eng.manifest_snapshot();
  assert_eq!(snap.wal_flushed_seq, seg_cnt);
  assert_eq!(snap.wal_replay_start_seq(), seg_cnt + 1);
  drop(eng);
  fs::remove_dir_all(dir).unwrap();
  snap.wal_replay_start_seq()
}

#[hio::test]
async fn fd1_03_empty_tail_reopen_is_o1_across_0_1_64_65_130_history_segments() {
  for (idx, seg_cnt) in [0_u64, 1, 64, 65, 130].into_iter().enumerate() {
    let shard_id = 70 + idx as u64;
    let obj = FaultObjStore::new();
    let expected_start = seed_flushed_history(shard_id, seg_cnt, &obj).await;
    assert_eq!(expected_start, seg_cnt + 1);

    obj.reset_wal_obs();
    let (dir, reopened) = open_engine(
      "empty-tail",
      shard_id,
      2,
      DurabilityMode::SyncWal,
      obj.clone(),
    )
    .await;
    {
      let st = obj.state.borrow();
      assert_eq!(st.wal_list_cursors.len(), 1, "seg_cnt={seg_cnt}");
      let expected_cursor = (seg_cnt > 0).then(|| wal_key_str(shard_id, seg_cnt));
      assert_eq!(st.wal_list_cursors[0], expected_cursor, "seg_cnt={seg_cnt}");
      assert_eq!(st.wal_list_items, 0, "seg_cnt={seg_cnt}");
      assert_eq!(st.wal_gets, 0, "seg_cnt={seg_cnt}");
      assert_eq!(st.wal_heads, 1, "seg_cnt={seg_cnt}");
      assert_eq!(st.wal_prefix_empty, 0, "seg_cnt={seg_cnt}");
    }
    assert_eq!(reopened.durable_wal_seq(), seg_cnt);
    assert_eq!(reopened.next_seq(), seg_cnt + 1);
    if seg_cnt > 0 {
      assert_eq!(
        reopened.get(b"h:0001").await.unwrap(),
        Some(b"v:0001".to_vec())
      );
    }
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
  }
}

#[hio::test]
async fn fd1_03_unflushed_tail_after_65_history_segments_reads_only_unflushed_u() {
  let shard_id = 76;
  let hist_cnt = 65_u64;
  let tail_cnt = 3_u64;
  let obj = FaultObjStore::new();
  let _ = seed_flushed_history(shard_id, hist_cnt, &obj).await;

  let (dir1, writer) =
    open_engine("tail-w", shard_id, 2, DurabilityMode::SyncWal, obj.clone()).await;
  for i in 1..=tail_cnt {
    let seq = writer
      .put(
        format!("t:{i}").into_bytes(),
        format!("tv:{i}").into_bytes(),
      )
      .await
      .unwrap();
    assert_eq!(seq, hist_cnt + i);
  }
  drop(writer);
  fs::remove_dir_all(dir1).unwrap();

  obj.reset_wal_obs();
  let (dir2, reader) =
    open_engine("tail-r", shard_id, 3, DurabilityMode::SyncWal, obj.clone()).await;
  {
    let st = obj.state.borrow();
    assert_eq!(st.wal_list_cursors.len(), 1);
    assert_eq!(
      st.wal_list_cursors[0],
      Some(wal_key_str(shard_id, hist_cnt))
    );
    assert_eq!(st.wal_list_items, tail_cnt as usize);
    assert_eq!(st.wal_gets, tail_cnt as usize);
    assert_eq!(st.wal_heads, 1);
    assert_eq!(st.wal_prefix_empty, 0);
  }
  assert_eq!(reader.durable_wal_seq(), hist_cnt + tail_cnt);
  for i in 1..=tail_cnt {
    assert_eq!(
      reader.get(format!("t:{i}").as_bytes()).await.unwrap(),
      Some(format!("tv:{i}").into_bytes())
    );
  }
  drop(reader);
  fs::remove_dir_all(dir2).unwrap();
}

#[hio::test]
async fn fd1_03_straddling_tail_after_65_history_segments_recovers_in_o1_and_advances_on_flush() {
  let shard_id = 77;
  let hist_cnt = 65_u64;
  let obj = FaultObjStore::new();
  let _ = seed_flushed_history(shard_id, hist_cnt, &obj).await;

  let (dir1, eng) = open_engine(
    "straddle-w",
    shard_id,
    2,
    DurabilityMode::SyncWal,
    obj.clone(),
  )
  .await;
  let s1 = eng
    .write_batch(
      vec![WalOp::put(b"a1".to_vec(), b"v1".to_vec())],
      Some(DurabilityMode::AsyncBatch),
    )
    .await
    .unwrap();
  assert_eq!(s1, hist_cnt + 1);

  let initial_puts = obj.state.borrow().wal_puts;
  obj.state.borrow_mut().delay_wal_reply = true;
  {
    let mut sync = pin!(eng.put(b"b2".to_vec(), b"v2".to_vec()));
    let mut flush = pin!(eng.flush());
    {
      let mut cx = Context::from_waker(Waker::noop());
      for _ in 0..16 {
        assert!(sync.as_mut().poll(&mut cx).is_pending());
        if obj.state.borrow().wal_puts != initial_puts {
          break;
        }
      }
      assert_eq!(obj.state.borrow().wal_puts, initial_puts + 1);
      assert!(flush.as_mut().poll(&mut cx).is_pending());
      obj.state.borrow_mut().delay_wal_reply = false;
    }
    assert_eq!(sync.await.unwrap(), hist_cnt + 2);
    assert!(flush.await.unwrap().is_some());
  }
  let snap = eng.manifest_snapshot();
  assert_eq!(snap.wal_flushed_seq, hist_cnt + 1);
  assert_eq!(snap.wal_replay_seq, hist_cnt + 1);
  assert_eq!(snap.wal_replay_start_seq(), hist_cnt + 1);
  drop(eng);
  fs::remove_dir_all(dir1).unwrap();

  // Normal reopen starts listing right before the straddling segment (cursor = hist_cnt).
  obj.reset_wal_obs();
  let (dir2, reader) = open_engine(
    "straddle-r",
    shard_id,
    3,
    DurabilityMode::SyncWal,
    obj.clone(),
  )
  .await;
  {
    let st = obj.state.borrow();
    assert_eq!(st.wal_list_cursors.len(), 1);
    assert_eq!(
      st.wal_list_cursors[0],
      Some(wal_key_str(shard_id, hist_cnt))
    );
    assert_eq!(st.wal_list_items, 1);
    assert_eq!(st.wal_gets, 1);
    assert_eq!(st.wal_heads, 1);
    assert_eq!(st.wal_prefix_empty, 0);
  }
  assert_eq!(reader.get(b"b2").await.unwrap(), Some(b"v2".to_vec()));
  assert_eq!(reader.next_seq(), hist_cnt + 3);

  // Flushing the recovered record advances wal_replay_seq cleanly past the straddling segment.
  assert!(reader.flush().await.unwrap().is_some());
  let after_flush = reader.manifest_snapshot();
  assert_eq!(after_flush.wal_flushed_seq, hist_cnt + 2);
  assert_eq!(after_flush.wal_replay_seq, hist_cnt + 3);
  drop(reader);
  fs::remove_dir_all(dir2).unwrap();

  obj.reset_wal_obs();
  let (dir3, reader2) = open_engine(
    "straddle-empty",
    shard_id,
    4,
    DurabilityMode::SyncWal,
    obj.clone(),
  )
  .await;
  {
    let st = obj.state.borrow();
    assert_eq!(st.wal_list_cursors.len(), 1);
    assert_eq!(
      st.wal_list_cursors[0],
      Some(wal_key_str(shard_id, hist_cnt + 2))
    );
    assert_eq!(st.wal_list_items, 0);
    assert_eq!(st.wal_gets, 0);
    assert_eq!(st.wal_heads, 1);
  }
  assert_eq!(reader2.get(b"b2").await.unwrap(), Some(b"v2".to_vec()));
  drop(reader2);
  fs::remove_dir_all(dir3).unwrap();
}

#[hio::test]
async fn fd1_03_missing_straddling_segment_and_stale_epoch_fail_closed() {
  let shard_id = 78;
  let obj = FaultObjStore::new();
  let (dir1, eng) = open_engine("miss-w", shard_id, 2, DurabilityMode::SyncWal, obj.clone()).await;
  let _ = eng
    .write_batch(
      vec![WalOp::put(b"a".to_vec(), b"1".to_vec())],
      Some(DurabilityMode::AsyncBatch),
    )
    .await
    .unwrap();
  obj.state.borrow_mut().delay_wal_reply = true;
  {
    let mut sync = pin!(eng.put(b"b".to_vec(), b"2".to_vec()));
    let mut flush = pin!(eng.flush());
    {
      let mut cx = Context::from_waker(Waker::noop());
      for _ in 0..16 {
        assert!(sync.as_mut().poll(&mut cx).is_pending());
        if obj.state.borrow().wal_puts > 0 {
          break;
        }
      }
      assert!(flush.as_mut().poll(&mut cx).is_pending());
      obj.state.borrow_mut().delay_wal_reply = false;
    }
    assert_eq!(sync.await.unwrap(), 2);
    assert!(flush.await.unwrap().is_some());
  }
  drop(eng);
  fs::remove_dir_all(dir1).unwrap();

  // Stale writer epoch is still rejected before replay runs.
  let (dir2, disk2) = super::temp_disk_cache("stale-epoch").await;
  let cache2 = anydb_cache_hybrid::HybridCache::new(512 * 1024, disk2);
  let mut stale_cfg = anydb_kv_lsm::LsmCfg::new(shard_id, Epoch(1));
  stale_cfg.block_size_byte = anydb_kv_format::MIN_BLOCK_SIZE;
  let stale_err = LsmEngine::open(stale_cfg, obj.clone(), cache2).await.err();
  assert!(matches!(stale_err, Some(LsmErr::Fenced { .. })));
  fs::remove_dir_all(dir2).unwrap();

  // Deleting the recorded straddling segment fails closed rather than silently dropping seq 2.
  let straddle_key = ObjKey::parse(&wal_key_str(shard_id, 1)).unwrap();
  assert!(obj.delete(&straddle_key, DeleteCond::any()).await.unwrap());
  assert!(matches!(
    obj.head(&straddle_key).await,
    Err(ObjErr::NotFound)
  ));
  let (dir3, disk3) = super::temp_disk_cache("missing-straddle").await;
  let cache3 = anydb_cache_hybrid::HybridCache::new(512 * 1024, disk3);
  let mut cfg3 = anydb_kv_lsm::LsmCfg::new(shard_id, Epoch(3));
  cfg3.block_size_byte = anydb_kv_format::MIN_BLOCK_SIZE;
  let missing_err = LsmEngine::open(cfg3, obj, cache3).await.err();
  assert!(matches!(
    missing_err,
    Some(LsmErr::Format(FormatErr::InvalidBlock(_)))
  ));
  fs::remove_dir_all(dir3).unwrap();
}
