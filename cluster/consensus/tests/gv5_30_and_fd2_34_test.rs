//! Regression tests for `GV5_30` (overflow sweep cancel safety) and `FD2_34` (`DataId` WAL dedup).

mod support;

use core::slice;
use std::{cell::Cell, fs, rc::Rc};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, FrameSpec, HioFsDurableLog, SnapSpoolStore, WalIdentity,
  decode_wal_stream_with, encode_wal_frame,
};
use hio::{Either, current_driver, select, spawn_local};
use hio_sync::Notify;
use memento_hash::NodeId;
use quepaxa_io::{PersistRecord, Proposal, Register, Slot, ValueKey};
use support::{FaultFsDriver, make_tmp_dir};

fn make_prop(seq: u64, fill: u8, len: usize) -> Proposal {
  let payload = (0..len)
    .map(|i| {
      fill
        .wrapping_add((i as u8).wrapping_mul(31))
        .wrapping_add(((i >> 8) as u8).wrapping_mul(17))
    })
    .collect();
  Proposal {
    priority: 50 + seq,
    key: ValueKey {
      origin: NodeId(3),
      incarnation: 7,
      seq,
    },
    payload,
  }
}

#[hio::test]
async fn gv5_30_overflow_sweep_survives_cancellation_and_preserves_active_spool() {
  let dir = make_tmp_dir("gv5_30_overflow_cancel");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let spool = log.snap_spool();
  let snap_tmp = dir.join("snap_tmp");

  // Keep 1 active spool open and drop 270 spools so the 256-entry queue overflows by 14.
  let mut active_file = spool.create_spool(16).await.unwrap();
  spool
    .write_chunk(&mut active_file, vec![0xAA_u8; 16])
    .await
    .unwrap();
  for _ in 0..270 {
    let f = spool.create_spool(0).await.unwrap();
    drop(f);
  }
  assert_eq!(spool.pending_unlink_len(), 256);
  assert_eq!(fs::read_dir(&snap_tmp).unwrap().count(), 271);

  // Cancel drain_pending_unlinks during the overflow directory sweep.
  // On cancellation, `dropped_cnt` (14) must already be reflected in `cleanup_errs`,
  // and `overflowed` must remain re-armed for the next drain.
  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  let cancel = Rc::new(Notify::new());
  fault.update(|h| h.pause_unlink = Some((Rc::clone(&entered), Rc::clone(&release))));

  let errs = Rc::new(Cell::new(0_u64));
  let store_task = spool.clone();
  let errs_task = Rc::clone(&errs);
  let cancel_task = Rc::clone(&cancel);
  let job = spawn_local(async move {
    match select(
      store_task.drain_pending_unlinks(&errs_task),
      cancel_task.notified(),
    )
    .await
    {
      Either::Left(()) | Either::Right(()) => {}
    }
  });
  entered.notified().await;
  cancel.notify_one();
  job.await.unwrap();
  fault.update(|h| h.pause_unlink = None);
  release.notify_one();

  // Next drain completes sweeping all orphaned tmp files while leaving the 1 active spool intact.
  spool.drain_pending_unlinks(&errs).await;
  assert_eq!(errs.get(), 14);
  assert_eq!(fs::read_dir(&snap_tmp).unwrap().count(), 1);

  spool.cleanup_file(active_file, &errs).await;
  assert_eq!(errs.get(), 14);
  assert_eq!(fs::read_dir(&snap_tmp).unwrap().count(), 0);

  log.close().await.unwrap();
  fs::remove_dir_all(&dir).unwrap();
}

#[hio::test]
async fn fd2_34_wal_data_id_dedup_within_batch_and_across_frames_and_reboot() {
  let dir = make_tmp_dir("fd2_34_wal_dedup");
  let id = WalIdentity::new(11, 2).unwrap();
  let p1 = make_prop(1, 0x5C, 4096);
  let p2 = make_prop(2, 0x7A, 4096);

  // 1. Within-batch DataId deduplication shrinks Register + Decided by >45%.
  let mut reg1 = Register::default();
  assert!(reg1.record(4, p1.clone()));
  let rec_reg = PersistRecord::Register {
    slot: Slot(0),
    cfg_epoch: 0,
    register: reg1,
  };
  let rec_dec = PersistRecord::Decided {
    slot: Slot(0),
    proposal: p1.clone(),
  };
  let (batch_frame, _) = encode_wal_frame(
    FrameSpec {
      identity: id,
      ..Default::default()
    },
    &[rec_reg.clone(), rec_dec.clone()],
  )
  .unwrap();
  assert!(
    batch_frame.len() < 4400,
    "expected within-batch DataId dedup < 4400 B for two 4 KiB records, got {} B",
    batch_frame.len()
  );
  let decoded_batch = decode_wal_stream_with(&batch_frame, 0, id).unwrap();
  assert_eq!(
    decoded_batch.records,
    vec![rec_reg.clone(), rec_dec.clone()]
  );
  let PersistRecord::Register {
    register: dec_reg, ..
  } = &decoded_batch.records[0]
  else {
    panic!("expected Register record");
  };
  assert_eq!(dec_reg.first.as_ref().unwrap().payload, p1.payload);
  let PersistRecord::Decided {
    proposal: dec_p, ..
  } = &decoded_batch.records[1]
  else {
    panic!("expected Decided record");
  };
  assert_eq!(dec_p.payload, p1.payload);

  // 2. Cross-frame DataId deduplication in HioFsDurableLog + survival across close/load reboot.
  let mut log = HioFsDurableLog::open_bound(current_driver(), dir.clone(), id)
    .await
    .unwrap();
  assert!(log.load().await.unwrap().is_empty());

  log.append_batch(slice::from_ref(&rec_reg)).await.unwrap();
  let after_frame0_len = fs::metadata(dir.join("wal.log")).unwrap().len();
  assert!(after_frame0_len > 4096);

  // Frame 1 persists Decided(p1) referencing p1's DataId from frame 0 -> tiny <200 B delta.
  log.append_batch(slice::from_ref(&rec_dec)).await.unwrap();
  let after_frame1_len = fs::metadata(dir.join("wal.log")).unwrap().len();
  let frame1_delta = after_frame1_len - after_frame0_len;
  assert!(
    frame1_delta < 200,
    "expected cross-frame DataId dedup frame < 200 B, got {frame1_delta} B"
  );

  // Verify standalone frame 1 bytes without frame 0 fail closed on missing DataId payload.
  let raw_wal = fs::read(dir.join("wal.log")).unwrap();
  let frame1_only = &raw_wal[after_frame0_len as usize..];
  assert!(matches!(
    decode_wal_stream_with(frame1_only, 0, id),
    Err(DriverErr::CorruptRecord(_))
  ));
  log.close().await.unwrap();

  // Reopen, load(), and append another frame referencing p1 + key-only empty proposal.
  let mut reopened = HioFsDurableLog::open_bound(current_driver(), dir.clone(), id)
    .await
    .unwrap();
  let loaded = reopened.load().await.unwrap();
  assert_eq!(loaded, vec![rec_reg, rec_dec.clone()]);

  let key_only_rec = PersistRecord::Decided {
    slot: Slot(1),
    proposal: Proposal::key_only(99, p1.key),
  };
  let mut reg2 = Register::default();
  reg2.record(4, p2.clone());
  let rec_reg2 = PersistRecord::Register {
    slot: Slot(2),
    cfg_epoch: 0,
    register: reg2,
  };
  reopened
    .append_batch(&[rec_dec, key_only_rec.clone(), rec_reg2.clone()])
    .await
    .unwrap();
  reopened.close().await.unwrap();

  let mut verify = HioFsDurableLog::open_bound(current_driver(), dir.clone(), id)
    .await
    .unwrap();
  let verify_recs = verify.load().await.unwrap();
  assert_eq!(verify_recs.len(), 5);
  let PersistRecord::Decided {
    proposal: restored_p1,
    ..
  } = &verify_recs[2]
  else {
    panic!("expected Decided record at index 2");
  };
  assert_eq!(restored_p1.key, p1.key);
  assert_eq!(restored_p1.payload, p1.payload);

  // Empty key_only proposal must stay empty rather than adopting p1's payload.
  let PersistRecord::Decided {
    proposal: restored_key_only,
    ..
  } = &verify_recs[3]
  else {
    panic!("expected Decided key_only record at index 3");
  };
  assert_eq!(restored_key_only.key, key_only_rec_key(&key_only_rec));
  assert!(restored_key_only.payload.is_empty());
  assert_eq!(verify_recs[4], rec_reg2);

  // Checkpoint clears WAL dedup state so the new epoch emits Inline payloads cleanly.
  verify
    .replace_checkpoint(&[PersistRecord::Incarnation(2)])
    .await
    .unwrap();
  let before_ckpt_wal = fs::metadata(dir.join("wal.log")).unwrap().len();
  assert_eq!(before_ckpt_wal, 0);
  verify
    .append_batch(&[PersistRecord::Decided {
      slot: Slot(3),
      proposal: p1.clone(),
    }])
    .await
    .unwrap();
  let new_epoch_wal_len = fs::metadata(dir.join("wal.log")).unwrap().len();
  assert!(
    new_epoch_wal_len > 4096,
    "post-checkpoint epoch must inline payload again, got {new_epoch_wal_len} B"
  );
  verify.close().await.unwrap();

  let mut final_log = HioFsDurableLog::open_bound(current_driver(), dir.clone(), id)
    .await
    .unwrap();
  let final_recs = final_log.load().await.unwrap();
  assert_eq!(final_recs.len(), 2);
  assert_eq!(final_recs[0], PersistRecord::Incarnation(2));
  let PersistRecord::Decided {
    slot,
    proposal: final_p1,
  } = &final_recs[1]
  else {
    panic!("expected final Decided record");
  };
  assert_eq!(*slot, Slot(3));
  assert_eq!(final_p1.payload, p1.payload);
  final_log.close().await.unwrap();
  fs::remove_dir_all(&dir).unwrap();
}

fn key_only_rec_key(rec: &PersistRecord) -> ValueKey {
  match rec {
    PersistRecord::Decided { proposal, .. } => proposal.key,
    _ => panic!("expected Decided"),
  }
}

#[hio::test]
async fn gv10_28_wal_dedup_bounds_keys_and_bytes_symmetrically() {
  // 1. Key-count bound (> 4096 distinct keys): excess keys stay Inline on write so duplicates
  //    never reference uncached ByDataId entries during bounded replay.
  let dir_keys = make_tmp_dir("gv10_28_keys");
  let id_keys = WalIdentity::new(28, 1).unwrap();
  let mut log_keys = HioFsDurableLog::open_bound(current_driver(), dir_keys.clone(), id_keys)
    .await
    .unwrap();
  assert!(log_keys.load().await.unwrap().is_empty());

  let mut slot_id = 0_u64;
  let total_keys = 4200_u64;
  let mut batch = Vec::with_capacity(200);
  for seq in 1..=total_keys {
    batch.push(PersistRecord::Decided {
      slot: Slot(slot_id),
      proposal: make_prop(seq, 0x33, 64),
    });
    slot_id += 1;
    if batch.len() == 200 {
      log_keys.append_batch(&batch).await.unwrap();
      batch.clear();
    }
  }
  // Repeat key beyond MAX_WAL_DEDUP_KEYS (4096); write side must inline it cleanly.
  let beyond_key_prop = make_prop(4150, 0x33, 64);
  log_keys
    .append_batch(slice::from_ref(&PersistRecord::Decided {
      slot: Slot(slot_id),
      proposal: beyond_key_prop.clone(),
    }))
    .await
    .unwrap();
  log_keys.close().await.unwrap();

  let mut reopen_keys = HioFsDurableLog::open_bound(current_driver(), dir_keys.clone(), id_keys)
    .await
    .unwrap();
  let recs_keys = reopen_keys.load().await.unwrap();
  assert_eq!(recs_keys.len(), (total_keys + 1) as usize);
  let PersistRecord::Decided { proposal, .. } = recs_keys.last().unwrap() else {
    panic!("expected Decided");
  };
  assert_eq!(proposal.payload, beyond_key_prop.payload);
  reopen_keys.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir_keys);

  // 2. Byte-budget bound (> 16 MiB cumulative inline payloads): once byte cap is reached,
  //    write side stops emitting ByDataId for new large keys while earlier keys stay deduped.
  let dir_bytes = make_tmp_dir("gv10_28_bytes");
  let id_bytes = WalIdentity::new(28, 2).unwrap();
  let mut log_bytes = HioFsDurableLog::open_bound(current_driver(), dir_bytes.clone(), id_bytes)
    .await
    .unwrap();
  assert!(log_bytes.load().await.unwrap().is_empty());

  let chunk_4m = 4 * 1024 * 1024;
  // 5 * 4 MiB = 20 MiB > 16 MiB MAX_WAL_DEDUP_BYTES.
  for seq in 1..=5_u64 {
    let p = make_prop(seq, (seq as u8) * 17, chunk_4m);
    log_bytes
      .append_batch(slice::from_ref(&PersistRecord::Decided {
        slot: Slot(seq - 1),
        proposal: p,
      }))
      .await
      .unwrap();
  }
  let before_dup_len = fs::metadata(dir_bytes.join("wal.log")).unwrap().len();
  // Key 1 (within 16 MiB budget) deduplicates via ByDataId (< 200 B).
  log_bytes
    .append_batch(slice::from_ref(&PersistRecord::Decided {
      slot: Slot(5),
      proposal: make_prop(1, 17, chunk_4m),
    }))
    .await
    .unwrap();
  let after_dedup_len = fs::metadata(dir_bytes.join("wal.log")).unwrap().len();
  assert!(
    after_dedup_len - before_dup_len < 200,
    "expected ByDataId dedup for key 1, got {} B",
    after_dedup_len - before_dup_len
  );

  // Key 5 (exceeded 16 MiB budget) must stay Inline (> 4 MiB) so replay never OOMs or fails.
  let p5 = make_prop(5, 5 * 17, chunk_4m);
  log_bytes
    .append_batch(slice::from_ref(&PersistRecord::Decided {
      slot: Slot(6),
      proposal: p5.clone(),
    }))
    .await
    .unwrap();
  let after_inline_len = fs::metadata(dir_bytes.join("wal.log")).unwrap().len();
  assert!(
    after_inline_len - after_dedup_len > chunk_4m as u64,
    "expected over-budget key 5 to stay inline"
  );
  log_bytes.close().await.unwrap();

  let mut reopen_bytes = HioFsDurableLog::open_bound(current_driver(), dir_bytes.clone(), id_bytes)
    .await
    .unwrap();
  let recs_bytes = reopen_bytes.load().await.unwrap();
  assert_eq!(recs_bytes.len(), 7);
  let PersistRecord::Decided { proposal: dec5, .. } = &recs_bytes[6] else {
    panic!("expected Decided");
  };
  assert_eq!(dec5.payload, p5.payload);
  reopen_bytes.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir_bytes);
}

#[hio::test]
async fn gv10_28_single_frame_over_16mib_within_max_frame_byte_roundtrips_cleanly() {
  let dir = make_tmp_dir("gv10_28_18m");
  let id = WalIdentity::new(28, 3).unwrap();
  let mut log = HioFsDurableLog::open_bound(current_driver(), dir.clone(), id)
    .await
    .unwrap();
  assert!(log.load().await.unwrap().is_empty());

  let big_payload_len = 18 * 1024 * 1024;
  let big_prop = make_prop(1, 0x5A, big_payload_len);
  log
    .append_batch(slice::from_ref(&PersistRecord::Decided {
      slot: Slot(0),
      proposal: big_prop.clone(),
    }))
    .await
    .unwrap();
  log.close().await.unwrap();

  let mut reopen = HioFsDurableLog::open_bound(current_driver(), dir.clone(), id)
    .await
    .unwrap();
  let recs = reopen.load().await.unwrap();
  assert_eq!(recs.len(), 1);
  let PersistRecord::Decided { proposal, .. } = &recs[0] else {
    panic!("expected Decided");
  };
  assert_eq!(proposal.payload, big_prop.payload);
  reopen.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}
