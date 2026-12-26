//! Quantitative regression tests for SF19 (aligned 64-byte chained CRC32C WAL frames,
//! `SAME_AS_FIRST`/`SAME_AS_AGG` fast-path compression, cluster/replica identity rejection,
//! and 4 KiB `AlignedBuf` streaming recovery with zeroed tail slots).

use core::slice::from_ref;
use std::{
  env,
  fs::{self, OpenOptions},
  io::Write,
  mem::size_of,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  CrashableMemLog, DriverErr, DurableLog, FrameSpec, FsDurableLog, WAL_FRAME_HEADER_LEN,
  WalFrameHeader, WalIdentity, decode_checkpoint, decode_wal_stream_with, encode_frame,
  encode_wal_frame,
};
use crc32c_simd::crc32c;
use memento_hash::NodeId;
use quepaxa_io::{PersistRecord, Proposal, Register, Slot, ValueKey};
use zerocopy::{FromBytes, IntoBytes, little_endian::U32};

fn make_tmp_dir(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u128, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("sf19_{tag}_{}_{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).unwrap();
  dir
}

fn sample_prop(seq: u64, fill: u8, len: usize) -> Proposal {
  let payload = (0..len)
    .map(|i| {
      fill
        .wrapping_add((seq as u8).wrapping_mul(13))
        .wrapping_add((i as u8).wrapping_mul(31))
        .wrapping_add(((i >> 8) as u8).wrapping_mul(17))
    })
    .collect();
  Proposal {
    priority: 100 + seq,
    key: ValueKey {
      origin: NodeId(1),
      incarnation: 1,
      seq,
    },
    payload,
  }
}

#[test]
fn sf19_fast_path_register_wal_shrinks_by_over_50_percent_and_roundtrips() {
  assert_eq!(size_of::<WalFrameHeader>(), WAL_FRAME_HEADER_LEN);
  assert_eq!(WAL_FRAME_HEADER_LEN, 64);

  let payload_len = 2048;
  let prop = sample_prop(1, 0xAB, payload_len);

  // Step-1 fast-path register: first == agg (saves one full payload copy via SameAsFirst).
  let mut fast_reg = Register::default();
  assert!(fast_reg.record(1, prop.clone()));
  assert!(fast_reg.agg_matches_first());

  let mut dup2_reg = Register::default();
  assert!(dup2_reg.record(1, prop.clone()));
  assert!(dup2_reg.record(1, sample_prop(2, 0xCD, payload_len)));
  assert!(!dup2_reg.agg_matches_first());

  let fast_rec = PersistRecord::Register {
    slot: Slot(0),
    cfg_epoch: 0,
    register: fast_reg.clone(),
  };
  let dup2_rec = PersistRecord::Register {
    slot: Slot(0),
    cfg_epoch: 0,
    register: dup2_reg,
  };
  let fast2_frame = encode_frame(0, from_ref(&fast_rec)).unwrap();
  let dup2_frame = encode_frame(0, from_ref(&dup2_rec)).unwrap();
  assert!(
    dup2_frame.len().saturating_sub(fast2_frame.len()) >= payload_len,
    "step-1 SameAsFirst WAL ({} B) must omit >= {} B vs 2-payload baseline ({} B)",
    fast2_frame.len(),
    payload_len,
    dup2_frame.len()
  );

  // Full 3-slot fast-path register (first == agg == prev_agg) vs 3 distinct 2048B proposals: >=50% shrink.
  let fast3_reg = Register {
    step: 2,
    first: Some(prop.clone()),
    agg: Some(prop.clone()),
    prev_agg: Some(prop),
  };
  assert!(fast3_reg.agg_matches_first());
  assert!(fast3_reg.prev_agg_matches_first());

  let dup3_reg = Register {
    step: 2,
    first: Some(sample_prop(1, 0xAB, payload_len)),
    agg: Some(sample_prop(2, 0xCD, payload_len)),
    prev_agg: Some(sample_prop(3, 0xEF, payload_len)),
  };
  assert!(!dup3_reg.agg_matches_first());
  assert!(!dup3_reg.prev_agg_matches_first());
  assert!(!dup3_reg.prev_agg_matches_agg());

  let fast3_rec = PersistRecord::Register {
    slot: Slot(0),
    cfg_epoch: 0,
    register: fast3_reg,
  };
  let dup3_rec = PersistRecord::Register {
    slot: Slot(0),
    cfg_epoch: 0,
    register: dup3_reg,
  };

  let fast_frame = encode_frame(0, from_ref(&fast3_rec)).unwrap();
  let dup_frame = encode_frame(0, from_ref(&dup3_rec)).unwrap();
  assert!(
    fast_frame.len().saturating_mul(2) <= dup_frame.len(),
    "fast-path register WAL ({} B) must shrink by >=50% vs 3-payload baseline ({} B)",
    fast_frame.len(),
    dup_frame.len()
  );

  // Round-trip verifies SameAsFirst and SameAsAgg restore identical Register state.
  let mut agg_alias_reg = Register {
    step: 2,
    first: Some(sample_prop(10, 0x11, 256)),
    agg: Some(sample_prop(11, 0x22, 256)),
    prev_agg: None,
  };
  agg_alias_reg.prev_agg = agg_alias_reg.agg.clone();
  assert!(agg_alias_reg.prev_agg_matches_agg());

  let mut first_alias_reg = Register {
    step: 2,
    first: Some(sample_prop(12, 0x33, 256)),
    agg: Some(sample_prop(13, 0x44, 256)),
    prev_agg: None,
  };
  first_alias_reg.prev_agg = first_alias_reg.first.clone();
  assert!(first_alias_reg.prev_agg_matches_first());

  let recs = vec![
    fast_rec,
    PersistRecord::Register {
      slot: Slot(1),
      cfg_epoch: 0,
      register: agg_alias_reg,
    },
    PersistRecord::Register {
      slot: Slot(2),
      cfg_epoch: 0,
      register: first_alias_reg,
    },
  ];
  let encoded = encode_frame(3, &recs).unwrap();
  let (ep, decoded) = decode_checkpoint(&encoded).unwrap();
  assert_eq!(ep, 3);
  assert_eq!(decoded, recs);
}

#[hio::test]
async fn sf19_rejects_cross_cluster_replica_mismatch_and_broken_parent_crc_chain() {
  let id_a = WalIdentity {
    cluster_id: 101,
    replica_id: 1,
  };
  let id_other_cluster = WalIdentity {
    cluster_id: 202,
    replica_id: 1,
  };
  let id_other_replica = WalIdentity {
    cluster_id: 101,
    replica_id: 2,
  };

  let mut log = CrashableMemLog::new().with_identity(id_a);
  log.load().await.unwrap();
  log
    .append_batch(&[PersistRecord::Incarnation(1)])
    .await
    .unwrap();
  log
    .append_batch(&[PersistRecord::Seq { next_seq: 9 }])
    .await
    .unwrap();

  // Cross-cluster and cross-replica mounts fail immediately at header verification.
  let mut wrong_cluster = log.reboot().with_identity(id_other_cluster);
  assert!(matches!(
    wrong_cluster.load().await,
    Err(DriverErr::CorruptRecord(_))
  ));
  let mut wrong_replica = log.reboot().with_identity(id_other_replica);
  assert!(matches!(
    wrong_replica.load().await,
    Err(DriverErr::CorruptRecord(_))
  ));

  // Build two chained frames, then break parent_crc on frame 1 (recomputing hdr_crc).
  let (f0, c0) = encode_wal_frame(
    FrameSpec {
      epoch: 0,
      frame_seq: 0,
      parent_crc: 0,
      identity: id_a,
      is_checkpoint: false,
    },
    &[PersistRecord::Incarnation(1)],
  )
  .unwrap();
  let (mut f1, _) = encode_wal_frame(
    FrameSpec {
      epoch: 0,
      frame_seq: 1,
      parent_crc: c0,
      identity: id_a,
      is_checkpoint: false,
    },
    &[PersistRecord::Seq { next_seq: 2 }],
  )
  .unwrap();

  let mut hdr1 = WalFrameHeader::read_from_bytes(&f1[..WAL_FRAME_HEADER_LEN]).unwrap();
  hdr1.parent_crc = U32::new(c0 ^ 1);
  let new_hdr_crc = crc32c(&hdr1.as_bytes()[..60]);
  hdr1.hdr_crc = U32::new(new_hdr_crc);
  f1[..WAL_FRAME_HEADER_LEN].copy_from_slice(hdr1.as_bytes());

  let mut stream = Vec::with_capacity(f0.len() + f1.len());
  stream.extend_from_slice(&f0);
  stream.extend_from_slice(&f1);
  assert!(matches!(
    decode_wal_stream_with(&stream, 0, id_a),
    Err(DriverErr::CorruptRecord(_))
  ));

  // Non-zero reserved byte must also fail immediately.
  let mut bad_res = f0.clone();
  bad_res[55] = 1;
  let mut hdr0 = WalFrameHeader::read_from_bytes(&bad_res[..WAL_FRAME_HEADER_LEN]).unwrap();
  let res_crc = crc32c(&hdr0.as_bytes()[..60]);
  hdr0.hdr_crc = U32::new(res_crc);
  bad_res[..WAL_FRAME_HEADER_LEN].copy_from_slice(hdr0.as_bytes());
  assert!(matches!(
    decode_wal_stream_with(&bad_res, 0, id_a),
    Err(DriverErr::CorruptRecord(_))
  ));
}

#[hio::test]
async fn sf19_aligned_4k_streaming_recovery_handles_multi_window_and_zero_tail_slots() {
  let dir = make_tmp_dir("aligned_zero_tail");
  let id = WalIdentity {
    cluster_id: 77,
    replica_id: 3,
  };

  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  assert!(log.load().await.unwrap().is_empty());

  // Append 5 records totaling > 12 KiB so replay spans multiple 4 KiB AlignedBuf reads.
  for seq in 1..=5_u64 {
    let mut reg = Register::default();
    reg.record(1, sample_prop(seq, (seq as u8) + 0x10, 2600));
    log
      .append_batch(&[PersistRecord::Register {
        slot: Slot(seq - 1),
        cfg_epoch: 0,
        register: reg,
      }])
      .await
      .unwrap();
  }
  assert_eq!(log.wal_next_seq(), 5);
  log.close().await.unwrap();

  // Simulate pre-allocated 8 KiB zero ring slots appended to the WAL file.
  let wal_path = dir.join("wal.log");
  {
    let mut file = OpenOptions::new().append(true).open(&wal_path).unwrap();
    file.write_all(&vec![0_u8; 8192]).unwrap();
    file.sync_all().unwrap();
  }

  let mut reopened = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  let recs = reopened.load().await.unwrap();
  assert_eq!(recs.len(), 5);
  assert_eq!(reopened.wal_next_seq(), 5);

  // Subsequent append writes cleanly starting at the zeroed slot and preserves chain sequence.
  reopened
    .append_batch(&[PersistRecord::Seq { next_seq: 99 }])
    .await
    .unwrap();
  assert_eq!(reopened.wal_next_seq(), 6);
  reopened.close().await.unwrap();

  let mut final_log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  let final_recs = final_log.load().await.unwrap();
  assert_eq!(final_recs.len(), 6);
  assert!(matches!(
    final_recs.last(),
    Some(PersistRecord::Seq { next_seq: 99 })
  ));
  final_log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}
