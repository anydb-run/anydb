//! Quantitative regression tests for SF19 (aligned 64-byte chained CRC32C WAL frames,
//! `SAME_AS_FIRST`/`SAME_AS_AGG` fast-path compression, cluster/replica identity rejection,
//! and 4 KiB `AlignedBuf` streaming recovery with zeroed tail slots).

use core::slice::from_ref;
use std::{
  env,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, FrameSpec, FsDurableLog, WAL_FRAME_HEADER_LEN, WalFrameHeader,
  WalIdentity, WitnessDriver, decode_checkpoint_with, decode_wal_stream_with, encode_wal_frame,
  inspect_frame_identity,
};
use anydb_mock_cluster::CrashableMemLog;
use crc32c_simd::crc32c;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, PersistRecord, Proposal, Register, Slot, ValueKey};
use zerocopy::{FromBytes, IntoBytes, little_endian::U32};

fn wid(cluster_id: u64, replica_id: u64) -> WalIdentity {
  WalIdentity::new(cluster_id, replica_id).unwrap()
}

fn reg_rec(slot: u64, register: Register) -> PersistRecord {
  PersistRecord::Register {
    slot: Slot(slot),
    cfg_epoch: 0,
    register,
  }
}

fn frame_with(
  epoch: u64,
  frame_seq: u64,
  parent_crc: u32,
  identity: WalIdentity,
  is_checkpoint: bool,
  recs: &[PersistRecord],
) -> (Vec<u8>, u32) {
  let spec = FrameSpec {
    epoch,
    frame_seq,
    parent_crc,
    identity,
    is_checkpoint,
  };
  encode_wal_frame(spec, recs).unwrap()
}

fn rehash_hdr(buf: &mut [u8], mutate: impl FnOnce(&mut WalFrameHeader)) {
  let mut hdr = WalFrameHeader::read_from_bytes(&buf[..WAL_FRAME_HEADER_LEN]).unwrap();
  mutate(&mut hdr);
  buf[..WAL_FRAME_HEADER_LEN].copy_from_slice(hdr.as_bytes());
  let payload_crc = crc32c(&buf[24..]);
  hdr.payload_crc = U32::new(payload_crc);
  buf[..WAL_FRAME_HEADER_LEN].copy_from_slice(hdr.as_bytes());
  let hdr_crc = crc32c(&buf[..20]);
  hdr.hdr_crc = U32::new(hdr_crc);
  buf[..WAL_FRAME_HEADER_LEN].copy_from_slice(hdr.as_bytes());
}

fn encode_frame(epoch: u64, records: &[PersistRecord]) -> Result<Vec<u8>, DriverErr> {
  encode_wal_frame(
    FrameSpec {
      epoch,
      is_checkpoint: true,
      ..FrameSpec::default()
    },
    records,
  )
  .map(|(bytes, _)| bytes)
}

/// Decodes a checkpoint frame carrying the default unbound zero identity.
fn decode_checkpoint(bytes: &[u8]) -> Result<(u64, Vec<PersistRecord>), DriverErr> {
  decode_checkpoint_with(bytes, WalIdentity::default())
}

fn test_cfg(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 4,
    heartbeat_tick: 2,
    max_payload_byte: 64 * 1024,
  }
}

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

  let fast_rec = reg_rec(0, fast_reg.clone());
  let dup2_rec = reg_rec(0, dup2_reg);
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

  let fast3_rec = reg_rec(0, fast3_reg);
  let dup3_rec = reg_rec(0, dup3_reg);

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
    reg_rec(1, agg_alias_reg),
    reg_rec(2, first_alias_reg),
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
  let (f0, c0) = frame_with(0, 0, 0, id_a, false, &[PersistRecord::Incarnation(1)]);
  let (mut f1, _) = frame_with(0, 1, c0, id_a, false, &[PersistRecord::Seq { next_seq: 2 }]);
  rehash_hdr(&mut f1, |hdr| hdr.parent_crc = U32::new(c0 ^ 1));

  let mut stream = Vec::with_capacity(f0.len() + f1.len());
  stream.extend_from_slice(&f0);
  stream.extend_from_slice(&f1);
  assert!(matches!(
    decode_wal_stream_with(&stream, 0, id_a),
    Err(DriverErr::CorruptRecord(_))
  ));

  // Non-zero reserved byte must also fail immediately.
  let mut bad_res = f0.clone();
  bad_res[61] = 1;
  rehash_hdr(&mut bad_res, |_| {});
  assert!(matches!(
    decode_wal_stream_with(&bad_res, 0, id_a),
    Err(DriverErr::CorruptRecord(_))
  ));

  // Unknown AnyFrame incompat_flags bit must fail immediately even with valid hdr_crc.
  let mut bad_incompat = f0;
  bad_incompat[11] |= 0x80;
  rehash_hdr(&mut bad_incompat, |_| {});
  assert!(matches!(
    decode_wal_stream_with(&bad_incompat, 0, id_a),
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
    log.append_batch(&[reg_rec(seq - 1, reg)]).await.unwrap();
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

#[test]
fn sf19_wal_identity_half_zero_and_inspection_checks() {
  assert_eq!(WalIdentity::new(0, 0), None);
  assert_eq!(WalIdentity::new(0, 1), None);
  assert_eq!(WalIdentity::new(1, 0), None);
  let bound = WalIdentity::new(42, 7).unwrap();
  assert!(bound.is_bound());
  assert!(!bound.is_unbound());
  assert!(WalIdentity::default().is_unbound());
  assert!(!WalIdentity::default().is_bound());

  let half_a = WalIdentity {
    cluster_id: 0,
    replica_id: 1,
  };
  let half_b = WalIdentity {
    cluster_id: 1,
    replica_id: 0,
  };
  let recs = [PersistRecord::Seq { next_seq: 5 }];
  for bad_id in [half_a, half_b] {
    assert!(matches!(
      encode_wal_frame(
        FrameSpec {
          identity: bad_id,
          ..FrameSpec::default()
        },
        &recs,
      ),
      Err(DriverErr::InvalidState(_))
    ));
    assert!(matches!(
      decode_wal_stream_with(&[], 0, bad_id),
      Err(DriverErr::InvalidState(_))
    ));
  }

  let (legacy_ckpt, _) = frame_with(1, 0, 0, WalIdentity::default(), true, &recs);
  assert!(matches!(
    decode_checkpoint_with(&legacy_ckpt, half_a),
    Err(DriverErr::InvalidState(_))
  ));
  assert!(matches!(
    decode_checkpoint_with(&legacy_ckpt, bound),
    Err(DriverErr::CorruptRecord(_))
  ));

  assert_eq!(inspect_frame_identity(&[]).unwrap(), None);
  assert_eq!(
    inspect_frame_identity(&[0_u8; WAL_FRAME_HEADER_LEN]).unwrap(),
    None
  );
  assert_eq!(
    inspect_frame_identity(&legacy_ckpt).unwrap(),
    Some(WalIdentity::default())
  );
  assert!(matches!(
    inspect_frame_identity(&legacy_ckpt[..16]),
    Err(DriverErr::CorruptRecord(_))
  ));
}

#[hio::test]
async fn sf19_driver_open_bound_and_open_learner_bound_reject_unbound_half_zero_and_mismatch() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg1 = test_cfg(NodeId(1), &members);
  let learner_cfg = test_cfg(NodeId(4), &members);

  let half_a = WalIdentity {
    cluster_id: 0,
    replica_id: 1,
  };
  let half_b = WalIdentity {
    cluster_id: 10,
    replica_id: 0,
  };
  let (wrong_rep, right_rep, learner_id) = (wid(10, 2), wid(10, 1), wid(10, 4));

  for bad_log in [
    CrashableMemLog::new(),
    CrashableMemLog::new().with_identity(half_a),
    CrashableMemLog::new().with_identity(half_b),
    CrashableMemLog::new().with_identity(wrong_rep),
  ] {
    assert!(matches!(
      WitnessDriver::open_bound(cfg1.clone(), bad_log.clone(), 0).await,
      Err(DriverErr::InvalidState(_))
    ));
    assert!(matches!(
      WitnessDriver::open_learner_bound(learner_cfg.clone(), bad_log, 0).await,
      Err(DriverErr::InvalidState(_))
    ));
  }

  let mut drv = WitnessDriver::open_bound(cfg1, CrashableMemLog::new().with_identity(right_rep), 0)
    .await
    .unwrap();
  let _ = drv.propose(b"bound-ok".to_vec()).await.unwrap();

  let learner_drv = WitnessDriver::open_learner_bound(
    learner_cfg,
    CrashableMemLog::new().with_identity(learner_id),
    0,
  )
  .await
  .unwrap();
  assert_eq!(learner_drv.log().identity(), learner_id);
}

#[hio::test]
async fn sf19_empty_dir_anchor_prevents_cross_cluster_or_replica_rebind() {
  let dir = make_tmp_dir("empty_anchor");
  let id_a = WalIdentity::new(100, 1).unwrap();
  let id_other_cluster = WalIdentity::new(200, 1).unwrap();
  let id_other_replica = WalIdentity::new(100, 2).unwrap();

  let mut log = FsDurableLog::open_bound_current(dir.clone(), id_a)
    .await
    .unwrap();
  assert!(log.load().await.unwrap().is_empty());
  let anchor_path = dir.join("witness.id");
  let anchor_bytes = fs::read(&anchor_path).unwrap();
  assert_eq!(anchor_bytes.len(), 40);
  assert_eq!(&anchor_bytes[..4], b"QPXI");
  log.close().await.unwrap();

  // Stale temp anchor must be cleaned without disrupting the committed anchor.
  fs::write(dir.join("witness.id.tmp"), b"stale").unwrap();
  assert!(matches!(
    FsDurableLog::open_bound_current(dir.clone(), id_other_cluster).await,
    Err(DriverErr::CorruptRecord(_))
  ));
  assert!(matches!(
    FsDurableLog::open_bound_current(dir.clone(), id_other_replica).await,
    Err(DriverErr::CorruptRecord(_))
  ));
  let mut same_log = FsDurableLog::open_bound_current(dir.clone(), id_a)
    .await
    .unwrap();
  assert!(!dir.join("witness.id.tmp").exists());
  assert!(same_log.load().await.unwrap().is_empty());

  // Tampering witness.id after open is caught by load(), and tampering before open is rejected.
  let mut tampered = anchor_bytes.clone();
  tampered[10] ^= 0xFF;
  fs::write(&anchor_path, &tampered).unwrap();
  assert!(matches!(
    same_log.load().await,
    Err(DriverErr::CorruptRecord(_))
  ));
  same_log.close().await.unwrap();

  assert!(matches!(
    FsDurableLog::open_bound_current(dir.clone(), id_a).await,
    Err(DriverErr::CorruptRecord(_))
  ));

  // Missing witness.id on an open_bound handle is caught by load().
  fs::write(&anchor_path, &anchor_bytes).unwrap();
  let mut checked = FsDurableLog::open_bound_current(dir.clone(), id_a)
    .await
    .unwrap();
  fs::remove_file(&anchor_path).unwrap();
  assert!(matches!(
    checked.load().await,
    Err(DriverErr::InvalidState(_))
  ));
  checked.close().await.unwrap();

  // QPXI with valid CRC but unknown incompat_flags, unsupported format_ver, or unbound (0,0) fails closed.
  let re_crc_qpxi = |buf: &mut [u8]| {
    let pcrc = crc32c(&buf[24..]);
    buf[16..20].copy_from_slice(&pcrc.to_le_bytes());
    let hcrc = crc32c(&buf[..20]);
    buf[20..24].copy_from_slice(&hcrc.to_le_bytes());
  };
  let mut bad_incompat_id = anchor_bytes.clone();
  bad_incompat_id[11] |= 0x80;
  re_crc_qpxi(&mut bad_incompat_id);
  fs::write(&anchor_path, &bad_incompat_id).unwrap();
  assert!(matches!(
    FsDurableLog::open_bound_current(dir.clone(), id_a).await,
    Err(DriverErr::CorruptRecord(_))
  ));

  let mut bad_ver_id = anchor_bytes.clone();
  bad_ver_id[4..6].copy_from_slice(&2_u16.to_le_bytes());
  re_crc_qpxi(&mut bad_ver_id);
  fs::write(&anchor_path, &bad_ver_id).unwrap();
  assert!(matches!(
    FsDurableLog::open_bound_current(dir.clone(), id_a).await,
    Err(DriverErr::CorruptRecord(_))
  ));

  let mut unbound_id = anchor_bytes;
  unbound_id[24..40].fill(0);
  re_crc_qpxi(&mut unbound_id);
  fs::write(&anchor_path, &unbound_id).unwrap();
  assert!(matches!(
    FsDurableLog::open_bound_current(dir.clone(), id_a).await,
    Err(DriverErr::CorruptRecord(_))
  ));

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn sf19_legacy_unbound_dir_is_rejected_by_bound_open() {
  let dir = make_tmp_dir("legacy_unbound");
  let members = [NodeId(1)];
  let cfg = test_cfg(NodeId(1), &members);
  let id_a = WalIdentity::new(555, 1).unwrap();
  let id_other_cluster = WalIdentity::new(666, 1).unwrap();
  let id_other_replica = WalIdentity::new(555, 2).unwrap();

  // Populate a legacy (0,0) checkpoint + multi-frame chained WAL.
  {
    let log = FsDurableLog::open_current(dir.clone()).await.unwrap();
    let mut drv = WitnessDriver::open(cfg.clone(), log, 0).await.unwrap();
    let _ = drv.propose(b"slot-0".to_vec()).await.unwrap();
    let _ = drv
      .compact_through(Slot(0), b"snap-0".to_vec())
      .await
      .unwrap();
    let _ = drv.propose(b"slot-1".to_vec()).await.unwrap();
    let _ = drv.propose(b"slot-2".to_vec()).await.unwrap();
    assert_eq!(drv.committed_slot(), Some(Slot(2)));
  }

  // open_bound refuses legacy (0,0) auto-claim and leaves no witness.id.
  assert!(matches!(
    FsDurableLog::open_bound_current(dir.clone(), id_a).await,
    Err(DriverErr::InvalidState(_))
  ));
  assert!(!dir.join("witness.id").exists());

  let ckpt_path = dir.join("checkpoint.bin");
  let wal_path = dir.join("wal.log");
  let orig_ckpt = fs::read(&ckpt_path).unwrap();
  let orig_wal = fs::read(&wal_path).unwrap();

  // No bound identity can claim the legacy directory, and original files stay untouched.
  assert!(matches!(
    FsDurableLog::open_bound_current(dir.clone(), id_other_cluster).await,
    Err(DriverErr::InvalidState(_))
  ));
  assert!(matches!(
    FsDurableLog::open_bound_current(dir.clone(), id_other_replica).await,
    Err(DriverErr::InvalidState(_))
  ));
  assert_eq!(fs::read(&ckpt_path).unwrap(), orig_ckpt);
  assert_eq!(fs::read(&wal_path).unwrap(), orig_wal);
  assert!(!dir.join("witness.id").exists());

  let _ = fs::remove_dir_all(&dir);
}

type FsDrv = WitnessDriver<FsDurableLog>;

fn copy_dir_files(src: &Path, dst: &Path) {
  fs::create_dir_all(dst).unwrap();
  for ent in fs::read_dir(src).unwrap() {
    let ent = ent.unwrap();
    if ent.path().is_file() {
      fs::copy(ent.path(), dst.join(ent.file_name())).unwrap();
    }
  }
}

async fn reject_mount(cfg: ConsensusCfg, dir: &Path, id: WalIdentity, learner: bool) {
  let opened = FsDurableLog::open_current(dir.to_path_buf()).await;
  let log = opened.unwrap().with_identity(id);
  let res = if learner {
    WitnessDriver::open_learner_bound(cfg, log, 0).await
  } else {
    WitnessDriver::open_bound(cfg, log, 0).await
  };
  assert!(matches!(res, Err(DriverErr::CorruptRecord(_))));
}

async fn bound_drv(cfg: ConsensusCfg, dir: PathBuf, id: WalIdentity, tick: u64) -> FsDrv {
  let log = FsDurableLog::open_bound_current(dir, id).await.unwrap();
  WitnessDriver::open_bound(cfg, log, tick).await.unwrap()
}

#[hio::test]
async fn sf19_isolated_two_cluster_copy_mount_rejects_before_ready_while_own_reopen_preserves_progress()
 {
  // Each cluster runs a single-voter set so it commits locally; only its WalIdentity differs.
  let cfg_a2 = test_cfg(NodeId(2), &[NodeId(2)]);
  let cfg_a3 = test_cfg(NodeId(3), &[NodeId(3)]);
  let learner_cfg = test_cfg(NodeId(4), &[NodeId(2)]);
  let (id_a, id_a_learner, id_a_wrong_rep) = (wid(1001, 2), wid(1001, 4), wid(1001, 3));
  let (id_b, id_b_learner) = (wid(2002, 2), wid(2002, 4));
  let (dir_a, dir_b) = (make_tmp_dir("iso_a"), make_tmp_dir("iso_b"));
  let (own_dir, xb_dir) = (make_tmp_dir("iso_own"), make_tmp_dir("iso_xb"));
  let wal_dir = make_tmp_dir("iso_wal");

  // Cluster A: compacted snapshot at slot 0 plus two chained commits.
  let mut drv = bound_drv(cfg_a2.clone(), dir_a.clone(), id_a, 0).await;
  let _ = drv.propose(b"slot-a0".to_vec()).await.unwrap();
  let _ = drv.compact_through(Slot(0), b"s0".to_vec()).await.unwrap();
  let _ = drv.propose(b"slot-a1".to_vec()).await.unwrap();
  let _ = drv.propose(b"slot-a2".to_vec()).await.unwrap();
  assert_eq!(drv.committed_slot(), Some(Slot(2)));
  let mut drv = bound_drv(cfg_a2.clone(), dir_b.clone(), id_b, 0).await;
  let _ = drv.propose(b"slot-b0".to_vec()).await.unwrap();
  assert_eq!(drv.committed_slot(), Some(Slot(0)));
  // Own-cluster copy keeps the snapshot, both commits, and the chained WAL sequence.
  copy_dir_files(&dir_a, &own_dir);
  let mut own = bound_drv(cfg_a2.clone(), own_dir.clone(), id_a, 5).await;
  let out = own.drain_recovered();
  assert_eq!(out.installed_snapshots[0].through_slot, Slot(0));
  let out_li: Vec<&[u8]> = out.commits.iter().map(|c| c.payload.as_slice()).collect();
  assert_eq!(out_li, [b"slot-a1".as_slice(), b"slot-a2".as_slice()]);
  assert_eq!(own.committed_slot(), Some(Slot(2)));
  // Two recovered commit frames plus one startup incarnation frame persisted by WitnessDriver::open_inner.
  assert_eq!(own.log().wal_next_seq(), 3);
  drop(own);
  // Foreign copies are rejected before ready, even after witness.id removal.
  copy_dir_files(&dir_a, &xb_dir);
  let ckpt = fs::read(xb_dir.join("checkpoint.bin")).unwrap();
  assert_eq!(inspect_frame_identity(&ckpt).unwrap(), Some(id_a));
  let bound = FsDurableLog::open_bound_current(xb_dir.clone(), id_b).await;
  assert!(matches!(bound, Err(DriverErr::CorruptRecord(_))));
  fs::remove_file(xb_dir.join("witness.id")).unwrap();
  let bound = FsDurableLog::open_bound_current(xb_dir.clone(), id_b).await;
  assert!(matches!(bound, Err(DriverErr::CorruptRecord(_))));
  assert!(!xb_dir.join("witness.id").exists());
  reject_mount(cfg_a2.clone(), &xb_dir, id_b, false).await;
  reject_mount(learner_cfg.clone(), &xb_dir, id_b_learner, true).await;
  reject_mount(cfg_a3, &dir_a, id_a_wrong_rep, false).await;
  reject_mount(learner_cfg, &dir_a, id_a_learner, true).await;
  // Legacy unbound (0,0) WAL-only directory rejects bound open.
  let log = FsDurableLog::open_current(wal_dir.clone()).await.unwrap();
  let mut drv = WitnessDriver::open(cfg_a2.clone(), log, 0).await.unwrap();
  let _ = drv.propose(b"wal-0".to_vec()).await.unwrap();
  let _ = drv.propose(b"wal-1".to_vec()).await.unwrap();
  drop(drv);
  let bound = FsDurableLog::open_bound_current(wal_dir.clone(), id_a).await;
  assert!(matches!(bound, Err(DriverErr::InvalidState(_))));
  assert!(!wal_dir.join("witness.id").exists());

  for dir in [dir_a, dir_b, own_dir, xb_dir, wal_dir] {
    let _ = fs::remove_dir_all(dir);
  }
}
