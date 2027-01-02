use std::error::Error as StdError;

use anydb_base::{
  BACKUP_ROOT_FORMAT_VER, BackupManifestError, BackupRootManifest, BackupSlotPin, CAP_DICT_KEY_PIN,
  CAP_KNOWN_MASK, CAP_LOG_SPAN, CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark,
  ShardBackupSpan,
};
use anyframe::{ANYFRAME_HDR_LEN, FrameSpec, INCOMPAT_CANONICAL_STRICT, encode_frame};

fn sample_root() -> BackupRootManifest {
  BackupRootManifest {
    format_ver: BACKUP_ROOT_FORMAT_VER,
    min_reader_ver: BACKUP_ROOT_FORMAT_VER,
    cap_mask: CAP_KNOWN_MASK,
    root_epoch: 2,
    parent_root_epoch: Some(1),
    consistent_read_ts: 2_000,
    cluster_id: 0x5151_0001,
    keyspace_id: 7,
    slot_li: vec![BackupSlotPin {
      name: String::from("repl_a"),
      confirmed_flush_lsn: 41,
      restart_lsn: 39,
    }],
    shard_li: vec![ShardBackupSpan {
      shard_id: 10,
      manifest_seq: 101,
      wal_replay_start_seq: 8,
      wal_retained_min_seq: 4,
      wal_flushed_seq: 9,
      sst_obj_li: vec![String::from("sst/0001"), String::from("sst/0003")],
    }],
    catalog: CatalogWatermark {
      next_phys_table_id: 12,
      next_phys_index_id: 13,
      next_pg_oid: 20_001,
      preserved_phys_id_li: vec![3, 7, 11],
      dict_ver: 9,
      key_ref: String::from("keys/v1"),
    },
  }
}

#[test]
fn backup_root_manifest_roundtrips_anyframe_v1_and_widened_collections()
-> Result<(), Box<dyn StdError>> {
  let mut root = sample_root();
  // Exceed old u16 (65535) limit to prove u32 widening works end-to-end.
  root.catalog.preserved_phys_id_li = (1..=65_537_i64).collect();
  let encoded = root.encode()?;
  assert_eq!(&encoded[..4], b"BKRM");
  assert!(encoded.len() > ANYFRAME_HDR_LEN);
  let decoded = BackupRootManifest::decode(&encoded)?;
  assert_eq!(decoded, root);

  let mut full = sample_root();
  full.parent_root_epoch = None;
  full.shard_li[0].sst_obj_li = vec![String::from("sst/0001")];
  let full_encoded = full.encode()?;
  let full_decoded = BackupRootManifest::decode(&full_encoded)?;
  assert_eq!(full_decoded, full);
  assert_eq!(
    sample_root().incremental_export_objs(Some(&full)),
    vec![String::from("sst/0003")]
  );
  Ok(())
}

#[test]
fn backup_root_manifest_rejects_out_of_range_and_corrupt_frames() -> Result<(), Box<dyn StdError>> {
  let mut bad_ver = sample_root();
  bad_ver.format_ver = 2;
  assert_eq!(
    bad_ver.encode(),
    Err(BackupManifestError::UnsupportedVersion(2))
  );
  let mut bad_min_reader = sample_root();
  bad_min_reader.min_reader_ver = 2;
  assert_eq!(
    bad_min_reader.encode(),
    Err(BackupManifestError::InvalidMinReaderVer {
      min_reader_ver: 2,
      format_ver: 1,
    })
  );
  assert_eq!(
    BackupRootManifest::decode(&[]),
    Err(BackupManifestError::Truncated("backup root truncated"))
  );

  let root = sample_root();
  let encoded = root.encode()?;
  let mut trailing = encoded.clone();
  trailing.push(0);
  assert_eq!(
    BackupRootManifest::decode(&trailing),
    Err(BackupManifestError::TrailingBytes)
  );

  let mut truncated = encoded.clone();
  truncated.pop();
  assert_eq!(
    BackupRootManifest::decode(&truncated),
    Err(BackupManifestError::Truncated("backup root truncated"))
  );

  let mut bad_hdr = encoded.clone();
  bad_hdr[0] = b'X';
  assert_eq!(
    BackupRootManifest::decode(&bad_hdr),
    Err(BackupManifestError::Truncated(
      "backup root header checksum"
    ))
  );

  let mut bad_payload = encoded;
  let last = bad_payload.len() - 1;
  bad_payload[last] ^= 0x01;
  assert_eq!(
    BackupRootManifest::decode(&bad_payload),
    Err(BackupManifestError::Truncated(
      "backup root payload checksum"
    ))
  );

  // Unknown frame version wrapped in valid CRC fails with UnsupportedVersion.
  let mut future_spec = FrameSpec::raw(*b"BKRM", 2);
  future_spec.incompat_flags = INCOMPAT_CANONICAL_STRICT;
  let future_frame = encode_frame(future_spec, b"")?;
  assert_eq!(
    BackupRootManifest::decode(&future_frame),
    Err(BackupManifestError::UnsupportedVersion(2))
  );
  Ok(())
}

#[test]
fn backup_root_manifest_rejects_unknown_caps_and_invalid_wal_or_slot_order()
-> Result<(), Box<dyn StdError>> {
  let mut bad_cap = sample_root();
  bad_cap.cap_mask |= 1 << 4;
  assert!(matches!(
    bad_cap.encode(),
    Err(BackupManifestError::Truncated(_))
  ));

  let mut bad_slot = sample_root();
  bad_slot.slot_li[0].restart_lsn = 42;
  bad_slot.slot_li[0].confirmed_flush_lsn = 41;
  assert!(matches!(
    bad_slot.encode(),
    Err(BackupManifestError::Truncated("backup slot LSN order"))
  ));

  let mut bad_wal = sample_root();
  bad_wal.shard_li[0].wal_retained_min_seq = 10;
  bad_wal.shard_li[0].wal_replay_start_seq = 8;
  assert!(matches!(
    bad_wal.encode(),
    Err(BackupManifestError::Truncated("shard WAL sequence bounds"))
  ));

  let mut bad_wal_gap = sample_root();
  bad_wal_gap.shard_li[0].wal_replay_start_seq = 11;
  bad_wal_gap.shard_li[0].wal_flushed_seq = 9;
  assert!(matches!(
    bad_wal_gap.encode(),
    Err(BackupManifestError::Truncated("shard WAL sequence bounds"))
  ));

  // Verify decode side rejects tampered cap_mask and corrupt large counts without OOM.
  let mut raw_payload = Vec::new();
  raw_payload.extend_from_slice(&1_u16.to_be_bytes());
  raw_payload.extend_from_slice(&1_u16.to_be_bytes());
  raw_payload.extend_from_slice(&(CAP_KNOWN_MASK | (1 << 8)).to_be_bytes());
  let mut bad_cap_spec = FrameSpec::raw(*b"BKRM", 1);
  bad_cap_spec.incompat_flags = INCOMPAT_CANONICAL_STRICT;
  let framed_bad_cap = encode_frame(bad_cap_spec, &raw_payload)?;
  assert!(matches!(
    BackupRootManifest::decode(&framed_bad_cap),
    Err(BackupManifestError::Truncated(_))
  ));

  // Ensure the 4 original capability bits remain intact.
  assert_eq!(
    CAP_KNOWN_MASK,
    CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN
  );
  Ok(())
}

#[test]
fn backup_root_manifest_decode_enforces_anti_oom_keyspace_width_and_invariants()
-> Result<(), Box<dyn StdError>> {
  let frame_payload = |payload: &[u8]| -> Result<Vec<u8>, Box<dyn StdError>> {
    let mut spec = FrameSpec::raw(*b"BKRM", 1);
    spec.incompat_flags = INCOMPAT_CANONICAL_STRICT;
    Ok(encode_frame(spec, payload)?)
  };

  // Valid boundary: wal_replay_start_seq == wal_flushed_seq + 1.
  let mut boundary = sample_root();
  boundary.shard_li[0].wal_flushed_seq = 9;
  boundary.shard_li[0].wal_replay_start_seq = 10;
  let encoded_boundary = boundary.encode()?;
  assert_eq!(BackupRootManifest::decode(&encoded_boundary)?, boundary);

  // wal_flushed_seq == u64::MAX must not wrap on checked_add(1).
  let mut max_flush = sample_root();
  max_flush.shard_li[0].wal_flushed_seq = u64::MAX;
  max_flush.shard_li[0].wal_replay_start_seq = u64::MAX;
  assert_eq!(
    max_flush.encode(),
    Err(BackupManifestError::Truncated("shard WAL sequence bounds"))
  );

  // Decode rejects forged slot_cnt above MAX_MANIFEST_ENTRIES without OOM.
  let mut payload_oom_count = Vec::new();
  payload_oom_count.extend_from_slice(&1_u16.to_be_bytes());
  payload_oom_count.extend_from_slice(&1_u16.to_be_bytes());
  payload_oom_count.extend_from_slice(&CAP_KNOWN_MASK.to_be_bytes());
  payload_oom_count.extend_from_slice(&2_u64.to_be_bytes());
  payload_oom_count.push(0); // parent_root_epoch = None
  payload_oom_count.extend_from_slice(&2_000_u64.to_be_bytes()); // consistent_read_ts
  payload_oom_count.extend_from_slice(&1_u64.to_be_bytes()); // cluster_id
  payload_oom_count.extend_from_slice(&7_u64.to_be_bytes()); // keyspace_id
  payload_oom_count.extend_from_slice(&u32::MAX.to_be_bytes()); // forged slot_cnt
  assert_eq!(
    BackupRootManifest::decode(&frame_payload(&payload_oom_count)?),
    Err(BackupManifestError::EntryCountOverflow(
      "backup root slot list"
    ))
  );

  // Decode rejects keyspace_id > u32::MAX cleanly.
  let mut payload_wide_ks = Vec::new();
  payload_wide_ks.extend_from_slice(&1_u16.to_be_bytes());
  payload_wide_ks.extend_from_slice(&1_u16.to_be_bytes());
  payload_wide_ks.extend_from_slice(&CAP_KNOWN_MASK.to_be_bytes());
  payload_wide_ks.extend_from_slice(&2_u64.to_be_bytes());
  payload_wide_ks.push(0);
  payload_wide_ks.extend_from_slice(&2_000_u64.to_be_bytes());
  payload_wide_ks.extend_from_slice(&1_u64.to_be_bytes());
  payload_wide_ks.extend_from_slice(&(u64::from(u32::MAX) + 1).to_be_bytes());
  assert_eq!(
    BackupRootManifest::decode(&frame_payload(&payload_wide_ks)?),
    Err(BackupManifestError::Truncated(
      "backup root keyspace_id exceeds u32"
    ))
  );

  // Decode rejects invalid parent flag, invalid slot LSN order, and invalid WAL order.
  let mut payload_bad_parent = Vec::new();
  payload_bad_parent.extend_from_slice(&1_u16.to_be_bytes());
  payload_bad_parent.extend_from_slice(&1_u16.to_be_bytes());
  payload_bad_parent.extend_from_slice(&CAP_KNOWN_MASK.to_be_bytes());
  payload_bad_parent.extend_from_slice(&2_u64.to_be_bytes());
  payload_bad_parent.push(2);
  assert_eq!(
    BackupRootManifest::decode(&frame_payload(&payload_bad_parent)?),
    Err(BackupManifestError::InvalidParentFlag)
  );

  let build_framed_with = |restart_lsn: u64,
                           confirmed_flush_lsn: u64,
                           wal_retained_min_seq: u64,
                           wal_replay_start_seq: u64,
                           wal_flushed_seq: u64,
                           key_ref_bytes: &[u8],
                           extra_trailing: &[u8]|
   -> Result<Vec<u8>, Box<dyn StdError>> {
    let mut p = Vec::new();
    p.extend_from_slice(&1_u16.to_be_bytes());
    p.extend_from_slice(&1_u16.to_be_bytes());
    p.extend_from_slice(&CAP_KNOWN_MASK.to_be_bytes());
    p.extend_from_slice(&2_u64.to_be_bytes());
    p.push(0);
    p.extend_from_slice(&2_000_u64.to_be_bytes());
    p.extend_from_slice(&1_u64.to_be_bytes());
    p.extend_from_slice(&7_u64.to_be_bytes());
    p.extend_from_slice(&1_u32.to_be_bytes()); // slot_cnt
    p.extend_from_slice(&6_u32.to_be_bytes());
    p.extend_from_slice(b"repl_a");
    p.extend_from_slice(&confirmed_flush_lsn.to_be_bytes());
    p.extend_from_slice(&restart_lsn.to_be_bytes());
    p.extend_from_slice(&1_u32.to_be_bytes()); // shard_cnt
    p.extend_from_slice(&10_u64.to_be_bytes());
    p.extend_from_slice(&101_u64.to_be_bytes());
    p.extend_from_slice(&wal_replay_start_seq.to_be_bytes());
    p.extend_from_slice(&wal_retained_min_seq.to_be_bytes());
    p.extend_from_slice(&wal_flushed_seq.to_be_bytes());
    p.extend_from_slice(&0_u32.to_be_bytes()); // obj_cnt
    p.extend_from_slice(&12_i64.to_be_bytes());
    p.extend_from_slice(&13_i64.to_be_bytes());
    p.extend_from_slice(&20_001_u32.to_be_bytes());
    p.extend_from_slice(&0_u32.to_be_bytes()); // preserved_cnt
    p.extend_from_slice(&9_u64.to_be_bytes());
    let key_len = u32::try_from(key_ref_bytes.len())?;
    p.extend_from_slice(&key_len.to_be_bytes());
    p.extend_from_slice(key_ref_bytes);
    p.extend_from_slice(extra_trailing);
    frame_payload(&p)
  };

  assert_eq!(
    BackupRootManifest::decode(&build_framed_with(50, 40, 4, 8, 9, b"keys/v1", b"")?),
    Err(BackupManifestError::Truncated("backup slot LSN order"))
  );
  assert_eq!(
    BackupRootManifest::decode(&build_framed_with(39, 41, 10, 8, 9, b"keys/v1", b"")?),
    Err(BackupManifestError::Truncated("shard WAL sequence bounds"))
  );
  assert_eq!(
    BackupRootManifest::decode(&build_framed_with(39, 41, 4, 11, 9, b"keys/v1", b"")?),
    Err(BackupManifestError::Truncated("shard WAL sequence bounds"))
  );
  assert_eq!(
    BackupRootManifest::decode(&build_framed_with(39, 41, 4, 8, 9, b"\xff\xfe", b"")?),
    Err(BackupManifestError::InvalidUtf8(
      "backup root key reference"
    ))
  );
  assert_eq!(
    BackupRootManifest::decode(&build_framed_with(39, 41, 4, 8, 9, b"keys/v1", b"\x00")?),
    Err(BackupManifestError::TrailingBytes)
  );
  Ok(())
}
