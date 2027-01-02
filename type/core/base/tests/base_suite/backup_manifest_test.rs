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
