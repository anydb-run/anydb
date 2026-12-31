//! Regression tests for GV1_27 indexed edit validation and checkpoint limits, plus GV4_31 strict
//! SST key-domain bits.

use core::error::Error;

use anydb_kv_format::{
  Crc32cHasher, DEFAULT_MAX_MANIFEST_CHECKPOINTS, FORMAT_VER, FilterKeyDomain, FormatErr,
  MANIFEST_MAGIC, Manifest, ManifestCheckpoint, ManifestLimits, SstMeta, VERSION_EDIT_MAGIC,
  VersionEdit, apply_version_edit_indexed, decode_manifest, decode_version_edit, encode_manifest,
  encode_version_edit, validate_edit_against_indexed,
};
use ihash::{HashSet, HashSetExt};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn mvcc_key(user: &[u8], byte: u8) -> Vec<u8> {
  let mut out = Vec::with_capacity(user.len() + 13);
  out.extend_from_slice(user);
  out.extend_from_slice(&[byte; 13]);
  out
}

/// Frames an `icode` payload without running Manifest validation, so decode paths can be probed.
fn frame_bytes(magic: [u8; 4], payload: &[u8]) -> Vec<u8> {
  let mut hdr = [0_u8; 10];
  hdr[0..4].copy_from_slice(&magic);
  hdr[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  hdr[6..10].copy_from_slice(&(payload.len() as u32).to_le_bytes());
  let mut h = Crc32cHasher::new();
  h.update(&hdr);
  h.update(payload);
  let mut out = hdr.to_vec();
  out.extend_from_slice(&h.finalize().to_le_bytes());
  out.extend_from_slice(payload);
  out
}

#[test]
fn indexed_edit_validates_declared_mvcc_domain_and_enforces_checkpoint_cap() -> TestResult {
  let tagged = SstMeta::new(
    1,
    1,
    mvcc_key(b"0", 0x00),
    mvcc_key(b"00", 0x00),
    1024,
    4,
    FilterKeyDomain::UserKeyPrefix,
  );
  let mut manifest = Manifest {
    shard_id: 7,
    epoch: 1,
    edit_seq: 1,
    next_sst_id: 2,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![tagged],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let mut live_ids = HashSet::with_capacity(2);
  live_ids.insert(1);

  // Under FullKey, `a` + [0xff; 13] sorts after `ab` + [0x00; 13], whereas UserKeyPrefix compares
  // `a` < `ab`. Bounds are therefore validated in the key domain declared by the table itself.
  let added = SstMeta::new(
    2,
    0,
    mvcc_key(b"a", 0xff),
    mvcc_key(b"ab", 0x00),
    2048,
    8,
    FilterKeyDomain::UserKeyPrefix,
  );
  let edit = VersionEdit {
    shard_id: 7,
    edit_seq: 2,
    epoch: 1,
    next_sst_id: 3,
    add_sst_li: vec![added],
    ..VersionEdit::default()
  };

  validate_edit_against_indexed(&manifest, &edit, &live_ids, ManifestLimits::default())?;
  apply_version_edit_indexed(
    &mut manifest,
    &edit,
    &mut live_ids,
    ManifestLimits::default(),
  )?;
  assert!(live_ids.contains(&2));
  assert_eq!(manifest.sst_li.len(), 2);

  // Fill checkpoints up to DEFAULT_MAX_MANIFEST_CHECKPOINTS, verify in-place replacement stays valid,
  // and verify adding one extra distinct checkpoint fails with PayloadTooLarge.
  let mut fill_cps = Vec::with_capacity(DEFAULT_MAX_MANIFEST_CHECKPOINTS);
  for i in 1..=DEFAULT_MAX_MANIFEST_CHECKPOINTS {
    fill_cps.push(ManifestCheckpoint {
      id: i as u64,
      manifest_seq: 2,
      expire_wall_ms: 10_000,
      sst_id_li: vec![1, 2],
    });
  }
  let fill_edit = VersionEdit {
    shard_id: 7,
    edit_seq: 3,
    epoch: 1,
    add_checkpoints: fill_cps,
    ..VersionEdit::default()
  };
  apply_version_edit_indexed(
    &mut manifest,
    &fill_edit,
    &mut live_ids,
    ManifestLimits::default(),
  )?;
  assert_eq!(manifest.checkpoints.len(), DEFAULT_MAX_MANIFEST_CHECKPOINTS);

  let replace_and_drop = VersionEdit {
    shard_id: 7,
    edit_seq: 4,
    epoch: 1,
    del_checkpoint_id_li: vec![1],
    add_checkpoints: vec![
      ManifestCheckpoint {
        id: 2,
        manifest_seq: 4,
        expire_wall_ms: 20_000,
        sst_id_li: vec![2],
      },
      ManifestCheckpoint {
        id: 999,
        manifest_seq: 4,
        expire_wall_ms: 20_000,
        sst_id_li: vec![2],
      },
    ],
    ..VersionEdit::default()
  };
  validate_edit_against_indexed(
    &manifest,
    &replace_and_drop,
    &live_ids,
    ManifestLimits::default(),
  )?;

  let overflow = VersionEdit {
    shard_id: 7,
    edit_seq: 4,
    epoch: 1,
    add_checkpoints: vec![ManifestCheckpoint {
      id: 999,
      manifest_seq: 4,
      expire_wall_ms: 20_000,
      sst_id_li: vec![2],
    }],
    ..VersionEdit::default()
  };
  assert!(matches!(
    validate_edit_against_indexed(&manifest, &overflow, &live_ids, ManifestLimits::default()),
    Err(FormatErr::PayloadTooLarge {
      limit: DEFAULT_MAX_MANIFEST_CHECKPOINTS,
      ..
    })
  ));
  Ok(())
}

#[test]
fn strict_key_domain_rejects_missing_and_conflicting_order_bits() -> TestResult {
  let live_ids = HashSet::with_capacity(1);
  let header = Manifest {
    shard_id: 7,
    epoch: 1,
    edit_seq: 1,
    next_sst_id: 3,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: Vec::new(),
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };

  for bad_flags in [0_u32, SstMeta::ORDER_MASK] {
    let mut meta = SstMeta::new(
      2,
      0,
      mvcc_key(b"a", 0xff),
      mvcc_key(b"ab", 0x00),
      2048,
      8,
      FilterKeyDomain::UserKeyPrefix,
    );
    meta.flags = bad_flags;

    // Encode-stage validation rejects the ambiguous table.
    let edit = VersionEdit {
      shard_id: 7,
      edit_seq: 2,
      epoch: 1,
      next_sst_id: 3,
      add_sst_li: vec![meta.clone()],
      ..VersionEdit::default()
    };
    assert!(matches!(
      encode_version_edit(&edit),
      Err(FormatErr::InvalidBlock(_))
    ));
    let manifest = Manifest {
      sst_li: vec![meta],
      ..header.clone()
    };
    assert!(matches!(
      encode_manifest(&manifest),
      Err(FormatErr::InvalidBlock(_))
    ));

    // Decode-stage validation rejects the same payload when it arrives from storage.
    let edit_raw = frame_bytes(VERSION_EDIT_MAGIC, &icode::encode(&edit));
    assert!(matches!(
      decode_version_edit(&edit_raw),
      Err(FormatErr::InvalidBlock(_))
    ));
    let manifest_raw = frame_bytes(MANIFEST_MAGIC, &icode::encode(&manifest));
    assert!(matches!(
      decode_manifest(&manifest_raw),
      Err(FormatErr::InvalidBlock(_))
    ));

    // Edit application against a live manifest rejects it as well.
    let mut applied = header.clone();
    let mut applied_ids = live_ids.clone();
    assert!(matches!(
      validate_edit_against_indexed(&header, &edit, &live_ids, ManifestLimits::default()),
      Err(FormatErr::InvalidBlock(_))
    ));
    assert!(matches!(
      apply_version_edit_indexed(
        &mut applied,
        &edit,
        &mut applied_ids,
        ManifestLimits::default()
      ),
      Err(FormatErr::InvalidBlock(_))
    ));
    assert!(applied.sst_li.is_empty());
  }
  Ok(())
}
