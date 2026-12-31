//! Regression tests for DF1_21 unifying Manifest and VersionEdit on icode with schema defaults.

use std::error::Error;

use anydb_kv_format::{
  Crc32cHasher, FORMAT_VER, FilterKeyDomain, FormatErr, MANIFEST_MAGIC, Manifest,
  ManifestCheckpoint, ManifestLimits, SstMeta, VERSION_EDIT_MAGIC, VersionEdit, decode_manifest,
  decode_version_edit, decode_version_edit_with_limits, encode_manifest, encode_version_edit,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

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

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct LegacySstMeta {
  sst_id: u64,
  level: u8,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  size_byte: u64,
  entry_cnt: u64,
  min_ts: u64,
  max_ts: u64,
  smallest_seq: u64,
  largest_seq: u64,
  tombstone_cnt: u64,
  range_del_cnt: u64,
  flags: u32,
  backing: Option<(u64, u64)>,
  pool_id: u32,
  origin_shard: u32,
}

fn push_legacy_tlv(out: &mut Vec<u8>, tag: u8, val: &[u8]) {
  out.push(tag);
  out.extend_from_slice(&(val.len() as u32).to_le_bytes());
  out.extend_from_slice(val);
}

#[test]
fn df1_21_version_edit_size_reduction_and_columnar_batching() -> TestResult {
  let sst = SstMeta::new(
    9,
    0,
    (b"k_0001".to_vec(), b"k_0999".to_vec()),
    4096,
    128,
    FilterKeyDomain::FullKey,
  );
  let edit = VersionEdit {
    shard_id: 7,
    edit_seq: 11,
    epoch: 3,
    next_sst_id: 10,
    wal_flushed_seq: 55,
    low_watermark_seq: 42,
    add_sst_li: vec![sst.clone()],
    del_sst_id_li: (1..=8_u64).collect(),
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };

  let new_encoded = encode_version_edit(&edit)?;
  assert_eq!(decode_version_edit(&new_encoded)?, edit);

  let legacy_sst = LegacySstMeta {
    sst_id: sst.sst_id,
    level: sst.level,
    min_key: sst.min_key.clone(),
    max_key: sst.max_key.clone(),
    size_byte: sst.size_byte,
    entry_cnt: sst.entry_cnt,
    min_ts: 0,
    max_ts: 0,
    smallest_seq: 0,
    largest_seq: 0,
    tombstone_cnt: 0,
    range_del_cnt: 0,
    flags: 0,
    backing: None,
    pool_id: 0,
    origin_shard: 0,
  };
  let mut legacy_payload = Vec::new();
  for (tag, val) in [
    (128_u8, edit.shard_id),
    (129, edit.edit_seq),
    (130, edit.epoch),
    (131, edit.next_sst_id),
    (132, edit.wal_flushed_seq),
    (133, edit.low_watermark_seq),
  ] {
    push_legacy_tlv(&mut legacy_payload, tag, &val.to_le_bytes());
  }
  push_legacy_tlv(&mut legacy_payload, 134, &icode::encode(&legacy_sst));
  for del_id in &edit.del_sst_id_li {
    push_legacy_tlv(&mut legacy_payload, 135, &del_id.to_le_bytes());
  }
  let legacy_len = 14 + legacy_payload.len();
  let saved = legacy_len.saturating_sub(new_encoded.len());
  assert!(
    saved >= 100,
    "expected >= 100 bytes saved over legacy TLV (legacy={legacy_len}, new={})",
    new_encoded.len()
  );

  // Columnar batch encoding amortizes SstMeta tree metadata once across all 16 items.
  let empty_edit = VersionEdit {
    shard_id: 7,
    edit_seq: 12,
    epoch: 3,
    next_sst_id: 30,
    wal_flushed_seq: 60,
    low_watermark_seq: 50,
    add_sst_li: Vec::new(),
    del_sst_id_li: Vec::new(),
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let batch16_edit = VersionEdit {
    add_sst_li: (10..26_u64)
      .map(|id| {
        SstMeta::new(
          id,
          0,
          (
            format!("a_{id:03}").into_bytes(),
            format!("z_{id:03}").into_bytes(),
          ),
          8192,
          256,
          FilterKeyDomain::FullKey,
        )
      })
      .collect(),
    ..empty_edit.clone()
  };
  let single_sst_len = icode::encode(&sst).len();
  let batch16_bytes = encode_version_edit(&batch16_edit)?;
  let empty_bytes = encode_version_edit(&empty_edit)?;
  let batch_delta = batch16_bytes.len().saturating_sub(empty_bytes.len());
  assert!(
    batch_delta < 16 * single_sst_len,
    "columnar Vec<SstMeta> ({batch_delta} B) must beat 16 separate SstMeta encodings ({} B)",
    16 * single_sst_len
  );
  assert_eq!(decode_version_edit(&batch16_bytes)?, batch16_edit);
  Ok(())
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct SstMetaCore {
  sst_id: u64,
  level: u8,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  size_byte: u64,
  entry_cnt: u64,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct SstMetaV2 {
  sst_id: u64,
  level: u8,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  size_byte: u64,
  entry_cnt: u64,
  #[icode(default)]
  min_ts: u64,
  #[icode(default)]
  max_ts: u64,
  #[icode(default)]
  smallest_seq: u64,
  #[icode(default)]
  largest_seq: u64,
  #[icode(default)]
  tombstone_cnt: u64,
  #[icode(default)]
  flags: u32,
  #[icode(default)]
  backing: Option<(u64, u64)>,
  #[icode(default)]
  tier_hint: u16,
  #[icode(default)]
  origin_tag: String,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct ManifestV2 {
  shard_id: u64,
  epoch: u64,
  edit_seq: u64,
  next_sst_id: u64,
  wal_flushed_seq: u64,
  low_watermark_seq: u64,
  #[icode(default)]
  sst_li: Vec<SstMetaV2>,
  #[icode(default)]
  checkpoints: Vec<ManifestCheckpoint>,
  #[icode(default)]
  reserved_sst_floor: u64,
  #[icode(default)]
  wal_replay_seq: u64,
  #[icode(default)]
  cluster_tag: String,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct VersionEditV2 {
  shard_id: u64,
  edit_seq: u64,
  epoch: u64,
  next_sst_id: u64,
  wal_flushed_seq: u64,
  low_watermark_seq: u64,
  #[icode(default)]
  add_sst_li: Vec<SstMetaV2>,
  #[icode(default)]
  del_sst_id_li: Vec<u64>,
  #[icode(default)]
  add_checkpoints: Vec<ManifestCheckpoint>,
  #[icode(default)]
  del_checkpoint_id_li: Vec<u64>,
  #[icode(default)]
  reserved_sst_floor: u64,
  #[icode(default)]
  wal_replay_seq: u64,
  #[icode(default)]
  reason: String,
}

#[test]
fn df1_21_bidirectional_schema_evolution_for_sst_manifest_and_edit() -> TestResult {
  // 1. SstMetaCore (only required fields) <-> SstMeta (with trailing #[icode(default)] fields).
  let core = SstMetaCore {
    sst_id: 5,
    level: 1,
    min_key: b"a".to_vec(),
    max_key: b"k".to_vec(),
    size_byte: 1024,
    entry_cnt: 32,
  };
  let upgraded_sst: SstMeta = icode::decode(&icode::encode(&core))?;
  let mut expected_sst = SstMeta::new(
    5,
    1,
    (b"a".to_vec(), b"k".to_vec()),
    1024,
    32,
    FilterKeyDomain::FullKey,
  );
  // Core frames carry no flags column, so the decoded table declares no order bit yet.
  expected_sst.flags = 0;
  assert_eq!(upgraded_sst, expected_sst);

  let mut rich_sst = upgraded_sst.clone();
  rich_sst.set_key_domain(FilterKeyDomain::FullKey);
  rich_sst.min_ts = 100;
  rich_sst.max_ts = 200;
  rich_sst.tombstone_cnt = 4;
  rich_sst.backing = Some((3, 55));
  let downgraded_core: SstMetaCore = icode::decode(&icode::encode(&rich_sst))?;
  assert_eq!(downgraded_core, core);

  // 2. Framed Manifest <-> ManifestV2 (nesting SstMeta <-> SstMetaV2).
  let v1_manifest = Manifest {
    shard_id: 4,
    epoch: 8,
    edit_seq: 2,
    next_sst_id: 20,
    wal_flushed_seq: 90,
    low_watermark_seq: 45,
    sst_li: vec![rich_sst.clone()],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let v1_manifest_frame = encode_manifest(&v1_manifest)?;
  let decoded_v2_manifest: ManifestV2 = icode::decode(&v1_manifest_frame[14..])?;
  assert_eq!(decoded_v2_manifest.cluster_tag, "");
  assert_eq!(
    decoded_v2_manifest.wal_replay_seq,
    v1_manifest.wal_replay_seq
  );
  assert_eq!(decoded_v2_manifest.sst_li.len(), 1);
  assert_eq!(decoded_v2_manifest.sst_li[0].tier_hint, 0);
  assert_eq!(decoded_v2_manifest.sst_li[0].origin_tag, "");
  assert_eq!(decoded_v2_manifest.sst_li[0].backing, Some((3, 55)));

  let v2_manifest = ManifestV2 {
    shard_id: 4,
    epoch: 9,
    edit_seq: 3,
    next_sst_id: 21,
    wal_flushed_seq: 95,
    low_watermark_seq: 50,
    sst_li: vec![SstMetaV2 {
      sst_id: 6,
      level: 2,
      min_key: b"b".to_vec(),
      max_key: b"y".to_vec(),
      size_byte: 2048,
      entry_cnt: 64,
      min_ts: 110,
      max_ts: 220,
      smallest_seq: 1,
      largest_seq: 64,
      tombstone_cnt: 3,
      flags: SstMeta::SST_FULL_KEY_ORDER | 7,
      backing: Some((4, 6)),
      tier_hint: 2,
      origin_tag: String::from("cold-tier"),
    }],
    cluster_tag: String::from("cn-east"),
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let v2_manifest_frame = frame_bytes(MANIFEST_MAGIC, &icode::encode(&v2_manifest));
  let compat_manifest = decode_manifest(&v2_manifest_frame)?;
  assert_eq!(compat_manifest.epoch, 9);
  assert_eq!(compat_manifest.wal_replay_seq, v2_manifest.wal_replay_seq);
  assert_eq!(compat_manifest.sst_li.len(), 1);
  assert_eq!(compat_manifest.sst_li[0].sst_id, 6);
  assert_eq!(
    compat_manifest.sst_li[0].flags,
    SstMeta::SST_FULL_KEY_ORDER | 7
  );
  assert_eq!(compat_manifest.sst_li[0].backing, Some((4, 6)));

  // 3. Framed VersionEdit <-> VersionEditV2 (nesting SstMeta <-> SstMetaV2).
  let v1_edit = VersionEdit {
    shard_id: 4,
    edit_seq: 4,
    epoch: 9,
    next_sst_id: 22,
    wal_flushed_seq: 100,
    low_watermark_seq: 50,
    add_sst_li: vec![rich_sst],
    del_sst_id_li: vec![6],
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let v1_edit_frame = encode_version_edit(&v1_edit)?;
  let decoded_v2_edit: VersionEditV2 = icode::decode(&v1_edit_frame[14..])?;
  assert_eq!(decoded_v2_edit.reason, "");
  assert_eq!(decoded_v2_edit.wal_replay_seq, v1_edit.wal_replay_seq);
  assert_eq!(decoded_v2_edit.del_sst_id_li, vec![6]);
  assert_eq!(decoded_v2_edit.add_sst_li.len(), 1);
  assert_eq!(decoded_v2_edit.add_sst_li[0].origin_tag, "");

  let v2_edit = VersionEditV2 {
    shard_id: 4,
    edit_seq: 5,
    epoch: 9,
    next_sst_id: 23,
    wal_flushed_seq: 110,
    low_watermark_seq: 60,
    add_sst_li: v2_manifest.sst_li,
    del_sst_id_li: vec![5],
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
    reason: String::from("l0-compaction"),
  };
  let v2_edit_frame = frame_bytes(VERSION_EDIT_MAGIC, &icode::encode(&v2_edit));
  let compat_edit = decode_version_edit(&v2_edit_frame)?;
  assert_eq!(compat_edit.edit_seq, 5);
  assert_eq!(compat_edit.wal_replay_seq, v2_edit.wal_replay_seq);
  assert_eq!(compat_edit.del_sst_id_li, vec![5]);
  assert_eq!(compat_edit.add_sst_li.len(), 1);
  assert_eq!(compat_edit.add_sst_li[0].tombstone_cnt, 3);
  Ok(())
}

#[test]
fn df1_21_rejects_missing_core_fields_and_enforces_limits() -> TestResult {
  #[derive(icode::Encode)]
  struct TruncatedCore {
    shard_id: u64,
    edit_seq: u64,
    next_sst_id: u64,
    wal_flushed_seq: u64,
    low_watermark_seq: u64,
  }
  let incomplete = TruncatedCore {
    shard_id: 1,
    edit_seq: 2,
    next_sst_id: 3,
    wal_flushed_seq: 4,
    low_watermark_seq: 5,
  };
  let bad_payload = icode::encode(&incomplete);
  assert!(matches!(
    decode_manifest(&frame_bytes(MANIFEST_MAGIC, &bad_payload)),
    Err(FormatErr::Codec(_))
  ));
  assert!(matches!(
    decode_version_edit(&frame_bytes(VERSION_EDIT_MAGIC, &bad_payload)),
    Err(FormatErr::Codec(_))
  ));

  let edit = VersionEdit {
    shard_id: 1,
    edit_seq: 1,
    epoch: 1,
    next_sst_id: 5,
    wal_flushed_seq: 10,
    low_watermark_seq: 0,
    add_sst_li: vec![SstMeta::new(
      1,
      0,
      (b"aaaa".to_vec(), b"zzzz".to_vec()),
      128,
      1,
      FilterKeyDomain::FullKey,
    )],
    del_sst_id_li: vec![2, 3],
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let raw = encode_version_edit(&edit)?;
  assert!(matches!(
    decode_version_edit_with_limits(
      &raw,
      ManifestLimits {
        max_sst_cnt: 1,
        ..ManifestLimits::default()
      },
    ),
    Err(FormatErr::PayloadTooLarge { .. })
  ));
  assert!(matches!(
    decode_version_edit_with_limits(
      &raw,
      ManifestLimits {
        max_key_bytes: 2,
        ..ManifestLimits::default()
      },
    ),
    Err(FormatErr::PayloadTooLarge { .. })
  ));
  Ok(())
}
