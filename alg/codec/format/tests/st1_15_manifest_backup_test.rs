//! Shard backup span derivation, checkpoint pinning, and WAL gap checks (`ST1_15`).

use anydb_kv_format::{
  FilterKeyDomain, FormatErr, Manifest, ManifestCheckpoint, SstMeta, shard_sst_key,
};

#[test]
fn st1_15_manifest_backup_span_includes_active_checkpoints_and_diffs_incrementals() {
  let mut s1 = SstMeta::new(
    1,
    0,
    b"a".to_vec(),
    b"b".to_vec(),
    128,
    4,
    FilterKeyDomain::FullKey,
  );
  s1.backing = Some((9, 101));
  let s2 = SstMeta::new(
    2,
    1,
    b"c".to_vec(),
    b"d".to_vec(),
    256,
    8,
    FilterKeyDomain::FullKey,
  );
  let manifest_v1 = Manifest {
    shard_id: 10,
    epoch: 3,
    edit_seq: 12,
    next_sst_id: 5,
    wal_flushed_seq: 20,
    low_watermark_seq: 15,
    sst_li: vec![s1.clone(), s2],
    checkpoints: vec![
      ManifestCheckpoint {
        id: 1,
        manifest_seq: 10,
        expire_wall_ms: 5_000,
        sst_id_li: vec![1, 99],
      },
      ManifestCheckpoint {
        id: 2,
        manifest_seq: 8,
        expire_wall_ms: 1_000,
        sst_id_li: vec![88],
      },
    ],
    reserved_sst_floor: 0,
    wal_replay_seq: 18,
  };

  let span_v1 = manifest_v1
    .backup_span_meta(16, 2_000)
    .expect("valid v1 span");
  assert_eq!(span_v1.shard_id, 10);
  assert_eq!(span_v1.manifest_seq, 12);
  assert_eq!(span_v1.wal_replay_start_seq, 18);
  assert_eq!(span_v1.wal_retained_min_seq, 16);
  assert_eq!(span_v1.wal_flushed_seq, 20);
  assert_eq!(
    span_v1.checkpoint_sst_obj_li,
    vec![shard_sst_key(9, 101), shard_sst_key(10, 99)]
  );
  assert_eq!(
    span_v1.sst_obj_li,
    vec![
      shard_sst_key(9, 101),
      shard_sst_key(10, 2),
      shard_sst_key(10, 99),
    ]
  );

  let mut manifest_v2 = manifest_v1;
  manifest_v2.edit_seq = 13;
  manifest_v2.wal_flushed_seq = 24;
  manifest_v2.wal_replay_seq = 22;
  manifest_v2.sst_li.push(SstMeta::new(
    3,
    0,
    b"e".to_vec(),
    b"f".to_vec(),
    512,
    16,
    FilterKeyDomain::FullKey,
  ));
  let span_v2 = manifest_v2
    .backup_span_meta(18, 2_500)
    .expect("valid v2 span");
  assert_eq!(
    span_v2.incremental_objs(Some(&span_v1)),
    vec![shard_sst_key(10, 3)]
  );
}

#[test]
fn st1_15_manifest_backup_span_rejects_wal_log_gaps() {
  let manifest = Manifest {
    shard_id: 7,
    epoch: 1,
    edit_seq: 4,
    next_sst_id: 2,
    wal_flushed_seq: 10,
    low_watermark_seq: 5,
    sst_li: vec![SstMeta::new(
      1,
      0,
      b"a".to_vec(),
      b"z".to_vec(),
      64,
      2,
      FilterKeyDomain::FullKey,
    )],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 8,
  };
  let err = manifest
    .backup_span_meta(9, 1_000)
    .expect_err("retained min after replay start must fail closed");
  assert!(matches!(err, FormatErr::InvalidBlock(_)));

  let mut bad_replay = manifest;
  bad_replay.wal_replay_seq = 12;
  // `wal_replay_start_seq()` clamps to `wal_flushed_seq + 1` (11), so retained > 11 still fails.
  let err = bad_replay
    .backup_span_meta(12, 1_000)
    .expect_err("retained min beyond replay ceiling must fail closed");
  assert!(matches!(err, FormatErr::InvalidBlock(_)));
}
