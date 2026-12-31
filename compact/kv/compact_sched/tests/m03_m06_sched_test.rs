use anydb_kv_compact_sched::{
  CompactionPlanner, LevelSnapshot, SchedPolicy, SstMeta, SubcompactCfg, TierPolicy,
  split_subcompactions,
};
use anydb_kv_format::{CodecKind, FilterKeyDomain, FilterPolicy};
use anydb_spi_compact::SstId;

#[test]
fn m03_tier_policy_fixes_hot_cold_and_disabled_specs_on_plan() {
  let default_tier = TierPolicy::default().with_cold_block_byte(64 * 1024);
  let l0 = default_tier.resolve(0);
  assert_eq!(l0.compression, CodecKind::Lz4Fast);
  assert_eq!(l0.filter, FilterPolicy::FastLocalBloom { bits_per_key: 10 });
  assert_eq!(l0.block_size_byte, 16 * 1024);

  let l1 = default_tier.resolve(1);
  assert_eq!(l1.compression, CodecKind::Lz4Fast);
  assert_eq!(
    l1.filter,
    FilterPolicy::Bf8 {
      fallback_bits_per_key: 10
    }
  );

  let cold = default_tier.resolve(2);
  assert_eq!(cold.compression, CodecKind::MzstdFrame);
  assert_eq!(cold.filter, FilterPolicy::Ribbon { result_bits: 8 });
  assert_eq!(cold.block_size_byte, 64 * 1024);
  assert_eq!(cold.range_digest_max_len, 16);

  let disabled = TierPolicy::disabled(32 * 1024).resolve(5);
  assert_eq!(disabled.compression, CodecKind::Raw);
  assert_eq!(disabled.filter, FilterPolicy::Omit);
  assert_eq!(disabled.range_digest_max_len, 0);
  assert_eq!(disabled.block_size_byte, 32 * 1024);

  let planner = CompactionPlanner::new(SchedPolicy::default(), FilterKeyDomain::FullKey);
  let snap = LevelSnapshot {
    sst_li: vec![SstMeta {
      id: SstId(1),
      level: 1,
      size_byte: 80 * 1024 * 1024,
      entry_cnt: 1000,
      tombstone_cnt: 0,
      min_key: b"a".to_vec(),
      max_key: b"z".to_vec(),
    }],
  };
  let (plan, spec) = planner.plan_tiered(&snap, &default_tier).unwrap();
  assert_eq!(plan.target_level, 2);
  assert_eq!(spec, cold);
}

#[test]
fn m06_subcompactions_cover_universe_disjointly_and_merge_empty_gaps() {
  let sst_li = vec![
    SstMeta {
      id: SstId(1),
      level: 0,
      size_byte: 50_000,
      entry_cnt: 500,
      tombstone_cnt: 0,
      min_key: b"a:0000".to_vec(),
      max_key: b"a:0500".to_vec(),
    },
    SstMeta {
      id: SstId(2),
      level: 0,
      size_byte: 50_000,
      entry_cnt: 500,
      tombstone_cnt: 0,
      min_key: b"a:0250".to_vec(),
      max_key: b"a:0900".to_vec(),
    },
    SstMeta {
      id: SstId(3),
      level: 0,
      size_byte: 50_000,
      entry_cnt: 500,
      tombstone_cnt: 0,
      min_key: b"a:0700".to_vec(),
      max_key: b"a:1500".to_vec(),
    },
    SstMeta {
      id: SstId(4),
      level: 0,
      size_byte: 50_000,
      entry_cnt: 500,
      tombstone_cnt: 0,
      min_key: b"a:1200".to_vec(),
      max_key: b"a:2000".to_vec(),
    },
  ];
  let specs = split_subcompactions(
    &sst_li,
    1,
    SubcompactCfg {
      target_subjob_cnt: 3,
      min_subcompaction_bytes: 1024,
      max_output_sst_bytes: 32 * 1024,
    },
    Some(TierPolicy::default().resolve(1)),
  );
  assert_eq!(specs.len(), 3);
  assert!(specs[0].key_range.start_key.is_none());
  assert_eq!(specs[0].key_range.end_key, specs[1].key_range.start_key);
  assert_eq!(specs[1].key_range.end_key, specs[2].key_range.start_key);
  assert!(specs[2].key_range.end_key.is_none());
  for (i, spec) in specs.iter().enumerate() {
    assert_eq!(spec.part_idx as usize, i);
    assert_eq!(spec.part_cnt, 3);
    assert!(!spec.input_sst_li.is_empty());
  }

  // Below threshold yields a single full-range spec.
  let small = split_subcompactions(
    &sst_li[..2],
    1,
    SubcompactCfg {
      target_subjob_cnt: 4,
      min_subcompaction_bytes: 1_000_000,
      max_output_sst_bytes: 0,
    },
    None,
  );
  assert_eq!(small.len(), 1);
  assert!(small[0].key_range.start_key.is_none());
  assert!(small[0].key_range.end_key.is_none());
}
