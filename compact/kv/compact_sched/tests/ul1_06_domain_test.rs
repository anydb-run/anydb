//! Regression tests for `UL1_06`: domain-aware planning, deeper-overlap tombstone guards,
//! and subcompaction boundary splitting with `T = ff*11 || fe 01` over `a` / `a\0` keys.

use core::{
  cmp::Ordering,
  error::Error,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{collections::BTreeSet, thread::yield_now};

use anydb_kv_compact_sched::{
  CompactionPlanner, CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta, SubcompactCfg,
  TierPolicy, split_subcompactions,
};
use anydb_kv_compact_spi::{
  CompactionRange, CompactionsStore, JobTierSpec, SubcompactionPlanSpec, decode_record,
  encode_record,
};
use anydb_kv_format::FilterKeyDomain;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactionManifestFence, SstId};
use anydb_spi_type::{Epoch, ShardId};

const DOMAIN: FilterKeyDomain = FilterKeyDomain::UserKeyPrefix;
const T_NEW: [u8; 13] = [
  0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe, 0x01,
];
const T_OLD: [u8; 13] = [
  0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
];

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  loop {
    match pinned.as_mut().poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => yield_now(),
    }
  }
}

fn mvcc_key(user: &[u8], trailer: &[u8; 13]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user.len() + trailer.len());
  out.extend_from_slice(user);
  out.extend_from_slice(trailer);
  out
}

fn mk_sst(
  id: u64,
  level: u8,
  size_byte: u64,
  tombstone_cnt: u64,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
) -> SstMeta {
  SstMeta {
    id: SstId(id),
    level,
    size_byte,
    entry_cnt: 100,
    tombstone_cnt,
    min_key,
    max_key,
  }
}

#[test]
fn ul1_06_scheduler_and_planner_honor_user_key_prefix_for_ff11_fe01_bounds() -> TestResult {
  let k_a = mvcc_key(b"a", &T_NEW);
  let k_a0 = mvcc_key(b"a\0", &T_NEW);
  assert_eq!(k_a[1], 0xff);
  assert_eq!(k_a0[1], 0x00);
  assert_eq!(k_a.cmp(&k_a0), Ordering::Greater);
  assert_eq!(DOMAIN.cmp_keys(&k_a, &k_a0), Ordering::Less);

  let policy = SchedPolicy {
    l0_trigger_cnt: 2,
    ..SchedPolicy::default()
  };
  let snap = LevelSnapshot {
    sst_li: vec![
      mk_sst(1, 0, 1024, 0, k_a.clone(), k_a0.clone()),
      mk_sst(2, 0, 1024, 0, k_a.clone(), k_a0.clone()),
    ],
  };

  // FullKey treats [a||T, a\0||T] as min_key > max_key and refuses it.
  assert!(
    CompactionPlanner::new(policy, FilterKeyDomain::FullKey)
      .plan(&snap)
      .is_none()
  );

  let prefix_plan = CompactionPlanner::new(policy, DOMAIN)
    .plan(&snap)
    .ok_or("UserKeyPrefix planner must accept [a||T, a\\0||T]")?;
  assert_eq!(prefix_plan.input_sst_li, vec![SstId(1), SstId(2)]);

  block_on(Box::pin(async {
    let store_full = CompactionsStore::new(MemObjStore::new(), "full").with_manifest_fence(1, 10);
    let sched_full = CompactionScheduler::new(store_full, policy, FilterKeyDomain::FullKey);
    assert!(matches!(
      sched_full.maybe_schedule(&snap, 100).await,
      Err(CompactErr::InvalidInput(_))
    ));

    let store_prefix =
      CompactionsStore::new(MemObjStore::new(), "prefix").with_manifest_fence(1, 10);
    let sched_prefix = CompactionScheduler::new(store_prefix.clone(), policy, DOMAIN);
    let job = sched_prefix
      .maybe_schedule(&snap, 100)
      .await?
      .ok_or("expected scheduled job")?;
    let ext = store_prefix
      .load_job_ext(job.id)
      .await?
      .ok_or("expected JobExtMeta")?;
    assert_eq!(
      ext.tier_spec.ok_or("expected JobTierSpec")?.key_domain,
      DOMAIN
    );
    let rec = store_prefix.load_record().await?;
    let encoded = encode_record(&rec)?;
    let decoded = decode_record(&encoded)?;
    assert_eq!(decoded, rec);

    let tiered = sched_prefix
      .maybe_schedule_tiered(&snap, &TierPolicy::default(), 200)
      .await?;
    assert!(tiered.is_none(), "in-flight SSTs must be skipped");
    Ok(())
  }))
}

#[test]
fn ul1_06_deeper_overlap_interior_mismatch_prevents_tombstone_drop() -> TestResult {
  // Endpoints [a||T, b||T] satisfy a||T < b||T in BOTH FullKey and UserKeyPrefix,
  // while interior L3 [a\0||T, a\x01||T] has byte[1] < 0xff and looks disjoint under FullKey.
  let k_a = mvcc_key(b"a", &T_NEW);
  let k_a0 = mvcc_key(b"a\0", &T_NEW);
  let k_a00 = mvcc_key(b"a\0\0", &T_NEW);
  let k_a1 = mvcc_key(b"a\x01", &T_NEW);
  let k_b = mvcc_key(b"b", &T_NEW);

  let policy = SchedPolicy {
    l0_trigger_cnt: 4,
    level_base_byte: 1_000_000,
    level_ratio: 10,
    tombstone_pct: 30,
    max_level: 4,
  };
  let snap = LevelSnapshot {
    sst_li: vec![
      mk_sst(10, 1, 1024, 60, k_a.clone(), k_b.clone()),
      mk_sst(11, 1, 1024, 0, k_a00, k_a1.clone()),
      mk_sst(20, 3, 1024, 0, k_a0, k_a1),
    ],
  };

  // Naive FullKey comparison misses both the L1 sibling (id=11) and deeper L3 overlap (id=20).
  let naive = CompactionPlanner::new(policy, FilterKeyDomain::FullKey)
    .with_gc_safe_point(900)
    .plan(&snap)
    .ok_or("expected naive plan")?;
  assert!(naive.can_drop_tombstones);
  assert_eq!(naive.gc_safe_point_ts, Some(900));

  let safe = CompactionPlanner::new(policy, DOMAIN)
    .with_gc_safe_point(900)
    .plan(&snap)
    .ok_or("expected domain-aware plan")?;
  assert_eq!(safe.input_sst_li, vec![SstId(10), SstId(11)]);
  assert!(
    !safe.can_drop_tombstones,
    "deeper L3 interior overlap must forbid dropping tombstones"
  );
  assert_eq!(safe.gc_safe_point_ts, None);

  block_on(Box::pin(async {
    let store =
      CompactionsStore::new(MemObjStore::new(), "deep-overlap").with_manifest_fence(1, 10);
    let sched = CompactionScheduler::new(store.clone(), policy, DOMAIN).with_gc_safe_point(900);
    let (_, jobs) = sched
      .schedule_subcompactions(
        &snap.sst_li,
        SubcompactCfg {
          target_subjob_cnt: 4,
          min_subcompaction_bytes: 1,
          max_output_sst_bytes: 0,
        },
        None,
        100,
      )
      .await?
      .ok_or("expected subcompaction jobs")?;
    let mut saw_protected_part = false;
    for job in &jobs {
      let ext = store
        .load_job_ext(job.id)
        .await?
        .ok_or("missing JobExtMeta")?;
      let overlaps_deep = ext.key_range.overlaps_sst_with_domain(
        &snap.sst_li[2].min_key,
        &snap.sst_li[2].max_key,
        DOMAIN,
      );
      assert_eq!(ext.can_drop_tombstones, !overlaps_deep);
      if overlaps_deep {
        assert_eq!(ext.mvcc_safe_point(Epoch(1)), None);
        saw_protected_part = true;
      }
    }
    assert!(saw_protected_part);
    Ok(())
  }))
}

#[test]
fn ul1_06_subcompactions_split_and_validate_zero_byte_prefix_boundaries() -> TestResult {
  let keys = [
    mvcc_key(b"a", &T_NEW),
    mvcc_key(b"a", &T_OLD),
    mvcc_key(b"a\0", &T_NEW),
    mvcc_key(b"a\0\0", &T_NEW),
    mvcc_key(b"a\x01", &T_NEW),
    mvcc_key(b"ab", &T_NEW),
  ];
  let sst_li = vec![
    mk_sst(1, 0, 50_000, 0, keys[0].clone(), keys[2].clone()),
    mk_sst(2, 0, 50_000, 0, keys[1].clone(), keys[3].clone()),
    mk_sst(3, 0, 50_000, 0, keys[2].clone(), keys[4].clone()),
    mk_sst(4, 0, 50_000, 0, keys[4].clone(), keys[5].clone()),
  ];
  let tier = Some(JobTierSpec::for_level(1).with_key_domain(DOMAIN));
  let specs = split_subcompactions(
    &sst_li,
    1,
    SubcompactCfg {
      target_subjob_cnt: 4,
      min_subcompaction_bytes: 1,
      max_output_sst_bytes: 16 * 1024,
    },
    tier,
  );
  assert_eq!(specs.len(), 4);
  assert!(specs[0].key_range.start_key.is_none());
  assert!(specs[3].key_range.end_key.is_none());
  for (idx, spec) in specs.iter().enumerate() {
    assert_eq!(spec.part_idx as usize, idx);
    assert_eq!(spec.part_cnt, 4);
    assert!(!spec.input_sst_li.is_empty());
    spec.key_range.validate_with_domain(DOMAIN)?;
    if idx > 0 {
      assert_eq!(
        specs[idx - 1].key_range.end_key,
        spec.key_range.start_key,
        "partitions must stay contiguous without gaps or overlaps"
      );
    }
  }
  assert!(
    specs[0]
      .key_range
      .contains_key_with_domain(&keys[0], DOMAIN),
    "first key must fall into partition 0"
  );
  assert!(
    specs[3]
      .key_range
      .contains_key_with_domain(&keys[5], DOMAIN),
    "last key must fall into last partition"
  );

  block_on(Box::pin(async {
    let store = CompactionsStore::new(MemObjStore::new(), "split-domain").with_manifest_fence(1, 1);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 1,
    };
    let (gid, jobs) = store
      .plan_subcompaction_jobs(ShardId::new(1), specs.clone(), fence, 10)
      .await?;
    assert_eq!(jobs.len(), 4);
    let rec = store.load_record().await?;
    assert_eq!(decode_record(&encode_record(&rec)?)?, rec);
    assert_eq!(rec.job_ext_li[0].group_id, Some(gid));

    // Reject mixed domains across partitions.
    let mut mixed = specs;
    mixed[1].tier_spec = Some(JobTierSpec::for_level(1).with_key_domain(FilterKeyDomain::FullKey));
    assert!(matches!(
      store
        .plan_subcompaction_jobs(ShardId::new(1), mixed, fence, 20)
        .await,
      Err(CompactErr::InvalidInput(_))
    ));

    // Reject unvalidated FullKey order on [a||T, a\0||T) while UserKeyPrefix accepts it.
    let range = CompactionRange {
      start_key: Some(keys[0].clone()),
      end_key: Some(keys[2].clone()),
    };
    assert!(range.validate().is_err());
    assert!(range.validate_with_domain(DOMAIN).is_ok());
    let bad_spec = vec![SubcompactionPlanSpec {
      input_sst_li: vec![SstId(1)],
      target_level: 1,
      part_idx: 0,
      part_cnt: 1,
      key_range: range,
      tier_spec: Some(JobTierSpec::for_level(1).with_key_domain(FilterKeyDomain::FullKey)),
      max_output_bytes: 0,
      can_drop_tombstones: false,
      input_level_li: vec![(0, SstId(1))],
    }];
    assert!(matches!(
      store
        .plan_subcompaction_jobs(ShardId::new(1), bad_spec, fence, 30)
        .await,
      Err(CompactErr::InvalidInput(_))
    ));
    Ok(())
  }))
}

#[test]
fn ul1_06_split_partitions_cover_every_ordered_boundary_exactly_once() -> TestResult {
  // Boundaries mixing multi-version trailers, zero bytes, and nested prefixes.
  let keys = [
    mvcc_key(b"a", &T_NEW),
    mvcc_key(b"a", &T_OLD),
    mvcc_key(b"a\0", &T_NEW),
    mvcc_key(b"a\0", &T_OLD),
    mvcc_key(b"a\0\0", &T_NEW),
    mvcc_key(b"a\x01", &T_NEW),
    mvcc_key(b"ab", &T_NEW),
  ];
  let mut sorted = keys.to_vec();
  sorted.sort_by(|a, b| DOMAIN.cmp_keys(a, b));
  let mut raw_sorted = keys.to_vec();
  raw_sorted.sort();
  assert_ne!(
    sorted, raw_sorted,
    "fixture must differ from full-key order"
  );

  let sst_li = vec![
    mk_sst(1, 0, 50_000, 0, sorted[0].clone(), sorted[3].clone()),
    mk_sst(2, 0, 50_000, 0, sorted[2].clone(), sorted[5].clone()),
    mk_sst(3, 0, 50_000, 0, sorted[4].clone(), sorted[6].clone()),
  ];
  let tier = Some(JobTierSpec::for_level(1).with_key_domain(DOMAIN));
  let cfg = SubcompactCfg {
    target_subjob_cnt: 4,
    min_subcompaction_bytes: 1,
    max_output_sst_bytes: 0,
  };
  let baseline = split_subcompactions(&sst_li, 1, cfg, tier);
  assert!(baseline.len() > 1);
  for rot in 0..sst_li.len() {
    let mut rotated = sst_li.clone();
    rotated.rotate_left(rot);
    for cnt in 1..=5_usize {
      let specs = split_subcompactions(
        &rotated,
        1,
        SubcompactCfg {
          target_subjob_cnt: cnt,
          ..cfg
        },
        tier,
      );
      assert!(!specs.is_empty());
      let part_cnt = specs.len() as u32;
      assert_eq!(specs[0].key_range.start_key, None);
      assert_eq!(
        specs
          .last()
          .ok_or("missing last partition")?
          .key_range
          .end_key,
        None
      );
      let mut seen_ids = BTreeSet::new();
      for (idx, spec) in specs.iter().enumerate() {
        assert_eq!(spec.part_idx as usize, idx);
        assert_eq!(spec.part_cnt, part_cnt);
        assert!(!spec.input_sst_li.is_empty());
        spec.key_range.validate_with_domain(DOMAIN)?;
        if idx > 0 {
          assert_eq!(
            specs[idx - 1].key_range.end_key,
            spec.key_range.start_key,
            "adjacent partitions must stay contiguous"
          );
        }
        let unique: BTreeSet<_> = spec.input_sst_li.iter().copied().collect();
        assert_eq!(unique.len(), spec.input_sst_li.len());
        seen_ids.extend(unique);
        for &id in &spec.input_sst_li {
          let meta = sst_li
            .iter()
            .find(|s| s.id == id)
            .ok_or("partition references unknown SST")?;
          assert!(
            spec
              .key_range
              .overlaps_sst_with_domain(&meta.min_key, &meta.max_key, DOMAIN)
          );
        }
      }
      let all_ids: BTreeSet<SstId> = sst_li.iter().map(|s| s.id).collect();
      assert_eq!(seen_ids, all_ids);
      for key in &sorted {
        let hits = specs
          .iter()
          .filter(|spec| spec.key_range.contains_key_with_domain(key, DOMAIN))
          .count();
        assert_eq!(hits, 1, "each key must belong to exactly one partition");
      }
      if cnt == 1 {
        assert_eq!(specs[0].key_range, CompactionRange::full());
      } else if cnt == 4 {
        assert_eq!(specs, baseline, "partitioning must ignore input order");
      }
    }
  }

  // Reversed and empty ranges stay invalid in the shard's physical order.
  let reversed = CompactionRange {
    start_key: Some(sorted[4].clone()),
    end_key: Some(sorted[1].clone()),
  };
  assert!(reversed.validate_with_domain(DOMAIN).is_err());
  let empty = CompactionRange {
    start_key: Some(sorted[3].clone()),
    end_key: Some(sorted[3].clone()),
  };
  assert!(empty.validate().is_err());
  assert!(empty.validate_with_domain(DOMAIN).is_err());

  // An SST range inverted only in the shard's order is rejected by splitting while the same
  // bytes remain valid under full-key order.
  let inverted = vec![mk_sst(
    9,
    0,
    50_000,
    0,
    sorted[3].clone(),
    sorted[1].clone(),
  )];
  assert!(split_subcompactions(&inverted, 1, cfg, tier).is_empty());
  let full_tier = Some(JobTierSpec::for_level(1).with_key_domain(FilterKeyDomain::FullKey));
  assert!(!split_subcompactions(&inverted, 1, cfg, full_tier).is_empty());
  Ok(())
}
