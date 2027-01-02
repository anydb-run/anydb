//! Regression tests for GV10_04 (planner bounds, non-bottommost tombstone cascade guard,
//! byte-weighted subcompaction cuts) and GV10_15 (O(J+E) settled watermark indexing).

use core::{
  error::Error,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::collections::BTreeSet;

use anydb_kv_compact_sched::{
  CompactionPlanner, CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta, SubcompactCfg,
  split_subcompactions,
};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_format::FilterKeyDomain;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, PublishedManifestProof, SstId};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  loop {
    if let Poll::Ready(val) = pinned.as_mut().poll(&mut cx) {
      return val;
    }
  }
}

fn mk_sst(
  id: u64,
  level: u8,
  size_byte: u64,
  entry_cnt: u64,
  tombstone_cnt: u64,
  bounds: (&[u8], &[u8]),
) -> SstMeta {
  SstMeta {
    id: SstId(id),
    level,
    size_byte,
    entry_cnt,
    tombstone_cnt,
    min_key: bounds.0.to_vec(),
    max_key: bounds.1.to_vec(),
  }
}

#[test]
fn gv10_04_skips_futile_non_bottommost_single_sst_tombstone_cascade() {
  let planner = CompactionPlanner::new(
    SchedPolicy {
      l0_trigger_cnt: 4,
      level_base_byte: 1_000_000,
      level_ratio: 10,
      tombstone_pct: 30,
      max_level: 4,
    },
    FilterKeyDomain::FullKey,
  );

  // L1 SST(10) has 50% tombstones, L2/L3 have no overlap, and deeper L4 SST(1) overlaps.
  // Compacting L1(10) alone into L2 cannot drop tombstones and swallows no older SSTs, so it must wait.
  let snap = LevelSnapshot {
    sst_li: vec![
      mk_sst(10, 1, 20, 10, 5, (b"k:1", b"k:3")),
      mk_sst(1, 4, 20, 10, 0, (b"k:0", b"k:5")),
    ],
  };
  assert!(
    planner.plan(&snap).is_none(),
    "must not cascade non-bottommost single tombstone SST down empty intermediate levels"
  );
}

#[test]
fn gv10_04_l0_caps_batch_window_and_rejects_single_file_conflict_fallback() {
  let planner = CompactionPlanner::new(
    SchedPolicy {
      l0_trigger_cnt: 4,
      level_base_byte: 1_000_000,
      level_ratio: 10,
      tombstone_pct: 50,
      max_level: 4,
    },
    FilterKeyDomain::FullKey,
  );

  // 40 disjoint L0 SSTs: a single L0->L1 plan must stay bounded (<= 32 sources).
  let many_l0 = LevelSnapshot {
    sst_li: (0..40_u64)
      .map(|i| {
        let min_k = format!("k:{i:03}:a");
        let max_k = format!("k:{i:03}:z");
        mk_sst(i + 1, 0, 100, 10, 0, (min_k.as_bytes(), max_k.as_bytes()))
      })
      .collect(),
  };
  let bounded = planner.plan(&many_l0).expect("bounded L0 batch");
  assert_eq!(bounded.target_level, 1);
  assert!(bounded.input_sst_li.len() <= 32);
  assert!(bounded.input_sst_li.len() >= 4);

  // Under moderate L0 count (4 == l0_trigger_cnt), if L1 in-flight leaves only 1 conflict-free L0 file,
  // fallback must NOT trigger a 1-file L0->L1 compaction.
  let conflict_snap = LevelSnapshot {
    sst_li: vec![
      mk_sst(1, 0, 100, 10, 0, (b"a:0", b"a:9")),
      mk_sst(2, 0, 100, 10, 0, (b"b:0", b"b:9")),
      mk_sst(3, 0, 100, 10, 0, (b"c:0", b"c:9")),
      mk_sst(4, 0, 100, 10, 0, (b"d:0", b"d:9")),
      mk_sst(100, 1, 100, 10, 0, (b"a:0", b"c:9")),
    ],
  };
  let mut in_flight = BTreeSet::new();
  in_flight.insert(SstId(100));
  assert!(
    planner
      .plan_with_in_flight(&conflict_snap, &in_flight)
      .is_none(),
    "conflict fallback must not bypass l0_trigger_cnt to compact a single L0 SST"
  );
}

#[test]
fn gv10_04_split_subcompactions_balances_by_size_byte() -> TestResult {
  // 10 tiny 1 KiB cold SSTs + 2 large 500 KiB hot SSTs across disjoint key ranges.
  let mut sst_li = Vec::new();
  for i in 0..10_u64 {
    let lo = format!("k:{i:02}:a");
    let hi = format!("k:{i:02}:z");
    sst_li.push(mk_sst(
      i + 1,
      1,
      1_024,
      10,
      0,
      (lo.as_bytes(), hi.as_bytes()),
    ));
  }
  sst_li.push(mk_sst(101, 1, 500_000, 1000, 0, (b"k:10:a", b"k:10:z")));
  sst_li.push(mk_sst(102, 1, 500_000, 1000, 0, (b"k:11:a", b"k:11:z")));

  let specs = split_subcompactions(
    &sst_li,
    2,
    SubcompactCfg {
      target_subjob_cnt: 2,
      min_subcompaction_bytes: 1,
      max_output_sst_bytes: 0,
    },
    None,
  );
  assert_eq!(specs.len(), 2);
  let byte_of = |id: SstId| -> u64 {
    sst_li
      .iter()
      .find(|s| s.id == id)
      .map_or(0, |s| s.size_byte)
  };
  let part0_bytes: u64 = specs[0].input_sst_li.iter().copied().map(byte_of).sum();
  let part1_bytes: u64 = specs[1].input_sst_li.iter().copied().map(byte_of).sum();
  assert!(
    part0_bytes >= 400_000 && part1_bytes >= 400_000,
    "byte-weighted split must balance hot bytes across subjobs: part0={part0_bytes}, part1={part1_bytes}"
  );
  Ok(())
}

#[test]
fn gv10_15_settled_watermarks_index_handles_multiple_committed_jobs() -> TestResult {
  block_on(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj, "gv10-15").with_manifest_fence(1, 0);
    let policy = SchedPolicy {
      l0_trigger_cnt: 4,
      level_base_byte: 1_000_000,
      level_ratio: 10,
      tombstone_pct: 30,
      max_level: 2,
    };
    let mut sched = CompactionScheduler::new(store.clone(), policy, FilterKeyDomain::UserKeyPrefix)
      .with_gc_safe_point(500);

    let snap = LevelSnapshot {
      sst_li: vec![
        mk_sst(10, 2, 100, 10, 6, (b"a:0", b"a:9")),
        mk_sst(11, 2, 100, 10, 6, (b"b:0", b"b:9")),
      ],
    };
    for idx in 0..2_u64 {
      let job = sched
        .maybe_schedule(&snap, 100 + idx)
        .await?
        .ok_or("expected bottommost job")?;
      let claimed = store
        .claim_job("w", 110 + idx)
        .await?
        .ok_or("expected claim")?;
      store
        .mark_compacted(job.id, "w", claimed.epoch, vec![SstId(20 + idx)], 120 + idx)
        .await?;
      sched
        .commit_ready(
          |j, base| async move {
            Ok(PublishedManifestProof {
              job_id: j.id,
              job_epoch: j.epoch,
              shard: j.shard,
              base_manifest_ver: base,
              published_manifest_ver: base + 1,
              output_sst_li: j.output_sst_li,
            })
          },
          130 + idx,
        )
        .await?;
    }

    let settled = LevelSnapshot {
      sst_li: vec![
        mk_sst(20, 2, 100, 10, 6, (b"a:0", b"a:9")),
        mk_sst(21, 2, 100, 10, 6, (b"b:0", b"b:9")),
      ],
    };
    assert!(
      sched.maybe_schedule(&settled, 200).await?.is_none(),
      "both committed bottommost outputs must hit settled_watermarks at safe_point=500"
    );
    Ok(())
  })
}
