//! Regression tests for GV5_33: O(N log N) LevelIndex planning, L0 conflict-free subset
//! scheduling around in-flight ranges, and bottommost tombstone watermark stop conditions.

use core::{
  cell::RefCell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{collections::BTreeSet, rc::Rc};

use anydb_kv_compact_sched::{
  CompactionPlanner, CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta,
};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_format::FilterKeyDomain;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionManifestFence, PublishedManifestProof, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::Epoch;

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

#[derive(Clone, Default)]
struct MemObjWrapper(Rc<RefCell<MemObjStore>>);

impl ObjStore for MemObjWrapper {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let inner = self.0.borrow().clone();
    inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let inner = self.0.borrow().clone();
    inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let inner = self.0.borrow().clone();
    inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    let inner = self.0.borrow().clone();
    inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let inner = self.0.borrow().clone();
    inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let inner = self.0.borrow().clone();
    inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let inner = self.0.borrow().clone();
    inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn gv5_33_l0_schedules_conflict_free_subset_around_inflight_range() {
  let planner = CompactionPlanner::new(
    SchedPolicy {
      l0_trigger_cnt: 3,
      level_base_byte: 1_000_000,
      level_ratio: 10,
      tombstone_pct: 50,
      max_level: 4,
    },
    FilterKeyDomain::FullKey,
  );

  // L0 has 4 free SSTs across disjoint key ranges, but L0(1) overlaps in-flight L1(100).
  // Planner must pick the conflict-free L0 run [2, 3, 4] rather than stalling L0 entirely.
  let snap = LevelSnapshot {
    sst_li: vec![
      mk_sst(1, 0, 100, 10, 0, (b"a:0", b"a:9")),
      mk_sst(100, 1, 100, 10, 0, (b"a:5", b"b:1")),
      mk_sst(2, 0, 100, 10, 0, (b"c:0", b"c:9")),
      mk_sst(3, 0, 100, 10, 0, (b"d:0", b"d:9")),
      mk_sst(4, 0, 100, 10, 0, (b"e:0", b"e:9")),
    ],
  };
  let mut in_flight = BTreeSet::new();
  in_flight.insert(SstId(100));

  let plan = planner
    .plan_with_in_flight(&snap, &in_flight)
    .expect("expected conflict-free L0 subset plan");
  assert_eq!(plan.target_level, 1);
  assert_eq!(plan.input_sst_li, vec![SstId(2), SstId(3), SstId(4)]);
}

#[test]
fn gv5_33_bottommost_tombstone_stops_after_watermark_until_safepoint_advances() {
  block_on(Box::pin(async {
    let obj = MemObjWrapper::default();
    let store = CompactionsStore::new(obj, "gv5-33-bm").with_manifest_fence(1, 0);
    let policy = SchedPolicy {
      l0_trigger_cnt: 4,
      level_base_byte: 1_000_000,
      level_ratio: 10,
      tombstone_pct: 30,
      max_level: 2,
    };
    let mut sched = CompactionScheduler::new(store.clone(), policy, FilterKeyDomain::UserKeyPrefix)
      .with_gc_safe_point(500_000);

    // Schedule L2 tombstone cleanup once at gc_safe_point = 500_000.
    let snap1 = LevelSnapshot {
      sst_li: vec![mk_sst(10, 2, 100, 10, 6, (b"k:a", b"k:z"))],
    };
    let job = sched
      .maybe_schedule(&snap1, 100)
      .await
      .unwrap()
      .expect("initial bottommost cleanup must schedule");
    let claimed = store.claim_job("w-bm", 110).await.unwrap().unwrap();
    assert_eq!(claimed.id, job.id);
    store
      .mark_compacted(job.id, "w-bm", claimed.epoch, vec![SstId(20)], 120)
      .await
      .unwrap();
    let committed = sched
      .commit_ready(
        |j, base_ver| async move {
          Ok(PublishedManifestProof {
            job_id: j.id,
            job_epoch: j.epoch,
            shard: j.shard,
            base_manifest_ver: base_ver,
            published_manifest_ver: base_ver + 1,
            output_sst_li: j.output_sst_li,
          })
        },
        130,
      )
      .await
      .unwrap();
    assert_eq!(committed.len(), 1);

    // Suppose output SST 20 still holds MVCC tombstones newer than 500_000 (>= 30% ratio).
    // Scheduling again at the SAME watermark 500_000 must stop instead of self-compacting forever.
    let snap2 = LevelSnapshot {
      sst_li: vec![mk_sst(20, 2, 100, 10, 5, (b"k:a", b"k:z"))],
    };
    assert!(
      sched.maybe_schedule(&snap2, 200).await.unwrap().is_none(),
      "bottommost SST already compacted at >= safe_point must not re-trigger"
    );

    // Advancing gc_safe_point strictly past 500_000 re-arms bottommost compaction once.
    sched.set_gc_safe_point(Some(700_000));
    let job2 = sched
      .maybe_schedule(&snap2, 300)
      .await
      .unwrap()
      .expect("advancing gc_safe_point must re-arm bottommost cleanup");
    assert_eq!(job2.input_sst_li, vec![SstId(20)]);
  }));
}

#[test]
fn gv5_33_level_index_handles_large_sorted_levels_and_deeper_overlap() {
  let planner = CompactionPlanner::new(
    SchedPolicy {
      l0_trigger_cnt: 4,
      level_base_byte: 500,
      level_ratio: 10,
      tombstone_pct: 50,
      max_level: 4,
    },
    FilterKeyDomain::FullKey,
  );
  let mut sst_li = Vec::with_capacity(401);
  for i in 0..200_u64 {
    let min_k = format!("k:{i:04}:a");
    let max_k = format!("k:{i:04}:z");
    sst_li.push(mk_sst(
      1_000 + i,
      1,
      100,
      10,
      0,
      (min_k.as_bytes(), max_k.as_bytes()),
    ));
    sst_li.push(mk_sst(
      2_000 + i,
      2,
      50 + i,
      10,
      0,
      (min_k.as_bytes(), max_k.as_bytes()),
    ));
  }
  // Deeper L3 SST overlapping only key 0000 must block dropping tombstones for seed 1000 only.
  sst_li.push(mk_sst(3_000, 3, 100, 10, 0, (b"k:0000:a", b"k:0000:m")));
  let snap = LevelSnapshot { sst_li };
  let plan = planner.plan(&snap).expect("expected L1->L2 seed plan");
  assert_eq!(plan.input_sst_li, vec![SstId(2_000), SstId(1_000)]);
  assert!(!plan.can_drop_tombstones);
}
