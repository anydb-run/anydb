#[path = "support/sst_decode.rs"]
mod sst_decode;

use anydb_kv_compact_sched::{CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome, sst_obj_key};
use anydb_kv_format::{EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionManifestFence, SstId};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;
use sst_decode::decode_sst;

#[test]
fn rl7_02_high_tombstone_l1_overlap_closure_and_tombstone_drop() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "shard/72";
    let obj = MemObjStore::new();

    // Counterexample 1: older L1 sst_B(id=5, k=v_old) overlaps newer L1 sst_A(id=10, k=Delete, 50% tombstones).
    let mut b_old = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
    b_old.push(b"k", EntryKind::Put, b"v_old").unwrap();
    b_old.push(b"k_keep", EntryKind::Put, b"alive").unwrap();
    let bytes_old = b_old.finish().unwrap().bytes;

    let mut b_del = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
    b_del.push(b"k", EntryKind::Delete, &[]).unwrap();
    b_del.push(b"k_other", EntryKind::Put, b"v_other").unwrap();
    let bytes_del = b_del.finish().unwrap().bytes;

    obj
      .put(
        &sst_obj_key(scope, SstId(5)).unwrap(),
        &bytes_old,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(10)).unwrap(),
        &bytes_del,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let sched = CompactionScheduler::new(
      store.clone(),
      SchedPolicy {
        l0_trigger_cnt: 4,
        level_base_byte: 1_000_000,
        level_ratio: 10,
        tombstone_pct: 30,
        max_level: 2,
      },
      FilterKeyDomain::FullKey,
    );
    let snap = LevelSnapshot {
      sst_li: vec![
        SstMeta {
          id: SstId(10),
          level: 1,
          size_byte: bytes_del.len() as u64,
          entry_cnt: 2,
          tombstone_cnt: 1,
          min_key: b"k".to_vec(),
          max_key: b"k_other".to_vec(),
        },
        SstMeta {
          id: SstId(5),
          level: 1,
          size_byte: bytes_old.len() as u64,
          entry_cnt: 2,
          tombstone_cnt: 0,
          min_key: b"k".to_vec(),
          max_key: b"k_keep".to_vec(),
        },
      ],
    };
    let job = sched.maybe_schedule(&snap, 100).await.unwrap().unwrap();
    assert_eq!(job.target_level, 2);
    assert_eq!(job.input_sst_li, vec![SstId(5), SstId(10)]);

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-rl7-02-c1".into(),
        bottommost_level: 2,
        next_output_sst_id: 200,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await.unwrap() else {
      panic!("expected L1->L2 compaction");
    };
    let out_raw = obj
      .get(&sst_obj_key(scope, output_sst_id).unwrap())
      .await
      .unwrap();
    let decoded = decode_sst(&out_raw.data).unwrap();
    assert!(
      !decoded.iter().any(|e| e.key == b"k"),
      "deleted key `k` must neither survive as tombstone at bottommost nor resurrect v_old"
    );
    assert_eq!(decoded.len(), 2);
  }));
}

#[test]
fn rl7_02_protects_bottommost_tombstone_until_deeper_overlap_is_merged() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "shard/73";
    let obj = MemObjStore::new();

    let mut l1_b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
    l1_b.push(b"k", EntryKind::Delete, &[]).unwrap();
    l1_b.push(b"k_live", EntryKind::Put, b"v_live").unwrap();
    let l1_bytes = l1_b.finish().unwrap().bytes;

    let mut l2_b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(2).unwrap();
    l2_b.push(b"k", EntryKind::Put, b"v_old").unwrap();
    let l2_bytes = l2_b.finish().unwrap().bytes;

    obj
      .put(
        &sst_obj_key(scope, SstId(10)).unwrap(),
        &l1_bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(2)).unwrap(),
        &l2_bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    // Case A: plan_jobs without `can_drop_tombstones: true` even when target_level == bottommost_level (2)
    // must conservatively preserve the Delete tombstone so older L2 v_old cannot resurrect.
    let store_a = CompactionsStore::new(obj.clone(), "shard/73-a").with_manifest_fence(1, 100);
    obj
      .put(
        &sst_obj_key("shard/73-a", SstId(10)).unwrap(),
        &l1_bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    store_a
      .plan_jobs(ShardId::new(73), vec![SstId(10)], 2, fence, 100)
      .await
      .unwrap();
    let mut worker_a = CompactionWorker::new(
      store_a,
      WorkerCfg {
        worker_id: "w-rl7-02-c2a".into(),
        bottommost_level: 2,
        next_output_sst_id: 20,
      },
    );
    let WorkerOutcome::Compacted {
      output_sst_id: out_a,
      ..
    } = worker_a.run_once(150).await.unwrap()
    else {
      panic!("expected compaction");
    };
    let dec_a = decode_sst(
      &obj
        .get(&sst_obj_key("shard/73-a", out_a).unwrap())
        .await
        .unwrap()
        .data,
    )
    .unwrap();
    assert_eq!(dec_a[0].key, b"k");
    assert_eq!(
      dec_a[0].value, None,
      "missing can_drop_tombstones proof must retain tombstone conservatively"
    );

    // Case B: Scheduler includes overlapping L2 sst_D(id=2) with L1(id=10) and sets can_drop_tombstones = true
    // -> tombstone is safely dropped after canceling out older v_old.
    let store_b = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let sched_b = CompactionScheduler::new(
      store_b.clone(),
      SchedPolicy {
        l0_trigger_cnt: 4,
        level_base_byte: 1_000_000,
        level_ratio: 10,
        tombstone_pct: 30,
        max_level: 2,
      },
      FilterKeyDomain::FullKey,
    );
    let snap = LevelSnapshot {
      sst_li: vec![
        SstMeta {
          id: SstId(10),
          level: 1,
          size_byte: l1_bytes.len() as u64,
          entry_cnt: 2,
          tombstone_cnt: 1,
          min_key: b"k".to_vec(),
          max_key: b"k_live".to_vec(),
        },
        SstMeta {
          id: SstId(2),
          level: 2,
          size_byte: l2_bytes.len() as u64,
          entry_cnt: 1,
          tombstone_cnt: 0,
          min_key: b"k".to_vec(),
          max_key: b"k".to_vec(),
        },
      ],
    };
    let job_b = sched_b.maybe_schedule(&snap, 200).await.unwrap().unwrap();
    assert_eq!(job_b.input_sst_li, vec![SstId(2), SstId(10)]);
    let mut worker_b = CompactionWorker::new(
      store_b,
      WorkerCfg {
        worker_id: "w-rl7-02-c2b".into(),
        bottommost_level: 2,
        next_output_sst_id: 30,
      },
    );
    let WorkerOutcome::Compacted {
      output_sst_id: out_b,
      ..
    } = worker_b.run_once(250).await.unwrap()
    else {
      panic!("expected compaction");
    };
    let dec_b = decode_sst(
      &obj
        .get(&sst_obj_key(scope, out_b).unwrap())
        .await
        .unwrap()
        .data,
    )
    .unwrap();
    assert_eq!(dec_b.len(), 1);
    assert_eq!(dec_b[0].key, b"k_live");
  }));
}

#[test]
fn rl7_02_out_of_order_inputs_merge_by_authoritative_level_and_id() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "shard/74";
    let obj = MemObjStore::new();

    let mut b_new = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0).unwrap();
    b_new.push(b"k", EntryKind::Put, b"v_new").unwrap();
    let bytes_new = b_new.finish().unwrap().bytes;

    let mut b_old = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0).unwrap();
    b_old.push(b"k", EntryKind::Put, b"v_old").unwrap();
    let bytes_old = b_old.finish().unwrap().bytes;

    obj
      .put(
        &sst_obj_key(scope, SstId(10)).unwrap(),
        &bytes_new,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(5)).unwrap(),
        &bytes_old,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    // Intentionally pass out-of-order `[SstId(10), SstId(5)]` with explicit L0 levels!
    // Authoritative `(level DESC, sst_id ASC)` must rank `SstId(10)` above `SstId(5)` -> outputs `v_new`.
    store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(74),
        input_sst_li: vec![SstId(10), SstId(5)],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(10)), (0, SstId(5))],
        now_ms: 100,
      })
      .await
      .unwrap();

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-rl7-02-c3".into(),
        bottommost_level: 6,
        next_output_sst_id: 50,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await.unwrap() else {
      panic!("expected compaction");
    };
    let decoded = decode_sst(
      &obj
        .get(&sst_obj_key(scope, output_sst_id).unwrap())
        .await
        .unwrap()
        .data,
    )
    .unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].key, b"k");
    assert_eq!(decoded[0].value.as_deref(), Some(&b"v_new"[..]));
  }));
}
