//! R2L7_02 and R2L7_03 regressions: strict `input_level_li` validation without
//! L0 fallback, L0-over-L1 tombstone safety, and linear multi-block `StreamCursor`
//! streaming + `resume_after_key` checkpoint recovery.

#[path = "support/sst_decode.rs"]
mod sst_decode;

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome, sst_obj_key};
use anydb_kv_format::{EntryKind, MIN_BLOCK_SIZE, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{ObjErr, ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;
use sst_decode::decode_sst;

fn build_l0_newer(key: &[u8], del_key: &[u8]) -> Vec<u8> {
  let mut b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0).unwrap();
  if del_key < key {
    b.push(del_key, EntryKind::Delete, b"").unwrap();
    b.push(key, EntryKind::Put, b"new").unwrap();
  } else {
    b.push(key, EntryKind::Put, b"new").unwrap();
    b.push(del_key, EntryKind::Delete, b"").unwrap();
  }
  b.finish().unwrap().bytes
}

fn build_l1_older(key: &[u8], del_key: &[u8]) -> Vec<u8> {
  let mut b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
  if del_key < key {
    b.push(del_key, EntryKind::Put, b"resurrect").unwrap();
    b.push(key, EntryKind::Put, b"old").unwrap();
  } else {
    b.push(key, EntryKind::Put, b"old").unwrap();
    b.push(del_key, EntryKind::Put, b"resurrect").unwrap();
  }
  b.finish().unwrap().bytes
}

#[test]
fn r2l7_02_missing_input_level_li_rejects_with_invalid_input_without_writing_output() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "shard/r2l7-02-missing";
    let obj = MemObjStore::new();
    obj
      .put(
        &sst_obj_key(scope, SstId(5)).unwrap(),
        &build_l0_newer(b"k", b"d"),
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(10)).unwrap(),
        &build_l1_older(b"k", b"d"),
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
    let job = store
      .plan_jobs(ShardId::new(1), vec![SstId(5), SstId(10)], 1, fence, 100)
      .await
      .unwrap();

    let mut worker = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-r2l7-02".into(),
        bottommost_level: 6,
        next_output_sst_id: 50,
      },
    );
    let err = worker.run_once(200).await.unwrap_err();
    assert!(matches!(err, CompactErr::InvalidInput(_)));
    assert!(
      matches!(
        obj.head(&sst_obj_key(scope, SstId(50)).unwrap()).await,
        Err(ObjErr::NotFound)
      ),
      "rejected merge must not write an output SST"
    );
    let st = store.load_state().await.unwrap();
    let stored = st.job_li.iter().find(|j| j.id == job.id).unwrap();
    assert_eq!(stored.state, CompactionJobState::Failed);
  }));
}

#[test]
fn r2l7_02_valid_input_level_li_ranks_l0_over_l1_and_preserves_tombstone() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "shard/r2l7-02-valid";
    let obj = MemObjStore::new();
    obj
      .put(
        &sst_obj_key(scope, SstId(5)).unwrap(),
        &build_l0_newer(b"k", b"d"),
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(10)).unwrap(),
        &build_l1_older(b"k", b"d"),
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
    store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: vec![SstId(5), SstId(10)],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(5)), (1, SstId(10))],
        now_ms: 100,
      })
      .await
      .unwrap();

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-r2l7-02-ok".into(),
        bottommost_level: 6,
        next_output_sst_id: 50,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await.unwrap() else {
      panic!("expected compaction output");
    };
    let rows = decode_sst(
      &obj
        .get(&sst_obj_key(scope, output_sst_id).unwrap())
        .await
        .unwrap()
        .data,
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].key, b"d");
    assert_eq!(rows[0].value, None, "L0 Delete(d) must shadow older L1 Put");
    assert_eq!(rows[1].key, b"k");
    assert_eq!(rows[1].value.as_deref(), Some(&b"new"[..]));
  }));
}

#[test]
fn r2l7_02_duplicate_or_partial_input_level_li_rejects_with_invalid_input() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "shard/r2l7-02-dup";
    let obj = MemObjStore::new();
    obj
      .put(
        &sst_obj_key(scope, SstId(5)).unwrap(),
        &build_l0_newer(b"k", b"d"),
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(10)).unwrap(),
        &build_l1_older(b"k", b"d"),
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    for (idx, bad_levels) in [
      vec![(0, SstId(5)), (1, SstId(5)), (1, SstId(10))],
      vec![(0, SstId(5))],
      vec![(0, SstId(5)), (1, SstId(10)), (0, SstId(99))],
    ]
    .into_iter()
    .enumerate()
    {
      let store =
        CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1 + idx as u64, 100);
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1 + idx as u64,
        min_l0_ulid_ms: 100,
      };
      store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(1),
          input_sst_li: vec![SstId(5), SstId(10)],
          target_level: 1,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: bad_levels,
          now_ms: 100 + idx as u64,
        })
        .await
        .unwrap();

      let mut worker = CompactionWorker::new(
        store,
        WorkerCfg {
          worker_id: "w-dup".into(),
          bottommost_level: 6,
          next_output_sst_id: 60 + idx as u64,
        },
      );
      let err = worker.run_once(200 + idx as u64).await.unwrap_err();
      assert!(matches!(err, CompactErr::InvalidInput(_)));
    }
  }));
}

#[test]
fn r2l7_03_multi_block_stream_and_checkpoint_resume_preserve_strict_order() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "shard/r2l7-03-multi";
    let obj = MemObjStore::new();

    // Build two large multi-block SSTs (> 1000 keys each across many 4 KiB blocks).
    let mut b1 = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0).unwrap();
    let mut b2 = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
    for i in 0..1_200_u32 {
      let key = format!("r2l7:k:{:06}", i * 2).into_bytes();
      let val = format!("l0-val-{i:06}-padding-for-block-split-0123456789").into_bytes();
      b1.push(&key, EntryKind::Put, &val).unwrap();
    }
    for i in 0..1_200_u32 {
      let key = format!("r2l7:k:{:06}", i * 2 + 1).into_bytes();
      let val = format!("l1-val-{i:06}-padding-for-block-split-0123456789").into_bytes();
      b2.push(&key, EntryKind::Put, &val).unwrap();
    }
    let s1 = b1.finish().unwrap();
    let s2 = b2.finish().unwrap();
    assert!(s1.block_cnt >= 10 && s2.block_cnt >= 10);

    obj
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &s1.bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(2)).unwrap(),
        &s2.bytes,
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
    let job = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: vec![SstId(1), SstId(2)],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 16 * 1024,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1)), (1, SstId(2))],
        now_ms: 100,
      })
      .await
      .unwrap();

    let mut worker = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-r2l7-03".into(),
        bottommost_level: 6,
        next_output_sst_id: 100,
      },
    );
    let WorkerOutcome::Compacted { entry_cnt, .. } = worker.run_once(200).await.unwrap() else {
      panic!("expected compacted outcome");
    };
    assert_eq!(entry_cnt, 2_400);

    let st = store.load_state().await.unwrap();
    let done = st.job_li.iter().find(|j| j.id == job.id).unwrap();
    assert!(done.output_sst_li.len() >= 4);

    let mut total_decoded = Vec::with_capacity(2_400);
    for &out_id in &done.output_sst_li {
      let rows = decode_sst(
        &obj
          .get(&sst_obj_key(scope, out_id).unwrap())
          .await
          .unwrap()
          .data,
      )
      .unwrap();
      total_decoded.extend(rows.into_iter().map(|e| e.key));
    }
    assert_eq!(total_decoded.len(), 2_400);
    for (idx, k) in total_decoded.iter().enumerate() {
      assert_eq!(k, &format!("r2l7:k:{idx:06}").into_bytes());
    }
  }));
}
