use core::future::Future;
#[path = "support/sst_encode.rs"]
mod sst_encode;

use core::{cell::RefCell, time::Duration};
use std::rc::Rc;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactionWorker, LocalNotify, LoopCfg, WorkerCfg, run_worker_loop, sst_obj_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{Runtime, spawn_local, time::sleep};
use sst_encode::{SstEntry, encode_sst};

#[derive(Clone)]
struct GateBlockedSstObj {
  inner: MemObjStore,
  blocked_sst_key: Rc<RefCell<Option<Box<str>>>>,
  gate: Rc<LocalNotify>,
}

impl GateBlockedSstObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      blocked_sst_key: Rc::new(RefCell::new(None)),
      gate: Rc::new(LocalNotify::new()),
    }
  }
}

impl ObjStreamStore for GateBlockedSstObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for GateBlockedSstObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let blocked = self
      .blocked_sst_key
      .borrow()
      .as_deref()
      .is_some_and(|k| k == key.as_str());
    if blocked {
      self.gate.notified().await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn os3_02_orthogonal_writer_fence_and_compactor_failover_loop() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let obj = GateBlockedSstObj::new();
    let scope = "shard:1";

    // Advance writer fence independently to Epoch(5), simulating LsmEngine failover.
    assert_eq!(
      obj.inner.fence_epoch(scope, Epoch(5)).await.unwrap(),
      Epoch(5)
    );

    // Advance compactor fence independently to Epoch(2) on its dedicated fence scope.
    let mut coord = CompactionsStore::new(obj.inner.clone(), scope);
    assert_eq!(coord.fence_scope(), "compact:shard:1");
    assert_eq!(coord.advance_epoch(Epoch(2)).await.unwrap(), Epoch(2));

    let sst1 = encode_sst(&[SstEntry {
      key: b"k1".to_vec(),
      seq: 1,
      value: Some(b"v1".to_vec()),
    }])
    .unwrap();
    let sst2 = encode_sst(&[SstEntry {
      key: b"k2".to_vec(),
      seq: 2,
      value: Some(b"v2".to_vec()),
    }])
    .unwrap();
    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    let k2 = sst_obj_key(scope, SstId(2)).unwrap();
    obj
      .inner
      .put(&k2, &sst2, PutCond::if_absent())
      .await
      .unwrap();

    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(2),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let job1 = coord
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 10)
      .await
      .unwrap();
    // Claim job1 with a dead worker and stale wall timestamp so worker loop must reclaim it.
    let _dead_claim = coord.claim_job("dead-worker", 10).await.unwrap().unwrap();

    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let obj_w = obj.clone();
    let handle = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("live-worker"),
        poll_ms: 5,
        heartbeat_ms: 25,
        lease_timeout_ms: 50,
        shutdown_grace_ms: 20,
        max_job_cnt: 1,
        bottommost_level: 6,
        staging_dir: None,
      };
      run_worker_loop(obj_w, &cfg, stop_c.notified()).await
    });

    for _ in 0..200 {
      let st = coord.load_state().await.unwrap();
      if st.job_li[0].state == CompactionJobState::Compacted {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    let st_after_job1 = coord.load_state().await.unwrap();
    assert_eq!(st_after_job1.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(
      st_after_job1.job_li[0].worker_id.as_deref(),
      Some("live-worker")
    );

    // Block SST 2 so job2 stays Running when stop_fut triggers graceful lease release under Epoch(2).
    *obj.blocked_sst_key.borrow_mut() = Some(Box::from(k2.as_str()));
    let job2 = coord
      .plan_jobs(ShardId::new(1), vec![SstId(2)], 6, fence, 200)
      .await
      .unwrap();

    for _ in 0..200 {
      let st = coord.load_state().await.unwrap();
      if st
        .job_li
        .iter()
        .any(|j| j.id == job2.id && j.state == CompactionJobState::Running)
      {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    stop.notify_one();
    handle.await.unwrap().unwrap();
    *obj.blocked_sst_key.borrow_mut() = None;
    obj.gate.notify_one();

    let final_st = coord.load_state().await.unwrap();
    let j1 = final_st.job_li.iter().find(|j| j.id == job1.id).unwrap();
    let j2 = final_st.job_li.iter().find(|j| j.id == job2.id).unwrap();
    assert_eq!(j1.state, CompactionJobState::Compacted);
    assert_eq!(j2.state, CompactionJobState::Submitted);
    assert_eq!(j2.worker_id, None);
    // Writer epoch on shard:1 remains untouched at Epoch(5).
    assert!(matches!(
      obj.inner.fence_epoch(scope, Epoch(5)).await,
      Err(ObjErr::StaleEpoch {
        expected: Epoch(6),
        actual: Epoch(5),
      })
    ));
  }));
}

#[test]
fn os3_02_zombie_worker_upload_sst_rejected_with_stale_epoch_and_zero_orphans() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "shard:zombie";
    let sst1 = encode_sst(&[SstEntry {
      key: b"zk".to_vec(),
      seq: 1,
      value: Some(b"zv".to_vec()),
    }])
    .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let coord = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    coord
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 100)
      .await
      .unwrap();

    // Old worker claims job at Epoch(1), then coordinator advances compactor_epoch to Epoch(2).
    let mut zombie = CompactionWorker::new(
      CompactionsStore::new(obj.clone(), scope).with_epoch(Epoch(1)),
      WorkerCfg {
        worker_id: "zombie-w1".into(),
        bottommost_level: 6,
        next_output_sst_id: 10,
      },
    );
    let obj_inner = obj.clone();
    let job_claimed = CompactionsStore::new(obj_inner.clone(), scope)
      .claim_job("zombie-w1", 110)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(job_claimed.worker_id.as_deref(), Some("zombie-w1"));

    // Now advance coordinator epoch to 2 while zombie worker still holds Epoch(1).
    let mut coord2 = CompactionsStore::new(obj_inner.clone(), scope);
    assert_eq!(coord2.advance_epoch(Epoch(2)).await.unwrap(), Epoch(2));

    // Re-queue a second Submitted job via coord2? No: directly run zombie CompactionWorker and
    // also test a claimed job reaching upload_sst_part by advancing fence inside fence_epoch!
    // First verify zombie claim path fails with StaleEpoch.
    let err = zombie.run_once(120).await.unwrap_err();
    assert!(matches!(
      err,
      CompactErr::StaleEpoch {
        expected: Epoch(2),
        actual: Epoch(1),
      }
    ));

    // Second verify the exact upload_sst_part path: zombie claims job under Epoch(1) via
    // BlockingObj, coordinator calls advance_epoch(Epoch(2)), then zombie proceeds to upload SST!
    let obj_gate = GateBlockedSstObj::new();
    let scope2 = "shard:zombie2";
    let k1 = sst_obj_key(scope2, SstId(1)).unwrap();
    obj_gate
      .inner
      .put(&k1, &sst1, PutCond::if_absent())
      .await
      .unwrap();
    *obj_gate.blocked_sst_key.borrow_mut() = Some(Box::from(k1.as_str()));

    let mut coord_z2 = CompactionsStore::new(obj_gate.inner.clone(), scope2);
    coord_z2
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 100)
      .await
      .unwrap();

    let mut zombie2 = CompactionWorker::new(
      CompactionsStore::new(obj_gate.clone(), scope2).with_epoch(Epoch(1)),
      WorkerCfg {
        worker_id: "zombie-w2".into(),
        bottommost_level: 6,
        next_output_sst_id: 77,
      },
    );
    let zombie_task = spawn_local(async move { zombie2.run_once(130).await });

    // Wait until zombie2 has claimed the job and entered execute_one_job (paused at input SST read).
    for _ in 0..100 {
      if coord_z2.load_state().await.unwrap().job_li[0].state == CompactionJobState::Running {
        break;
      }
      sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(
      coord_z2.load_state().await.unwrap().job_li[0].state,
      CompactionJobState::Running
    );

    // Coordinator advances compactor_epoch to Epoch(2) before zombie2 writes any output SST.
    assert_eq!(coord_z2.advance_epoch(Epoch(2)).await.unwrap(), Epoch(2));

    // Unblock zombie2 so it reaches upload_sst_part(SstId(77)) with stale Epoch(1).
    *obj_gate.blocked_sst_key.borrow_mut() = None;
    obj_gate.gate.notify_one();

    let res = zombie_task.await.unwrap();
    assert!(
      matches!(
        res,
        Err(CompactErr::StaleEpoch {
          expected: Epoch(2),
          actual: Epoch(1),
        })
      ),
      "zombie upload_sst_part must return StaleEpoch, got {res:?}"
    );

    // Verify zero orphan output SSTs were written to object storage.
    let sst_page = obj_gate
      .inner
      .list_page(&ListPageReq::prefix("shard/zombie2/sst/", 64))
      .await
      .unwrap();
    assert_eq!(sst_page.item_li.len(), 1);
    assert_eq!(sst_page.item_li[0].key, k1);
  }));
}
