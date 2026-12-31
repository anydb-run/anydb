use core::future::Future;

use hio::Runtime;
#[path = "support/sst_encode.rs"]
mod sst_encode;

use std::{cell::RefCell, rc::Rc, time::Duration};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{LocalNotify, LoopCfg, run_worker_loop, sst_obj_key};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{spawn_local, time::sleep};
use sst_encode::{SstEntry, encode_sst};

#[derive(Clone)]
struct BlockingGetObj {
  inner: MemObjStore,
  block_get_key: Rc<RefCell<Option<Box<str>>>>,
  get_gate: Rc<LocalNotify>,
}

impl BlockingGetObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      block_get_key: Rc::new(RefCell::new(None)),
      get_gate: Rc::new(LocalNotify::new()),
    }
  }
}

impl ObjStreamStore for BlockingGetObj {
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

impl ObjStore for BlockingGetObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let blocked = self
      .block_get_key
      .borrow()
      .as_deref()
      .is_some_and(|target| target == key.as_str());
    if blocked {
      self.get_gate.notified().await;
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
fn if132_shared_runner_multi_scope_distinct_worker_id_and_dynamic_sst() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    for (scope, shard_num, existing_max) in [("shard:1", 1_u64, 10_u64), ("shard:2", 2_u64, 20_u64)]
    {
      let sst1 = encode_sst(&[SstEntry {
        key: b"k1".to_vec(),
        seq: 1,
        value: Some(b"old".to_vec()),
      }])
      .unwrap();
      let sst2 = encode_sst(&[SstEntry {
        key: b"k1".to_vec(),
        seq: 2,
        value: Some(b"new".to_vec()),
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
      obj
        .put(
          &sst_obj_key(scope, SstId(existing_max)).unwrap(),
          &sst2,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
      let store = CompactionsStore::new(obj.clone(), scope);
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1,
        min_l0_ulid_ms: 100,
      };
      store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(shard_num),
          input_sst_li: vec![SstId(1), SstId(existing_max)],
          target_level: 6,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: true,
          input_level_li: vec![(0, SstId(1)), (0, SstId(existing_max))],
          now_ms: 100,
        })
        .await
        .unwrap();
    }

    let stop1 = Rc::new(LocalNotify::new());
    let stop2 = Rc::new(LocalNotify::new());
    let stop1_c = Rc::clone(&stop1);
    let stop2_c = Rc::clone(&stop2);
    let obj1 = obj.clone();
    let obj2 = obj.clone();

    let h1 = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("node-alpha"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 2_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 2,
        bottommost_level: 6,
        staging_dir: None,
      };
      run_worker_loop(obj1, &cfg, stop1_c.notified()).await
    });
    let h2 = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("node-beta"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 2_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 2,
        bottommost_level: 6,
        staging_dir: None,
      };
      run_worker_loop(obj2, &cfg, stop2_c.notified()).await
    });

    let s1 = CompactionsStore::new(obj.clone(), "shard:1");
    let s2 = CompactionsStore::new(obj.clone(), "shard:2");
    for _ in 0..200 {
      let st1 = s1.load_state().await.unwrap();
      let st2 = s2.load_state().await.unwrap();
      if st1.job_li[0].state == CompactionJobState::Compacted
        && st2.job_li[0].state == CompactionJobState::Compacted
      {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    stop1.notify_one();
    stop2.notify_one();
    h1.await.unwrap().unwrap();
    h2.await.unwrap().unwrap();

    let st1 = s1.load_state().await.unwrap();
    let st2 = s2.load_state().await.unwrap();
    assert_eq!(st1.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(st2.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(st1.job_li[0].output_sst_li, vec![SstId(11)]);
    assert_eq!(st2.job_li[0].output_sst_li, vec![SstId(21)]);
    for job in [&st1.job_li[0], &st2.job_li[0]] {
      assert!(matches!(
        job.worker_id.as_deref(),
        Some("node-alpha") | Some("node-beta")
      ));
    }
  }));
}

#[test]
fn if132_shared_runner_graceful_drain_releases_running_jobs_to_submitted() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let obj = BlockingGetObj::new();
    let scope = "shard:3";
    let sst1 = encode_sst(&[SstEntry {
      key: b"k".to_vec(),
      seq: 1,
      value: Some(b"v1".to_vec()),
    }])
    .unwrap();
    let key1 = sst_obj_key(scope, SstId(1)).unwrap();
    obj
      .inner
      .put(&key1, &sst1, PutCond::if_absent())
      .await
      .unwrap();
    *obj.block_get_key.borrow_mut() = Some(Box::from(key1.as_str()));

    let store = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    store
      .plan_jobs(ShardId::new(3), vec![SstId(1)], 6, fence, 100)
      .await
      .unwrap();

    let stop1 = Rc::new(LocalNotify::new());
    let stop1_c = Rc::clone(&stop1);
    let obj1 = obj.clone();
    let h1 = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("drain-node-1"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 5_000,
        shutdown_grace_ms: 20,
        max_job_cnt: 1,
        bottommost_level: 6,
        staging_dir: None,
      };
      run_worker_loop(obj1, &cfg, stop1_c.notified()).await
    });

    for _ in 0..200 {
      let st = store.load_state().await.unwrap();
      if st.job_li[0].state == CompactionJobState::Running {
        break;
      }
      sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(
      store.load_state().await.unwrap().job_li[0]
        .worker_id
        .as_deref(),
      Some("drain-node-1")
    );

    // Trigger stop while job is stalled; drain must return job to Submitted rather than Failed.
    stop1.notify_one();
    h1.await.unwrap().unwrap();

    let after_drain = store.load_state().await.unwrap();
    assert_eq!(after_drain.job_li[0].state, CompactionJobState::Submitted);
    assert_eq!(after_drain.job_li[0].worker_id, None);
    assert_eq!(after_drain.job_li[0].err_msg, None);

    // Unblock I/O and start a restarted worker; job must be reclaimed and completed cleanly.
    *obj.block_get_key.borrow_mut() = None;
    obj.get_gate.notify_one();

    let stop2 = Rc::new(LocalNotify::new());
    let stop2_c = Rc::clone(&stop2);
    let obj2 = obj.clone();
    let h2 = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("drain-node-2"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 5_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
        staging_dir: None,
      };
      run_worker_loop(obj2, &cfg, stop2_c.notified()).await
    });

    for _ in 0..200 {
      let st = store.load_state().await.unwrap();
      if st.job_li[0].state == CompactionJobState::Compacted {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    stop2.notify_one();
    h2.await.unwrap().unwrap();

    let final_st = store.load_state().await.unwrap();
    assert_eq!(final_st.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(
      final_st.job_li[0].worker_id.as_deref(),
      Some("drain-node-2")
    );
    assert_eq!(final_st.job_li[0].output_sst_li, vec![SstId(2)]);
  }));
}
