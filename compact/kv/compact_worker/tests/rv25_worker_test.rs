#[path = "support/sst_decode.rs"]
mod sst_decode;
#[path = "support/sst_encode.rs"]
mod sst_encode;

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{collections::BTreeSet, io::Error, rc::Rc};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  LocalNotify, LoopCfg, release_worker_scope_li, run_worker_loop, sst_obj_key,
};
use anydb_kv_format::{FOOTER_LEN, SstFooter};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{
  Runtime, spawn_local,
  time::{set_wall_clock_us, sleep, try_now_ms, try_wall_clock_ms},
};
use sst_decode::decode_sst;
use sst_encode::{SstEntry, encode_sst};

#[derive(Clone)]
struct FaultyObjStore {
  inner: MemObjStore,
  conflict_put_prefix: Rc<RefCell<Option<String>>>,
  fail_get_prefix: Rc<RefCell<Option<String>>>,
  fail_get_hits: Rc<Cell<u64>>,
  fail_list: Rc<Cell<bool>>,
}

impl FaultyObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      conflict_put_prefix: Rc::new(RefCell::new(None)),
      fail_get_prefix: Rc::new(RefCell::new(None)),
      fail_get_hits: Rc::new(Cell::new(0)),
      fail_list: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for FaultyObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if let Some(ref pfx) = *self.conflict_put_prefix.borrow()
      && key.as_str().starts_with(pfx)
    {
      return Err(ObjErr::VersionConflict {
        expected: 1,
        actual: 2,
      });
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if let Some(ref pfx) = *self.fail_get_prefix.borrow()
      && key.as_str().starts_with(pfx)
    {
      self.fail_get_hits.set(self.fail_get_hits.get() + 1);
      return Err(ObjErr::Io(Box::new(Error::other(
        "transient object read error",
      ))));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if let Some(ref pfx) = *self.fail_get_prefix.borrow()
      && key.as_str().starts_with(pfx)
    {
      self.fail_get_hits.set(self.fail_get_hits.get() + 1);
      return Err(ObjErr::Io(Box::new(Error::other(
        "transient object range read error",
      ))));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if self.fail_list.get() {
      return Err(ObjErr::Io(Box::new(Error::other(
        "list_page temporarily unavailable",
      ))));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FaultyObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    if let Some(ref pfx) = *self.conflict_put_prefix.borrow()
      && init.key.as_str().starts_with(pfx)
    {
      return Err(ObjErr::VersionConflict {
        expected: 1,
        actual: 2,
      });
    }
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

#[test]
fn rv25_cross_node_monotonic_clock_skew_never_falsely_reclaims_active_lease() {
  let obj = MemObjStore::new();
  let scope = "clock-skew:1";
  let shared_wall_us = 1_700_000_000_000_000_u64;

  // Boot node A runtime early and advance its monotonic clock by > 250ms.
  let rt_a = Runtime::new().unwrap();
  rt_a.block_on(Box::pin(async {
    set_wall_clock_us(shared_wall_us);
    sleep(Duration::from_millis(300)).await;
    let store = CompactionsStore::new(obj.clone(), scope);
    let sst1 = encode_sst(&[SstEntry {
      key: b"k1".to_vec(),
      seq: 1,
      value: Some(b"v1".to_vec()),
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
    store
      .plan_jobs(
        ShardId::new(1),
        vec![SstId(1)],
        6,
        CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 1,
        },
        shared_wall_us / 1_000,
      )
      .await
      .unwrap();
    assert!(try_now_ms().unwrap() >= 280);
  }));

  // Boot node B runtime freshly (monotonic clock ~= 0ms), aligned to same wall clock, and claim job.
  let rt_b = Runtime::new().unwrap();
  rt_b.block_on(Box::pin(async {
    set_wall_clock_us(shared_wall_us + 2_000);
    assert!(try_now_ms().unwrap() < 100);
    let wall_ms = try_wall_clock_ms().unwrap();
    let store = CompactionsStore::new(obj.clone(), scope);
    let claimed = store
      .claim_job("node-b-fresh", wall_ms)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(claimed.state, CompactionJobState::Running);
    assert_eq!(claimed.worker_id.as_deref(), Some("node-b-fresh"));
  }));

  // Switch back to node A (monotonic >= 280ms >> lease_timeout_ms = 250ms) and run worker loop
  // briefly. Because `reclaim_scope_leases` compares wall clock (delta ~= 25ms), it MUST NOT steal
  // node B's lease!
  rt_a.block_on(Box::pin(async {
    set_wall_clock_us(shared_wall_us + 5_000);
    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let obj_a = obj.clone();
    let h = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("node-a-old"),
        poll_ms: 5,
        heartbeat_ms: 20,
        lease_timeout_ms: 250,
        shutdown_grace_ms: 20,
        max_job_cnt: 1,
        bottommost_level: 6,
        staging_dir: None,
      };
      run_worker_loop(obj_a, &cfg, stop_c.notified()).await
    });
    sleep(Duration::from_millis(25)).await;
    stop.notify_one();
    h.await.unwrap().unwrap();

    let st = CompactionsStore::new(obj.clone(), scope)
      .load_state()
      .await
      .unwrap();
    assert_eq!(st.job_li[0].state, CompactionJobState::Running);
    assert_eq!(st.job_li[0].worker_id.as_deref(), Some("node-b-fresh"));
    assert_eq!(st.job_li[0].epoch, Epoch(2));
  }));
}

#[test]
fn rv25_decode_sst_corrupt_giant_entry_cnt_does_not_oom() {
  let valid = encode_sst(&[
    SstEntry {
      key: b"a".to_vec(),
      seq: 1,
      value: Some(b"1".to_vec()),
    },
    SstEntry {
      key: b"b".to_vec(),
      seq: 1,
      value: Some(b"2".to_vec()),
    },
  ])
  .unwrap();
  let mut forged = valid.clone();
  let foot_off = forged.len() - FOOTER_LEN;
  let mut footer = SstFooter::decode(&forged[foot_off..]).unwrap();
  footer.entry_cnt = u64::from(u32::MAX);
  forged[foot_off..].copy_from_slice(&footer.encode());

  let decoded = decode_sst(&forged).unwrap();
  assert_eq!(decoded.len(), 2);
}

#[hio::test]
async fn rv25_cas_conflict_scope_yields_to_healthy_scope_and_transient_errors_preserve_job() {
  let obj = FaultyObjStore::new();

  // 1. Setup `hot:1` (permanent CAS conflict) and `healthy:2` (completes normally).
  let s_hot = CompactionsStore::new(obj.clone(), "hot:1");
  let s_ok = CompactionsStore::new(obj.clone(), "healthy:2");
  let sst1 = encode_sst(&[SstEntry {
    key: b"hk".to_vec(),
    seq: 1,
    value: Some(b"hv".to_vec()),
  }])
  .unwrap();
  obj
    .put(
      &sst_obj_key("hot:1", SstId(1)).unwrap(),
      &sst1,
      PutCond::if_absent(),
    )
    .await
    .unwrap();
  let ok_sst_key = sst_obj_key("healthy:2", SstId(1)).unwrap();
  obj
    .put(&ok_sst_key, &sst1, PutCond::if_absent())
    .await
    .unwrap();
  let fence = CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver: 1,
    min_l0_ulid_ms: 1,
  };
  s_hot
    .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 100)
    .await
    .unwrap();
  // Inject transient failure on `healthy:2`'s SST get first so we also prove transient error does NOT Failed it.
  *obj.fail_get_prefix.borrow_mut() = Some(ok_sst_key.as_str().to_owned());
  s_ok
    .plan_jobs(ShardId::new(2), vec![SstId(1)], 6, fence, 100)
    .await
    .unwrap();

  *obj.conflict_put_prefix.borrow_mut() = Some("compactions/hot:1/".to_owned());

  let stop = Rc::new(LocalNotify::new());
  let stop_c = Rc::clone(&stop);
  let obj_w = obj.clone();
  let h = spawn_local(async move {
    let cfg = LoopCfg {
      worker_id: Box::from("worker-fair"),
      poll_ms: 5,
      heartbeat_ms: 50,
      lease_timeout_ms: 200,
      shutdown_grace_ms: 50,
      max_job_cnt: 1,
      bottommost_level: 6,
      staging_dir: None,
    };
    run_worker_loop(obj_w, &cfg, stop_c.notified()).await
  });

  // Let worker encounter transient I/O error on `healthy:2` and CAS storm on `hot:1`.
  for _ in 0..40 {
    if obj.fail_get_hits.get() >= 1 {
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert!(
    obj.fail_get_hits.get() >= 1,
    "expected transient SST read fault to be triggered at least once"
  );
  assert_ne!(
    s_ok.load_state().await.unwrap().job_li[0].state,
    CompactionJobState::Failed,
    "transient IO/Unavailable error must not transition job to terminal Failed"
  );

  // Clear transient SST read fault -> `healthy:2` must progress cleanly despite `hot:1` CAS conflicts!
  *obj.fail_get_prefix.borrow_mut() = None;
  for _ in 0..100 {
    if s_ok.load_state().await.unwrap().job_li[0].state == CompactionJobState::Compacted {
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  stop.notify_one();
  h.await.unwrap().unwrap();
  assert_eq!(
    s_ok.load_state().await.unwrap().job_li[0].state,
    CompactionJobState::Compacted
  );

  // 2. Verify `release_worker_scope_li` propagates `discover_scope_li` errors instead of swallowing them.
  obj.fail_list.set(true);
  let err = release_worker_scope_li(&obj, &BTreeSet::new(), "worker-fair")
    .await
    .unwrap_err();
  assert!(matches!(err, CompactErr::Unavailable(_)));
}
