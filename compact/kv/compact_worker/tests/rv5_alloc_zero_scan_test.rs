use core::future::Future;
#[path = "support/sst_decode.rs"]
mod sst_decode;
#[path = "support/sst_encode.rs"]
mod sst_encode;

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Duration,
};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{LocalNotify, LoopCfg, run_worker_loop, sst_obj_key};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{Runtime, spawn_local, time::sleep};
use sst_decode::decode_sst;
use sst_encode::{SstEntry, encode_sst};

#[derive(Clone)]
struct PrefixListCountingObj {
  inner: MemObjStore,
  sst_list_cnt: Rc<Cell<usize>>,
  prefixes: Rc<RefCell<Vec<Box<str>>>>,
}

impl PrefixListCountingObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      sst_list_cnt: Rc::new(Cell::new(0)),
      prefixes: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn sst_list_cnt(&self) -> usize {
    self.sst_list_cnt.get()
  }
}

impl ObjStreamStore for PrefixListCountingObj {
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

impl ObjStore for PrefixListCountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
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
    self.prefixes.borrow_mut().push(req.prefix.clone());
    if req.prefix.starts_with("sst/") || req.prefix.contains("/sst/") {
      self.sst_list_cnt.set(self.sst_list_cnt.get() + 1);
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn output_sst_id_alloc_zero_sst_list_page_with_10000_seeded_ssts() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = PrefixListCountingObj::new();
    let scope = "shard-10k";

    // Pre-seed 10,000 existing SST objects in sst/{scope}/...
    let dummy = encode_sst(&[SstEntry {
      key: b"k0".to_vec(),
      seq: 1,
      value: Some(b"v0".to_vec()),
    }])
    .unwrap();
    for id in 1..=10_000_u64 {
      let key = sst_obj_key(scope, SstId(id)).unwrap();
      obj.put(&key, &dummy, PutCond::if_absent()).await.unwrap();
    }

    let sst_a = encode_sst(&[
      SstEntry {
        key: b"k1".to_vec(),
        seq: 1,
        value: Some(b"old".to_vec()),
      },
      SstEntry {
        key: b"k2".to_vec(),
        seq: 2,
        value: Some(b"v2".to_vec()),
      },
    ])
    .unwrap();
    let sst_b = encode_sst(&[SstEntry {
      key: b"k1".to_vec(),
      seq: 3,
      value: Some(b"new".to_vec()),
    }])
    .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(10_001)).unwrap(),
        &sst_a,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(10_002)).unwrap(),
        &sst_b,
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
        input_sst_li: vec![SstId(10_001), SstId(10_002)],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(10_001)), (0, SstId(10_002))],
        now_ms: 10,
      })
      .await
      .unwrap();

    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let obj_c = obj.clone();
    let worker_handle = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: "w-10k".into(),
        poll_ms: 10,
        heartbeat_ms: 50,
        lease_timeout_ms: 5_000,
        shutdown_grace_ms: 500,
        max_job_cnt: 1,
        bottommost_level: 1,
        staging_dir: None,
      };
      run_worker_loop(obj_c, &cfg, stop_c.notified()).await
    });

    for _ in 0..200 {
      let st = store.load_latest().await.unwrap();
      if st
        .job_li
        .iter()
        .any(|j| j.id == job.id && j.state == CompactionJobState::Compacted)
      {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    stop.notify_one();
    worker_handle.await.unwrap().unwrap();

    assert_eq!(
      obj.sst_list_cnt(),
      0,
      "allocating output SST ID must not scan sst/ prefix"
    );

    let st = store.load_latest().await.unwrap();
    let done_job = st.job_li.iter().find(|j| j.id == job.id).unwrap();
    assert_eq!(done_job.state, CompactionJobState::Compacted);
    assert_eq!(done_job.output_sst_li, vec![SstId(10_003)]);

    let merged_raw = obj
      .get(&sst_obj_key(scope, SstId(10_003)).unwrap())
      .await
      .unwrap();
    let merged = decode_sst(&merged_raw.data).unwrap();
    assert_eq!(merged.len(), 2);
    assert_eq!(merged[0].key, b"k1");
    assert_eq!(merged[0].value.as_deref(), Some(b"new".as_slice()));
    assert_eq!(merged[1].key, b"k2");
    assert_eq!(merged[1].value.as_deref(), Some(b"v2".as_slice()));
  }));
}
