use core::{cell::RefCell, future::Future, time::Duration};
use std::rc::Rc;

use anydb_kv_format::{BlockHandle, FOOTER_LEN, MIN_BLOCK_SIZE, SstFooter, SstIndexRef};
use anydb_kv_lsm::{CacheHint, CodecKind, DurabilityMode, LsmCfg, LsmEngine, ScanOpts};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, spawn_local, time::timeout, yield_now};
use hio_sync::Notify;

struct BlockGateState {
  target_key: Option<ObjKey>,
  handles: Vec<BlockHandle>,
  armed: bool,
  started: Vec<usize>,
  completed: Vec<usize>,
  gates: Vec<Option<Rc<Notify>>>,
}

impl BlockGateState {
  fn new() -> Self {
    Self {
      target_key: None,
      handles: Vec::new(),
      armed: false,
      started: Vec::new(),
      completed: Vec::new(),
      gates: Vec::new(),
    }
  }

  fn arm(&mut self, target_key: ObjKey, handles: Vec<BlockHandle>, gated_from: usize) {
    let cnt = handles.len();
    self.target_key = Some(target_key);
    self.handles = handles;
    self.armed = true;
    self.started = vec![0; cnt];
    self.completed = vec![0; cnt];
    self.gates = (0..cnt)
      .map(|i| (i >= gated_from).then(|| Rc::new(Notify::new())))
      .collect();
  }

  fn match_block(&self, key: &ObjKey, range: RangeSpec) -> Option<usize> {
    if !self.armed {
      return None;
    }
    if self.target_key.as_ref() != Some(key) {
      return None;
    }
    self
      .handles
      .iter()
      .position(|h| h.off == range.off && h.len == range.len)
  }

  fn release_block(&self, idx: usize) {
    if let Some(Some(gate)) = self.gates.get(idx) {
      gate.notify_waiter_li();
    }
  }
}

#[derive(Clone)]
struct GatedObjStore {
  inner: MemObjStore,
  gate: Rc<RefCell<BlockGateState>>,
}

impl GatedObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      gate: Rc::new(RefCell::new(BlockGateState::new())),
    }
  }
}

impl ObjStreamStore for GatedObjStore {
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

impl ObjStore for GatedObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let matched = {
      let mut st = self.gate.borrow_mut();
      st.match_block(key, range).map(|idx| {
        st.started[idx] += 1;
        let wait = st.gates[idx].as_ref().map(Rc::clone);
        (idx, wait)
      })
    };
    if let Some((idx, wait_opt)) = matched {
      if let Some(wait) = wait_opt {
        wait.notified().await;
      }
      let out = self.inner.range_read(key, range).await?;
      self.gate.borrow_mut().completed[idx] += 1;
      return Ok(out);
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
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn build_multi_block_sst(
  shard_id: u64,
  key_cnt: u32,
  min_blocks: usize,
) -> (
  GatedObjStore,
  ObjKey,
  Vec<BlockHandle>,
  Vec<(Vec<u8>, Vec<u8>)>,
) {
  let obj = GatedObjStore::new();
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.l0_compression = Some(CodecKind::Raw);
  cfg.memtable_max_byte = 1024 * 1024;
  let lsm: LsmEngine<GatedObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default())
      .await
      .unwrap();

  let mut expected = Vec::with_capacity(key_cnt as usize);
  let pad = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
  for i in 0..key_cnt {
    let k = format!("k:{i:05}").into_bytes();
    let v = format!("val:{i:05}:{pad}:{pad}").into_bytes();
    lsm.put(k.clone(), v.clone()).await.unwrap();
    expected.push((k, v));
  }

  let sst = lsm.flush().await.unwrap().unwrap();
  lsm.close().await.unwrap();

  let sst_key = ObjKey::parse(&sst.sst_obj_key(shard_id)).unwrap();
  let raw = obj.inner.get(&sst_key).await.unwrap().data;
  let footer = SstFooter::decode(&raw[raw.len() - FOOTER_LEN..]).unwrap();
  let idx_off = usize::try_from(footer.index_off).unwrap();
  let idx_end = idx_off + usize::try_from(footer.index_len).unwrap();
  let index = SstIndexRef::decode_checked(&raw[idx_off..idx_end]).unwrap();
  assert!(!index.is_partitioned());

  let mut handles = Vec::new();
  let mut cur = index.cursor();
  while cur.valid() {
    let (_, handle) = cur.entry().unwrap();
    handles.push(handle);
    if !cur.advance() {
      break;
    }
  }
  assert!(
    handles.len() >= min_blocks,
    "expected at least {min_blocks} data blocks, got {}",
    handles.len()
  );

  (obj, sst_key, handles, expected)
}

#[hio::test]
async fn r3l7_02_limit1_yields_block0_while_prefetch_blocks_remain_pending() {
  let (obj, sst_key, handles, expected) = build_multi_block_sst(91, 200, 4).await;
  obj.gate.borrow_mut().arm(sst_key, handles, 1);

  let mut cfg = LsmCfg::new(91, Epoch(2));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let lsm: LsmEngine<GatedObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default())
      .await
      .unwrap();

  let opts = ScanOpts {
    reverse: false,
    limit: 1,
    prefetch_blocks: 4,
    data_cache_hint: CacheHint::Normal,
  };
  let rows = timeout(Duration::from_secs(2), lsm.scan_with_opts(b"", b"", opts))
    .await
    .expect("LIMIT 1 must not block on pending prefetch blocks 1..3")
    .unwrap();
  assert_eq!(rows, vec![expected[0].clone()]);

  {
    let st = obj.gate.borrow();
    assert_eq!(st.started[0], 1);
    assert_eq!(st.completed[0], 1);
    assert_eq!(st.started[1], 1);
    assert_eq!(st.started[2], 1);
    assert_eq!(st.started[3], 1);
    assert_eq!(st.completed[1], 0);
    assert_eq!(st.completed[2], 0);
    assert_eq!(st.completed[3], 0);
  }
}

#[hio::test]
async fn r3l7_02_long_scan_refills_sliding_window_before_batch_completion() {
  let (obj, sst_key, handles, expected) = build_multi_block_sst(92, 420, 8).await;
  let block_cnt = handles.len();
  obj.gate.borrow_mut().arm(sst_key, handles, 1);

  let mut cfg = LsmCfg::new(92, Epoch(2));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let lsm: LsmEngine<GatedObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default())
      .await
      .unwrap();

  let opts = ScanOpts {
    reverse: false,
    limit: usize::MAX,
    prefetch_blocks: 4,
    data_cache_hint: CacheHint::Normal,
  };
  let scan_task = spawn_local(async move { lsm.scan_with_opts(b"", b"", opts).await });

  timeout(Duration::from_secs(2), async {
    while obj.gate.borrow().started[4] == 0 {
      yield_now().await;
    }
  })
  .await
  .expect("consuming block[0] must immediately dispatch block[4] into sliding window");

  {
    let st = obj.gate.borrow();
    assert_eq!(st.completed[0], 1);
    assert_eq!(st.started[1..=4], [1, 1, 1, 1]);
    assert_eq!(st.completed[1..=4], [0, 0, 0, 0]);
  }

  for step in 1..=(block_cnt - 5) {
    let next_prefetch = step + 4;
    obj.gate.borrow().release_block(step);
    timeout(Duration::from_secs(2), async {
      while obj.gate.borrow().started[next_prefetch] == 0 {
        yield_now().await;
      }
    })
    .await
    .expect("completing head block must refill sliding prefetch slot immediately");

    let st = obj.gate.borrow();
    assert_eq!(st.completed[step], 1);
    assert_eq!(st.started[next_prefetch], 1);
    assert_eq!(st.completed[step + 1], 0);
  }

  for idx in (block_cnt - 4)..block_cnt {
    obj.gate.borrow().release_block(idx);
  }

  let rows = timeout(Duration::from_secs(2), scan_task)
    .await
    .expect("long scan must complete after all blocks release")
    .unwrap()
    .unwrap();
  assert_eq!(rows, expected);

  let st = obj.gate.borrow();
  for idx in 0..block_cnt {
    assert_eq!(st.started[idx], 1, "block {idx} started count");
    assert_eq!(st.completed[idx], 1, "block {idx} completed count");
  }
}
