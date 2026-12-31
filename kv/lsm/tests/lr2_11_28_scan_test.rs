//! Fault-injection regression tests for LR2_11 and LR2_28 in LSM scans.

use core::{cell::RefCell, error::Error as CoreError, future::Future, time::Duration};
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

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

struct GateEntry {
  key: ObjKey,
  range: Option<RangeSpec>,
  started: usize,
  completed: usize,
  gate: Option<Rc<Notify>>,
  on_start: Option<Rc<Notify>>,
}

struct GateState {
  entries: Vec<GateEntry>,
}

impl GateState {
  fn new() -> Self {
    Self {
      entries: Vec::new(),
    }
  }

  fn add(&mut self, key: ObjKey, range: Option<RangeSpec>, gated: bool) -> usize {
    let idx = self.entries.len();
    self.entries.push(GateEntry {
      key,
      range,
      started: 0,
      completed: 0,
      gate: gated.then(|| Rc::new(Notify::new())),
      on_start: Some(Rc::new(Notify::new())),
    });
    idx
  }

  fn match_entry(&self, key: &ObjKey, range: RangeSpec) -> Option<usize> {
    self
      .entries
      .iter()
      .position(|e| e.key == *key && e.range.is_none_or(|r| r == range))
  }

  fn release(&mut self, idx: usize) {
    if let Some(entry) = self.entries.get_mut(idx)
      && let Some(gate) = entry.gate.take()
    {
      gate.notify_waiter_li();
    }
  }

  fn started(&self, idx: usize) -> usize {
    self.entries.get(idx).map_or(0, |e| e.started)
  }

  fn completed(&self, idx: usize) -> usize {
    self.entries.get(idx).map_or(0, |e| e.completed)
  }

  fn start_notify(&self, idx: usize) -> Option<Rc<Notify>> {
    self.entries.get(idx).and_then(|e| e.on_start.clone())
  }
}

#[derive(Clone)]
struct GatedObjStore {
  inner: MemObjStore,
  gates: Rc<RefCell<GateState>>,
}

impl GatedObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      gates: Rc::new(RefCell::new(GateState::new())),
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
      let mut st = self.gates.borrow_mut();
      st.match_entry(key, range).map(|idx| {
        st.entries[idx].started += 1;
        let wait = st.entries[idx].gate.clone();
        let on_start = st.entries[idx].on_start.clone();
        (idx, wait, on_start)
      })
    };
    if let Some((idx, wait_opt, on_start_opt)) = matched {
      if let Some(on_start) = on_start_opt {
        on_start.notify_waiter_li();
      }
      if let Some(wait) = wait_opt {
        wait.notified().await;
      }
      let out = self.inner.range_read(key, range).await?;
      self.gates.borrow_mut().entries[idx].completed += 1;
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

async fn read_sst_block_handles(
  obj: &GatedObjStore,
  sst_key: &ObjKey,
) -> TestResult<Vec<BlockHandle>> {
  let raw = obj.inner.get(sst_key).await?.data;
  let footer = SstFooter::decode(&raw[raw.len() - FOOTER_LEN..])?;
  let idx_off = usize::try_from(footer.index_off)?;
  let idx_end = idx_off + usize::try_from(footer.index_len)?;
  let index = SstIndexRef::decode_checked(&raw[idx_off..idx_end])?;
  let mut handles = Vec::new();
  let mut cur = index.cursor();
  while cur.valid() {
    let (_, handle) = cur.entry()?;
    handles.push(handle);
    if !cur.advance() {
      break;
    }
  }
  Ok(handles)
}

async fn open_test_lsm(
  shard_id: u64,
  epoch: u64,
  obj: GatedObjStore,
) -> TestResult<LsmEngine<GatedObjStore, PlatDriver, MockHybridCache>> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.l0_compression = Some(CodecKind::Raw);
  cfg.memtable_max_byte = 4 * 1024 * 1024;
  cfg.wal_pending_max_bytes = 4 * 1024 * 1024;
  Ok(LsmEngine::open_with_cache(cfg, obj, MockHybridCache::default()).await?)
}

#[hio::test]
async fn lr2_11_scan_over_512_mem_entries_survives_concurrent_flush() -> TestResult {
  let obj = GatedObjStore::new();
  let lsm = open_test_lsm(211, 1, obj.clone()).await?;

  // Seed SST_1 in L0 with 600 old entries covering normal keys, doomed keys, and old intents.
  for i in 0..600_u32 {
    let key = format!("k:{i:05}").into_bytes();
    let val = if i % 3 == 1 {
      format!("old_intent:{i:05}").into_bytes()
    } else {
      format!("old_val:{i:05}").into_bytes()
    };
    lsm.put(key, val).await?;
  }
  let sst1 = lsm.flush().await?.ok_or("expected SST_1 flush")?;
  let sst1_key = ObjKey::parse(&sst1.sst_obj_key(211))?;
  let sst1_gate = obj.gates.borrow_mut().add(sst1_key, None, true);

  // Write 600 active memtable mutations (> MEM_STREAM_PAGE_CAP = 512): updates, tombstones, intents.
  let mut expected = Vec::new();
  for i in 0..600_u32 {
    let key = format!("k:{i:05}").into_bytes();
    match i % 3 {
      0 => {
        let val = format!("new_val:{i:05}").into_bytes();
        lsm.put(key.clone(), val.clone()).await?;
        expected.push((key, val));
      }
      1 => {
        lsm.delete(key).await?;
      }
      _ => {
        let val = format!("active_intent:{i:05}").into_bytes();
        lsm.put(key.clone(), val.clone()).await?;
        expected.push((key, val));
      }
    }
  }

  let lsm_scan = lsm.clone();
  let scan_task = spawn_local(async move {
    lsm_scan
      .scan_with_opts(
        b"k:00000",
        b"k:99999",
        ScanOpts {
          reverse: false,
          limit: 1000,
          prefetch_blocks: 1,
          data_cache_hint: CacheHint::Normal,
        },
      )
      .await
  });

  // Wait until scan suspends inside SST_1's gated read before mem page refill occurs.
  timeout(Duration::from_secs(2), async {
    while obj.gates.borrow().started(sst1_gate) == 0 {
      yield_now().await;
    }
  })
  .await?;

  // Concurrent flush commits SST_2 and drains imm_li while scan is yielded.
  let sst2 = lsm.flush().await?.ok_or("expected SST_2 flush")?;
  assert_ne!(sst1.sst_id, sst2.sst_id);
  assert_eq!(lsm.async_loss_window().frozen_layers, 0);

  obj.gates.borrow_mut().release(sst1_gate);
  let rows = timeout(Duration::from_secs(2), scan_task).await???;
  assert_eq!(rows, expected);

  lsm.close().await?;
  Ok(())
}

async fn run_tombstones_page_lim_16_case(
  shard_id: u64,
  concurrent_flush: bool,
) -> TestResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let obj = GatedObjStore::new();
  let lsm = open_test_lsm(shard_id, 1, obj.clone()).await?;

  for i in 0..512_u32 {
    lsm
      .put(
        format!("t:{i:05}").into_bytes(),
        format!("stale_intent:{i:05}").into_bytes(),
      )
      .await?;
  }
  for i in 0..50_u32 {
    lsm
      .put(
        format!("z:{i:05}").into_bytes(),
        format!("old_live:{i:05}").into_bytes(),
      )
      .await?;
  }
  let sst1 = lsm.flush().await?.ok_or("expected SST_1 flush")?;
  let sst1_key = ObjKey::parse(&sst1.sst_obj_key(shard_id))?;

  // 512 delete tombstones fill page 1, leaving the 50 live updates across the pagination cursor.
  for i in 0..512_u32 {
    lsm.delete(format!("t:{i:05}").into_bytes()).await?;
  }
  for i in 0..50_u32 {
    lsm
      .put(
        format!("z:{i:05}").into_bytes(),
        format!("new_live:{i:05}").into_bytes(),
      )
      .await?;
  }

  let opts = ScanOpts {
    reverse: false,
    limit: 16,
    prefetch_blocks: 1,
    data_cache_hint: CacheHint::Normal,
  };
  let rows = if concurrent_flush {
    let sst1_gate = obj.gates.borrow_mut().add(sst1_key, None, true);
    let lsm_scan = lsm.clone();
    let scan_task =
      spawn_local(async move { lsm_scan.scan_with_opts(b"t:00000", b"z:99999", opts).await });

    timeout(Duration::from_secs(2), async {
      while obj.gates.borrow().started(sst1_gate) == 0 {
        yield_now().await;
      }
    })
    .await?;

    let _ = lsm.flush().await?.ok_or("expected SST_2 flush")?;
    assert_eq!(lsm.async_loss_window().frozen_layers, 0);

    obj.gates.borrow_mut().release(sst1_gate);
    timeout(Duration::from_secs(2), scan_task).await???
  } else {
    lsm.scan_with_opts(b"t:00000", b"z:99999", opts).await?
  };

  lsm.close().await?;
  Ok(rows)
}

#[hio::test]
async fn lr2_11_scan_512_tombstones_page_lim_16_survives_concurrent_flush() -> TestResult {
  let expected: Vec<(Vec<u8>, Vec<u8>)> = (0..16_u32)
    .map(|i| {
      (
        format!("z:{i:05}").into_bytes(),
        format!("new_live:{i:05}").into_bytes(),
      )
    })
    .collect();

  // Separate cold-cache engines prevent baseline from warming SST_1 or pre-freezing active.
  let baseline = run_tombstones_page_lim_16_case(212, false).await?;
  let concurrent = run_tombstones_page_lim_16_case(213, true).await?;
  assert_eq!(baseline, expected);
  assert_eq!(concurrent, baseline);
  Ok(())
}

#[hio::test]
async fn lr2_28_k3_ten_overlapping_ssts_do_not_deadlock() -> TestResult {
  let obj = GatedObjStore::new();
  let lsm = open_test_lsm(228, 1, obj.clone()).await?;
  let key_pad = "x".repeat(96);
  let val_pad = "v".repeat(120);

  // Build 8 L0 SSTs with exactly 2 blocks each:
  // block 0 holds 25 "a:" deletes plus a 4.2 KiB "n:" entry (> "m:" and >= MIN_BLOCK_SIZE),
  // forcing a block flush right before "z:" so block 1 is always parked at depth 1 before stream 8 opens.
  let mut b1_gates = Vec::with_capacity(8);
  let block0_anchor_val = "n".repeat(MIN_BLOCK_SIZE + 128);
  let block1_tail_val = "t".repeat(128);
  for i in 0..8_u32 {
    for j in 0..25_u32 {
      lsm
        .delete(format!("a:{i:02}:{j:03}:{key_pad}").into_bytes())
        .await?;
    }
    lsm
      .put(
        format!("n:{i:02}:000:{key_pad}").into_bytes(),
        block0_anchor_val.as_bytes().to_vec(),
      )
      .await?;
    lsm
      .put(
        format!("z:{i:02}:{key_pad}").into_bytes(),
        block1_tail_val.as_bytes().to_vec(),
      )
      .await?;
    let meta = lsm.flush().await?.ok_or("expected 2-block L0 SST")?;
    let sst_key = ObjKey::parse(&meta.sst_obj_key(228))?;
    let handles = read_sst_block_handles(&obj, &sst_key).await?;
    assert_eq!(
      handles.len(),
      2,
      "SST {i} must have exactly 2 blocks to pin depth-1 lookahead"
    );
    let b1 = RangeSpec {
      off: handles[1].off,
      len: handles[1].len,
    };
    b1_gates.push(obj.gates.borrow_mut().add(sst_key, Some(b1), true));
  }

  // SST 8 and SST 9 start at "m:" / "o:" so all 8 streams park on "n:" before stream 8 opens.
  let mut s8_key_opt = None;
  for (idx, tag, val) in [(8_u32, "m", "ok8"), (9_u32, "o", "ok9")] {
    for j in 0..48_u32 {
      lsm
        .put(
          format!("{tag}:{j:03}:{key_pad}").into_bytes(),
          format!("{val}:{j:03}:{val_pad}").into_bytes(),
        )
        .await?;
    }
    let meta = lsm.flush().await?.ok_or("expected stream 8/9 SST")?;
    let sst_key = ObjKey::parse(&meta.sst_obj_key(228))?;
    let handles = read_sst_block_handles(&obj, &sst_key).await?;
    assert!(handles.len() >= 2);
    if idx == 8 {
      s8_key_opt = Some(sst_key);
    }
  }
  let s8_key = s8_key_opt.ok_or("missing SST 8 key")?;
  let s8_open_gate = obj.gates.borrow_mut().add(s8_key, None, true);
  lsm.close().await?;

  // Reopen with fresh cache so every SST open and data block read hits GatedObjStore.
  let lsm = open_test_lsm(228, 2, obj.clone()).await?;
  let lsm_scan = lsm.clone();
  let scan_task = spawn_local(async move {
    lsm_scan
      .scan_with_opts(
        b"a:",
        b"",
        ScanOpts {
          reverse: false,
          limit: 1,
          prefetch_blocks: 2,
          data_cache_hint: CacheHint::Normal,
        },
      )
      .await
  });

  // Wait until all 8 lookahead slots are parked and stream 8 is suspended in open_stream().
  timeout(Duration::from_secs(2), async {
    loop {
      let all_b1_started = b1_gates.iter().all(|&g| obj.gates.borrow().started(g) == 1);
      let s8_started = obj.gates.borrow().started(s8_open_gate) >= 1;
      if all_b1_started && s8_started {
        break;
      }
      let notify = obj.gates.borrow().start_notify(s8_open_gate);
      if let Some(notify) = notify
        && !s8_started
      {
        notify.notified().await;
      } else {
        yield_now().await;
      }
    }
  })
  .await?;

  // Complete all 8 lookahead reads before resuming stream 8 (exact K3 deadlock trigger).
  for &g in &b1_gates {
    obj.gates.borrow_mut().release(g);
  }
  yield_now().await;
  obj.gates.borrow_mut().release(s8_open_gate);

  let rows = timeout(Duration::from_secs(2), scan_task).await???;
  assert_eq!(rows.len(), 1);
  assert_eq!(rows[0].0, format!("m:000:{key_pad}").into_bytes());
  assert_eq!(rows[0].1, format!("ok8:000:{val_pad}").into_bytes());

  // Also verify scan_latest_by_prefix completes cleanly across 10 overlapping SSTs.
  let pfx_rows = timeout(
    Duration::from_secs(2),
    lsm.scan_latest_by_prefix(b"m:", b"m:000", b"n:000", 1),
  )
  .await??;
  assert_eq!(pfx_rows.len(), 1);
  assert_eq!(pfx_rows[0].0, format!("m:000:{key_pad}").into_bytes());

  lsm.close().await?;
  Ok(())
}

#[hio::test]
async fn lr2_28_d1_prefetch_zero_disables_lookahead_reads() -> TestResult {
  let obj = GatedObjStore::new();
  let lsm = open_test_lsm(229, 1, obj.clone()).await?;
  let pad = "p".repeat(120);

  for i in 0..160_u32 {
    lsm
      .put(
        format!("k:{i:05}").into_bytes(),
        format!("val:{i:05}:{pad}").into_bytes(),
      )
      .await?;
  }
  let meta = lsm.flush().await?.ok_or("expected multi-block SST")?;
  let sst_key = ObjKey::parse(&meta.sst_obj_key(229))?;
  let handles = read_sst_block_handles(&obj, &sst_key).await?;
  assert!(
    handles.len() >= 3,
    "expected >= 3 data blocks, got {}",
    handles.len()
  );
  lsm.close().await?;

  let mut block_gates = Vec::with_capacity(handles.len());
  for h in &handles {
    let range = RangeSpec {
      off: h.off,
      len: h.len,
    };
    block_gates.push(
      obj
        .gates
        .borrow_mut()
        .add(sst_key.clone(), Some(range), false),
    );
  }

  let lsm = open_test_lsm(229, 2, obj.clone()).await?;
  let rows = lsm
    .scan_with_opts(
      b"k:00000",
      b"k:99999",
      ScanOpts {
        reverse: false,
        limit: 1,
        prefetch_blocks: 0,
        data_cache_hint: CacheHint::Normal,
      },
    )
    .await?;
  assert_eq!(rows.len(), 1);
  assert_eq!(rows[0].0, b"k:00000");

  {
    let st = obj.gates.borrow();
    assert_eq!(st.started(block_gates[0]), 1);
    assert_eq!(st.completed(block_gates[0]), 1);
    for (idx, &g) in block_gates.iter().enumerate().skip(1) {
      assert_eq!(st.started(g), 0, "block {idx} must not be prefetched");
    }
  }
  lsm.close().await?;

  // Reopen with fresh cache and verify scan_latest_by_prefix also avoids block 1+ prefetch.
  let obj2 = GatedObjStore::new();
  let lsm2 = open_test_lsm(230, 1, obj2.clone()).await?;
  for i in 0..160_u32 {
    lsm2
      .put(
        format!("k:{i:05}").into_bytes(),
        format!("val:{i:05}:{pad}").into_bytes(),
      )
      .await?;
  }
  let meta2 = lsm2.flush().await?.ok_or("expected multi-block SST")?;
  let sst_key2 = ObjKey::parse(&meta2.sst_obj_key(230))?;
  let handles2 = read_sst_block_handles(&obj2, &sst_key2).await?;
  assert!(handles2.len() >= 3);
  lsm2.close().await?;

  let mut gates2 = Vec::with_capacity(handles2.len());
  for h in &handles2 {
    let range = RangeSpec {
      off: h.off,
      len: h.len,
    };
    gates2.push(
      obj2
        .gates
        .borrow_mut()
        .add(sst_key2.clone(), Some(range), false),
    );
  }

  let lsm2 = open_test_lsm(230, 2, obj2.clone()).await?;
  let pfx_rows = lsm2
    .scan_latest_by_prefix(b"k:", b"k:00000", b"k:99999", 1)
    .await?;
  assert_eq!(pfx_rows.len(), 1);
  assert_eq!(pfx_rows[0].0, b"k:00000");

  {
    let st = obj2.gates.borrow();
    assert_eq!(st.started(gates2[0]), 1);
    assert_eq!(st.completed(gates2[0]), 1);
    for (idx, &g) in gates2.iter().enumerate().skip(1) {
      assert_eq!(st.started(g), 0, "block {idx} must not be prefetched");
    }
  }

  lsm2.close().await?;
  Ok(())
}
