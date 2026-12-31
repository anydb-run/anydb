//! Regression tests for OS5_27 tail metadata partial eviction coalescing and bounded pagination.

use core::{future::Future, time::Duration};
use std::{
  cell::{Cell, RefCell},
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  sync::atomic::{AtomicU64, Ordering},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_kv_format::{
  FOOTER_LEN, FormatErr, MIN_BLOCK_SIZE, SstFooter, manifest_edit_key, manifest_edit_prefix,
  shard_manifest_key,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, WAL_LIST_PAGE_SIZE, wal_key_str};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{BlockCache, BlockKey, BlockKind};
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{Either, PlatDriver, buf::io_align, join, select, spawn_local, time::timeout, yield_now};
use hio_cache::{AlwaysAdmit, HybridCfg, RegionCache, RegionCfg, WritePolicy};
use hio_sync::Notify;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct StalledPage {
  after: ListCursor,
  empty: bool,
  attempts: usize,
}

#[derive(Clone, Default)]
struct CountingTailObj {
  inner: MemObjStore,
  range_read_cnt: Rc<Cell<usize>>,
  list_page_prefixes: Rc<RefCell<Vec<Box<str>>>>,
  spurious_cursor_when_complete: Rc<Cell<bool>>,
  omitted_key: Rc<RefCell<Option<ObjKey>>>,
  stalled_page: Rc<RefCell<Option<StalledPage>>>,
  missing_read: Rc<RefCell<Option<ObjKey>>>,
  confirmation_cnt: Rc<Cell<usize>>,
  unavailable: Rc<Cell<bool>>,
  pause_range_read: Rc<Cell<bool>>,
  range_entered: Rc<Notify>,
  range_release: Rc<Notify>,
}

impl CountingTailObj {
  fn reset_range_reads(&self) {
    self.range_read_cnt.set(0);
  }

  fn range_reads(&self) -> usize {
    self.range_read_cnt.get()
  }
}

impl ObjStreamStore for CountingTailObj {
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

impl ObjStore for CountingTailObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.missing_read.borrow().as_ref() == Some(key) {
      return Err(ObjErr::NotFound);
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .range_read_cnt
      .set(self.range_read_cnt.get().saturating_add(1));
    if self.pause_range_read.replace(false) {
      self.range_entered.notify_one();
      self.range_release.notified().await;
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
    self
      .list_page_prefixes
      .borrow_mut()
      .push(req.prefix.clone());
    let mut scan = req.clone();
    if self.stalled_page.borrow().is_some() && req.prefix.ends_with("/wal/") {
      scan.limit = 1;
    }
    let mut page = self.inner.list_page(&scan).await?;
    if let Some(fault) = self.stalled_page.borrow_mut().as_mut()
      && req.start_after.as_ref() == Some(&fault.after)
    {
      fault.attempts += 1;
      if fault.attempts > 1 {
        return Err(ObjErr::Protocol("repeated a stalled WAL page".into()));
      }
      assert!(!page.item_li.is_empty());
      if fault.empty {
        page.item_li.clear();
      }
      page.truncated = true;
      page.next_cursor.clone_from(&req.start_after);
      return Ok(page);
    }
    if let Some(key) = self.omitted_key.borrow().as_ref() {
      page.item_li.retain(|item| item.key != *key);
      // A short page must resume after its final visible key, including
      // when the hidden segment was the physical page boundary.
      if page.truncated {
        let last = page.item_li.last().expect("nonempty short page");
        page.next_cursor = Some(ListCursor::new(last.key.as_str()));
      }
    }
    if self.spurious_cursor_when_complete.get() && !page.truncated {
      page.next_cursor = Some(ListCursor::new("spurious/cursor"));
    }
    Ok(page)
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.confirmation_cnt.set(self.confirmation_cnt.get() + 1);
    if self.unavailable.get() {
      return Err(ObjErr::Protocol("catalog unavailable".into()));
    }
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn st1_01_reopen_rejects_a_short_listing_of_confirmed_wal() -> TestResult {
  let shard = 33;
  let store = CountingTailObj::default();
  let (dir, cache) = open_test_cache("st1-write").await?;
  let mut cfg = LsmCfg::new(shard, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let writer = LsmEngine::open(cfg, store.clone(), cache).await?;
  let boundary = u64::try_from(WAL_LIST_PAGE_SIZE)?;
  let last = boundary + 1;
  for seq in 1..=last {
    let key = seq.to_be_bytes().to_vec();
    assert_eq!(writer.put(key.clone(), key).await?, seq);
  }
  assert_eq!(writer.durable_wal_seq(), last);
  drop(writer);
  fs::remove_dir_all(dir)?;

  let mut epoch = 1;
  for missing in [1, 2, boundary, last] {
    let key = ObjKey::parse(&wal_key_str(shard, missing))?;
    store.head(&key).await?;
    *store.omitted_key.borrow_mut() = Some(key);
    epoch += 1;
    let (dir, cache) = open_test_cache("st1-omit").await?;
    let err = LsmEngine::open(LsmCfg::new(shard, Epoch(epoch)), store.clone(), cache)
      .await
      .err()
      .ok_or("opened a shard with a missing sealed segment")?;
    if missing == last {
      assert!(matches!(err, LsmErr::Format(FormatErr::InvalidBlock(_))));
    } else {
      assert_eq!(
        err,
        LsmErr::WalSequence {
          expected: missing,
          actual: missing + 1
        }
      );
    }
    fs::remove_dir_all(dir)?;
  }
  *store.omitted_key.borrow_mut() = None;
  let (dir, cache) = open_test_cache("st1-all").await?;
  let reader = LsmEngine::open(LsmCfg::new(shard, Epoch(epoch + 1)), store, cache).await?;
  assert_eq!(reader.durable_wal_seq(), last);
  for seq in 1..=last {
    let key = seq.to_be_bytes();
    assert_eq!(reader.get(&key).await?, Some(key.to_vec()));
  }
  drop(reader);
  fs::remove_dir_all(dir)?;
  Ok(())
}

#[hio::test]
async fn st1_01_replay_rejects_a_nonadvancing_cursor_with_visible_rows() -> TestResult {
  check_stalled_page(false).await
}

#[hio::test]
async fn st1_01_prefix_replay_rejects_an_empty_nonadvancing_page() -> TestResult {
  check_stalled_page(true).await
}

async fn check_stalled_page(flushed: bool) -> TestResult {
  let shard = 36;
  let store = CountingTailObj::default();
  let (dir, cache) = open_test_cache("st1-page").await?;
  let mut cfg = LsmCfg::new(shard, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let writer = LsmEngine::open(cfg, store.clone(), cache).await?;
  for seq in 1..=2_u64 {
    let key = seq.to_be_bytes().to_vec();
    assert_eq!(writer.put(key.clone(), key).await?, seq);
  }
  if flushed {
    writer.flush().await?;
    assert_eq!(writer.manifest_snapshot().wal_flushed_seq, 2);
    let key = 3_u64.to_be_bytes().to_vec();
    assert_eq!(writer.put(key.clone(), key).await?, 3);
  }
  drop(writer);
  fs::remove_dir_all(dir)?;

  // With no flush, the forward scan resumes at 1. After a flush, the
  // post-flush listing resumes at the flushed boundary and visits the page.
  *store.stalled_page.borrow_mut() = Some(StalledPage {
    after: ListCursor::new(wal_key_str(shard, if flushed { 2 } else { 1 })),
    empty: flushed,
    attempts: 0,
  });
  let (dir, cache) = open_test_cache("st1-stall").await?;
  let err = LsmEngine::open(LsmCfg::new(shard, Epoch(2)), store.clone(), cache)
    .await
    .err();
  fs::remove_dir_all(dir)?;
  let fault = store.stalled_page.borrow_mut().take().unwrap();
  assert_eq!(fault.attempts, 1, "invalid cursor was followed");
  assert!(
    matches!(err, Some(LsmErr::Format(FormatErr::InvalidBlock(_)))),
    "{err:?}"
  );
  Ok(())
}

#[hio::test]
async fn st1_01_listed_boundary_must_be_readable_before_reopening() -> TestResult {
  let shard = 34;
  let store = CountingTailObj::default();
  let (dir, cache) = open_test_cache("st1-boundary").await?;
  let mut cfg = LsmCfg::new(shard, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let writer = LsmEngine::open(cfg, store.clone(), cache).await?;
  writer.put(b"a".to_vec(), b"x".to_vec()).await?;
  writer.flush().await?;
  assert_eq!(writer.manifest_snapshot().wal_flushed_seq, 1);
  writer.put(b"b".to_vec(), b"y".to_vec()).await?;
  drop(writer);
  fs::remove_dir_all(dir)?;

  // A listed segment may include records above the manifest's watermark.
  let key = ObjKey::parse(&wal_key_str(shard, 2))?;
  store.head(&key).await?;
  *store.missing_read.borrow_mut() = Some(key);
  let (dir, cache) = open_test_cache("st1-boundary-missing").await?;
  let reopened = LsmEngine::open(LsmCfg::new(shard, Epoch(2)), store.clone(), cache).await;
  assert!(matches!(
    reopened,
    Err(LsmErr::Format(FormatErr::InvalidBlock(_)))
  ));
  fs::remove_dir_all(dir)?;

  *store.missing_read.borrow_mut() = None;
  let (dir, cache) = open_test_cache("st1-boundary-retry").await?;
  let reader = LsmEngine::open(LsmCfg::new(shard, Epoch(3)), store, cache).await?;
  assert_eq!(reader.get(b"a").await?, Some(b"x".to_vec()));
  assert_eq!(reader.get(b"b").await?, Some(b"y".to_vec()));
  assert_eq!(reader.durable_wal_seq(), 2);
  drop(reader);
  fs::remove_dir_all(dir)?;
  Ok(())
}

#[hio::test]
async fn st1_01_fully_truncated_wal_requires_one_empty_confirmation() -> TestResult {
  let shard = 35;
  let store = CountingTailObj::default();
  let (dir, cache) = open_test_cache("st1-truncate").await?;
  let mut cfg = LsmCfg::new(shard, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let writer = LsmEngine::open(cfg, store.clone(), cache).await?;
  writer.put(b"a".to_vec(), b"x".to_vec()).await?;
  assert_eq!(writer.truncate_wal_before(2).await?, 1);
  drop(writer);
  fs::remove_dir_all(dir)?;
  assert_eq!(store.confirmation_cnt.get(), 0);

  store.unavailable.set(true);
  let (dir, cache) = open_test_cache("st1-no-confirm").await?;
  let reopened = LsmEngine::open(LsmCfg::new(shard, Epoch(2)), store.clone(), cache).await;
  assert!(matches!(reopened, Err(LsmErr::Obj(msg)) if msg.contains("catalog unavailable")));
  assert_eq!(store.confirmation_cnt.get(), 1);
  fs::remove_dir_all(dir)?;

  store.unavailable.set(false);
  let (dir, cache) = open_test_cache("st1-confirm").await?;
  let reader = LsmEngine::open(LsmCfg::new(shard, Epoch(3)), store.clone(), cache).await?;
  assert_eq!(store.confirmation_cnt.get(), 2);
  assert_eq!(reader.get(b"a").await?, Some(b"x".to_vec()));
  assert_eq!(reader.next_seq(), 2);
  drop(reader);
  fs::remove_dir_all(dir)?;
  Ok(())
}

// Process-wide source of unique directory suffix so that concurrent tests
// never share a cache directory.
static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

async fn open_test_cache(tag: &str) -> TestResult<(PathBuf, HybridCache<PlatDriver>)> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = env::temp_dir().join(format!(
    "anydb-os5-27-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  fs::create_dir_all(&dir)?;
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let disk: RegionCache<PlatDriver> =
    open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let mut hcfg = HybridCfg::new(512 * 1024);
  hcfg.write_policy = WritePolicy::WriteOnEviction;
  let cache = HybridCache::with_cfg(hcfg, disk, HybridAdmit::Always(AlwaysAdmit));
  Ok((dir, cache))
}

#[hio::test]
async fn os5_27_partial_tail_eviction_coalesces_to_single_range_read() -> TestResult {
  let mut round_records = Vec::new();
  for round in 0..3_u64 {
    let shard_id = 31_u64 + round * 10;
    let obj = CountingTailObj::default();
    let (dir, cache) = open_test_cache("tail").await?;
    let cache_probe = cache.clone();

    let mut cfg = LsmCfg::new(shard_id, Epoch(1));
    cfg.durability = DurabilityMode::AsyncBatch;
    cfg.block_size_byte = MIN_BLOCK_SIZE;
    let eng = LsmEngine::open(cfg, obj.clone(), cache).await?;

    for i in 0..32_u32 {
      eng
        .put(
          format!("k{i:03}").into_bytes(),
          format!("val{i:03}").into_bytes(),
        )
        .await?;
    }
    let meta = eng.flush().await?.ok_or("expected flushed SST meta")?;
    assert_eq!(
      meta.sst_obj_key(shard_id),
      format!("shard/{shard_id}/sst/{:020}", meta.sst_id)
    );

    // Warm footer, filter, index, and the target data block in cache.
    assert_eq!(eng.get(b"k005").await?, Some(b"val005".to_vec()));
    assert_eq!(eng.get(b"k006").await?, Some(b"val006".to_vec()));

    let obj_key = ObjKey::parse(&meta.sst_obj_key(shard_id))?;
    let footer_off = meta.size_byte - FOOTER_LEN as u64;
    let footer_raw = obj
      .inner
      .range_read(
        &obj_key,
        RangeSpec {
          off: footer_off,
          len: FOOTER_LEN as u32,
        },
      )
      .await?;
    let footer = SstFooter::decode(&footer_raw)?;

    let shard = ShardId::new(shard_id);
    let footer_key = BlockKey {
      shard,
      sst_id: meta.sst_id,
      block_off: footer_off,
      block_len: FOOTER_LEN as u32,
      kind: BlockKind::Meta,
    };
    let filter_key = BlockKey {
      shard,
      sst_id: meta.sst_id,
      block_off: footer.filter_off,
      block_len: footer.filter_len,
      kind: BlockKind::Filter,
    };
    let index_key = BlockKey {
      shard,
      sst_id: meta.sst_id,
      block_off: footer.index_off,
      block_len: footer.index_len,
      kind: BlockKind::Index,
    };

    assert!(cache_probe.get(footer_key).await?.is_some());
    assert!(cache_probe.get(filter_key).await?.is_some());
    assert!(cache_probe.get(index_key).await?.is_some());

    // 1. Sequential partial eviction: drop filter and index while retaining footer.
    assert!(cache_probe.invalidate(filter_key)?);
    assert!(cache_probe.invalidate(index_key)?);
    assert!(cache_probe.get(footer_key).await?.is_some());
    assert!(cache_probe.get(filter_key).await?.is_none());
    assert!(cache_probe.get(index_key).await?.is_none());

    obj.reset_range_reads();
    let seq_val = eng.get(b"k005").await?;
    assert_eq!(seq_val, Some(b"val005".to_vec()));
    let seq_reads = obj.range_reads();
    assert!(
      seq_reads <= 1,
      "partial tail eviction must coalesce to <= 1 range_read, got {seq_reads}"
    );
    assert!(cache_probe.get(filter_key).await?.is_some());
    assert!(cache_probe.get(index_key).await?.is_some());

    // Subsequent reads stay fully resident with zero origin range_reads.
    obj.reset_range_reads();
    assert_eq!(eng.get(b"k005").await?, Some(b"val005".to_vec()));
    assert_eq!(obj.range_reads(), 0);

    // 2. Evicting only index while footer and filter remain cached also restores index via MetaHigh tail load.
    assert!(cache_probe.invalidate(index_key)?);
    assert!(cache_probe.get(footer_key).await?.is_some());
    assert!(cache_probe.get(filter_key).await?.is_some());
    assert!(cache_probe.get(index_key).await?.is_none());
    obj.reset_range_reads();
    assert_eq!(eng.get(b"k005").await?, Some(b"val005".to_vec()));
    let index_only_reads = obj.range_reads();
    assert!(
      index_only_reads <= 1,
      "single-block tail index eviction must coalesce to <= 1 range_read, got {index_only_reads}"
    );
    assert!(cache_probe.get(index_key).await?.is_some());

    // 3. Concurrent requests targeting the same partially evicted tail issue a single origin read.
    assert!(cache_probe.invalidate(filter_key)?);
    assert!(cache_probe.invalidate(index_key)?);
    obj.reset_range_reads();
    obj.pause_range_read.set(true);
    let eng_a = eng.clone();
    let eng_b = eng.clone();
    let entered = Rc::clone(&obj.range_entered);
    let release = Rc::clone(&obj.range_release);
    let (res_a, res_b) = join(async move { eng_a.get(b"k005").await }, async move {
      entered.notified().await;
      let fut_b = eng_b.get(b"k006");
      let releaser = spawn_local(async move {
        yield_now().await;
        yield_now().await;
        release.notify_one();
      });
      let (out_b, _) = join(fut_b, releaser).await;
      out_b
    })
    .await;
    assert_eq!(res_a?, Some(b"val005".to_vec()));
    assert_eq!(res_b?, Some(b"val006".to_vec()));
    let conc_reads = obj.range_reads();
    assert_eq!(
      conc_reads, 1,
      "concurrent same-tail requests must issue 1 origin range_read, got {conc_reads}"
    );

    // 4. Cancelling the first leader read mid-flight must wake and unblock the coalesced waiter.
    assert!(cache_probe.invalidate(filter_key)?);
    assert!(cache_probe.invalidate(index_key)?);
    obj.reset_range_reads();
    obj.pause_range_read.set(true);
    let cancel_first = Rc::new(Notify::new());
    let first_task = spawn_local({
      let eng_first = eng.clone();
      let cancel = Rc::clone(&cancel_first);
      async move {
        matches!(
          select(cancel.notified(), eng_first.get(b"k005")).await,
          Either::Left(())
        )
      }
    });
    obj.range_entered.notified().await;
    let second_task = spawn_local({
      let eng_second = eng.clone();
      async move { eng_second.get(b"k006").await }
    });
    yield_now().await;
    yield_now().await;
    cancel_first.notify_one();
    assert!(
      first_task.await?,
      "first leader read should abort while paused on origin range_read"
    );
    let second_res = timeout(Duration::from_secs(5), second_task)
      .await
      .map_err(|_| "coalesced waiter hung after first read cancellation")???;
    assert_eq!(second_res, Some(b"val006".to_vec()));
    assert!(cache_probe.get(filter_key).await?.is_some());
    assert!(cache_probe.get(index_key).await?.is_some());
    let cancel_reads = obj.range_reads();
    assert!(
      cancel_reads <= 2,
      "expected <= 2 range_reads across leader cancel + waiter retry, got {cancel_reads}"
    );

    // 5. Reopening the shard with a fresh cache still locates and reads the same SST entries.
    drop(eng);
    drop(cache_probe);
    let _ = fs::remove_dir_all(&dir);
    let (reopen_dir, reopen_cache) = open_test_cache("tail-reopen").await?;
    let reopened =
      LsmEngine::open(LsmCfg::new(shard_id, Epoch(2)), obj.clone(), reopen_cache).await?;
    let reopen_k5 = reopened.get(b"k005").await?;
    let reopen_k6 = reopened.get(b"k006").await?;
    assert_eq!(reopen_k5, Some(b"val005".to_vec()));
    assert_eq!(reopen_k6, Some(b"val006".to_vec()));
    drop(reopened);
    let _ = fs::remove_dir_all(reopen_dir);

    round_records.push((
      seq_reads,
      index_only_reads,
      conc_reads,
      reopen_k5,
      reopen_k6,
    ));
  }
  assert!(
    round_records.windows(2).all(|w| w[0] == w[1]),
    "3-round tail eviction records diverged: {round_records:?}"
  );
  Ok(())
}

#[hio::test]
async fn os5_27_open_stops_after_single_page_when_not_truncated_despite_cursor() -> TestResult {
  let mut round_prefixes = Vec::new();
  for round in 0..3_u64 {
    let shard_id = 32_u64 + round * 10;
    let obj = CountingTailObj::default();
    let (dir1, cache1) = open_test_cache("pag1").await?;
    let eng1 = LsmEngine::open(LsmCfg::new(shard_id, Epoch(1)), obj.clone(), cache1).await?;
    eng1.put(b"k1".to_vec(), b"v1".to_vec()).await?;
    let _ = eng1.flush().await?;
    eng1.put(b"k2".to_vec(), b"v2".to_vec()).await?;
    let _ = eng1.flush_wal().await?;
    drop(eng1);

    // Check canonical shared key helpers match persisted keys in object storage.
    let ckpt_key = ObjKey::parse(&shard_manifest_key(shard_id))?;
    let edit_key = ObjKey::parse(&manifest_edit_key(shard_id, 1))?;
    assert!(obj.head(&ckpt_key).await.is_ok() || obj.head(&edit_key).await.is_ok());
    assert_eq!(
      wal_key_str(shard_id, 1),
      format!("shard/{shard_id}/wal/00000000000000000001")
    );

    // Enable spurious next_cursor on non-truncated pages and reopen cleanly via single-track open.
    obj.list_page_prefixes.borrow_mut().clear();
    obj.spurious_cursor_when_complete.set(true);
    let (dir2, cache2) = open_test_cache("pag2").await?;
    let eng2 = LsmEngine::open(LsmCfg::new(shard_id, Epoch(2)), obj.clone(), cache2).await?;
    assert_eq!(eng2.get(b"k1").await?, Some(b"v1".to_vec()));
    assert_eq!(eng2.get(b"k2").await?, Some(b"v2".to_vec()));
    drop(eng2);

    // Open runs two manifest.edit/ listings (pre-fence and post-fence), each
    // stopping in one page despite the spurious cursor, plus bounded wal/ listing.
    let edit_pfx = manifest_edit_prefix(shard_id);
    let prefixes = obj.list_page_prefixes.borrow().clone();
    let edit_lists = prefixes.iter().filter(|p| p.as_ref() == edit_pfx).count();
    assert_eq!(
      edit_lists, 2,
      "each manifest.edit listing must stop in 1 page despite spurious cursor: {prefixes:?}"
    );
    assert!(
      prefixes.len() <= 3,
      "unexpected extra list_page calls: {prefixes:?}"
    );
    round_prefixes.push(prefixes.len());

    let _ = fs::remove_dir_all(dir1);
    let _ = fs::remove_dir_all(dir2);
  }
  assert!(
    round_prefixes.windows(2).all(|w| w[0] == w[1]),
    "3-round pagination call counts diverged: {round_prefixes:?}"
  );
  Ok(())
}
