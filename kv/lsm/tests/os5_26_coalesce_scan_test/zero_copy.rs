//! OS4_04 zero-copy cache admission and recovery tests over the real `HybridCache` + `RegionCache`.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_kv_format::{FOOTER_LEN, MIN_BLOCK_SIZE};
use anydb_kv_lsm::{CacheHint, DurabilityMode, LsmCfg, LsmEngine, ScanOpts};
use anydb_mock_cache::MockHybridCache;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CachePayload, CacheResult, CacheStat,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{PlatDriver, buf::io_align};
use hio_buf::AlignedBuf;
use hio_cache::{AlwaysAdmit, HybridCfg, RegionCache, RegionCfg, WritePolicy};

use super::{RecordingObjStore, TestResult, large_cache};

thread_local! {
  static OS4_04_DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_cache_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let seq = OS4_04_DIR_SEQ.with(|cell| {
    let cur = cell.get();
    cell.set(cur.wrapping_add(1));
    cur
  });
  env::temp_dir().join(format!(
    "anydb-os4-04-{tag}-{}-{nonce}-{seq}",
    process::id()
  ))
}

async fn open_hybrid_cache(
  tag: &str,
  mem_max_byte: usize,
  region_byte: u64,
) -> TestResult<(PathBuf, HybridCache<PlatDriver>)> {
  let dir = unique_cache_dir(tag);
  fs::create_dir_all(&dir)?;
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let disk: RegionCache<PlatDriver> =
    open_region_cache(driver, RegionCfg::new(&dir, 2, region_byte)).await?;
  let mut hcfg = HybridCfg::new(mem_max_byte);
  hcfg.write_policy = WritePolicy::WriteOnEviction;
  let cache = HybridCache::with_cfg(hcfg, disk, HybridAdmit::Always(AlwaysAdmit));
  Ok((dir, cache))
}

async fn open_os4_04_hybrid(tag: &str) -> TestResult<(PathBuf, HybridCache<PlatDriver>)> {
  open_hybrid_cache(tag, 512 * 1024, 32 * io_align() as u64).await
}

#[derive(Default)]
struct CachePathAudit {
  put_aligned_cnt: Cell<usize>,
  put_slice_cnt: Cell<usize>,
  put_slice_bytes: Cell<usize>,
  load_aligned_cnt: Cell<usize>,
  load_slice_cnt: Cell<usize>,
  slice_ptrs: RefCell<Vec<(BlockKey, usize, usize)>>,
}

#[derive(Clone)]
struct AuditHybridCache {
  inner: HybridCache<PlatDriver>,
  audit: Rc<CachePathAudit>,
}

struct AuditLoader<'a, L> {
  inner: &'a L,
  audit: &'a CachePathAudit,
}

impl<L: BlockLoader> BlockLoader for AuditLoader<'_, L> {
  async fn load_payload(&self, key: BlockKey) -> CacheResult<CachePayload> {
    let payload = self.inner.load_payload(key).await?;
    match &payload {
      CachePayload::Slice(rc) => {
        self
          .audit
          .load_slice_cnt
          .set(self.audit.load_slice_cnt.get() + 1);
        self
          .audit
          .slice_ptrs
          .borrow_mut()
          .push((key, rc.as_ptr() as usize, rc.len()));
      }
      CachePayload::Aligned(_) => {
        self
          .audit
          .load_aligned_cnt
          .set(self.audit.load_aligned_cnt.get() + 1);
      }
    }
    Ok(payload)
  }
}

impl BlockCache for AuditHybridCache {
  type Block = <HybridCache<PlatDriver> as BlockCache>::Block;

  async fn get(&self, key: BlockKey) -> CacheResult<Option<Self::Block>> {
    self.inner.get(key).await
  }

  async fn get_or_load<L: BlockLoader>(
    &self,
    key: BlockKey,
    loader: &L,
    hint: CacheHint,
  ) -> CacheResult<Self::Block> {
    let audited = AuditLoader {
      inner: loader,
      audit: &self.audit,
    };
    self.inner.get_or_load(key, &audited, hint).await
  }

  fn put(&self, key: BlockKey, data: AlignedBuf, hint: CacheHint) -> CacheResult<AdmitDecision> {
    self
      .audit
      .put_aligned_cnt
      .set(self.audit.put_aligned_cnt.get() + 1);
    self.inner.put(key, data, hint)
  }

  fn put_slice(&self, key: BlockKey, data: &[u8], hint: CacheHint) -> CacheResult<AdmitDecision> {
    self
      .audit
      .put_slice_cnt
      .set(self.audit.put_slice_cnt.get() + 1);
    self
      .audit
      .put_slice_bytes
      .set(self.audit.put_slice_bytes.get() + data.len());
    self.inner.put_slice(key, data, hint)
  }

  fn invalidate(&self, key: BlockKey) -> CacheResult<bool> {
    self.inner.invalidate(key)
  }

  fn stat(&self) -> CacheStat {
    self.inner.stat()
  }
}

fn assert_slice_only_cache_path(audit: &CachePathAudit, tag: &str) {
  assert_eq!(
    audit.put_aligned_cnt.get(),
    0,
    "{tag}: cache writes must never build an AlignedBuf"
  );
  assert_eq!(
    audit.load_aligned_cnt.get(),
    0,
    "{tag}: origin loads into HybridCache must not invoke AlignedBuf::from_slice"
  );
  assert!(
    audit.put_slice_cnt.get() >= 2 && audit.put_slice_bytes.get() > 0,
    "{tag}: tail metadata must be admitted via put_slice"
  );
  assert!(
    audit.load_slice_cnt.get() >= 2,
    "{tag}: metadata and data blocks must enter HybridCache as Rc<[u8]> slices"
  );
}

async fn assert_cached_slice_identity(
  hybrid: &HybridCache<PlatDriver>,
  audit: &CachePathAudit,
  tag: &str,
) -> TestResult {
  let ptrs = audit.slice_ptrs.borrow().clone();
  let (data_key, data_ptr, _) = ptrs
    .iter()
    .copied()
    .find(|(k, ..)| k.kind == BlockKind::Data)
    .ok_or_else(|| format!("{tag}: missing audited data slice load"))?;
  let cached = hybrid
    .get(data_key)
    .await?
    .ok_or_else(|| format!("{tag}: scanned data block must be cached"))?;
  assert_eq!(
    cached.as_ptr() as usize,
    data_ptr,
    "{tag}: cached data block must reuse the loaded Rc<[u8]> allocation"
  );
  Ok(())
}

async fn write_scan_fixture(
  obj: RecordingObjStore,
  shard_id: u64,
  key_cnt: u32,
) -> TestResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let mut wcfg = LsmCfg::new(shard_id, Epoch(1));
  wcfg.durability = DurabilityMode::AsyncBatch;
  wcfg.block_size_byte = MIN_BLOCK_SIZE;
  wcfg.memtable_max_byte = 4 * 1024 * 1024;
  let writer: LsmEngine<RecordingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(wcfg, obj.clone(), large_cache()).await?;
  let pad = "c".repeat(1024);
  let mut expected = Vec::with_capacity(key_cnt as usize);
  for i in 0..key_cnt {
    let k = format!("s:{i:05}").into_bytes();
    let v = format!("val:{i:05}:{pad}").into_bytes();
    writer.put(k.clone(), v.clone()).await?;
    expected.push((k, v));
  }
  writer.flush().await?.ok_or("expected scan SST meta")?;
  writer.close().await?;
  Ok(expected)
}

#[hio::test]
async fn os4_04_hybrid_miss_and_tail_footer_avoid_aligned_copies_and_persist_slices() -> TestResult
{
  let obj = RecordingObjStore::default();
  let shard_id = 404_u64;
  let mut wcfg = LsmCfg::new(shard_id, Epoch(1));
  wcfg.durability = DurabilityMode::AsyncBatch;
  wcfg.block_size_byte = 16 * 1024;
  wcfg.memtable_max_byte = 512 * 1024;
  let writer: LsmEngine<RecordingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(wcfg, obj.clone(), large_cache()).await?;
  let mut expected = Vec::new();
  for i in 0..64_u32 {
    let k = format!("z:{i:04}").into_bytes();
    let v = vec![b'a' + (i % 26) as u8; 1024];
    writer.put(k.clone(), v.clone()).await?;
    expected.push((k, v));
  }
  let meta = writer.flush().await?.ok_or("expected SST meta")?;
  writer.close().await?;

  let (dir, hybrid) = open_os4_04_hybrid("zero-copy").await?;
  let audit = Rc::new(CachePathAudit::default());
  let cache = AuditHybridCache {
    inner: hybrid.clone(),
    audit: Rc::clone(&audit),
  };
  let mut rcfg = LsmCfg::new(shard_id, Epoch(2));
  rcfg.block_size_byte = 16 * 1024;
  let reader: LsmEngine<RecordingObjStore, PlatDriver, AuditHybridCache> =
    LsmEngine::open_with_cache(rcfg, obj.clone(), cache.clone()).await?;

  assert_eq!(
    reader.get(&expected[0].0).await?,
    Some(expected[0].1.clone())
  );
  assert_eq!(
    audit.put_aligned_cnt.get(),
    0,
    "64B footer and tail sections must not allocate AlignedBuf"
  );
  assert_eq!(
    audit.load_aligned_cnt.get(),
    0,
    "origin block/tail loads into HybridCache must not invoke AlignedBuf::from_slice"
  );
  assert!(
    audit.put_slice_cnt.get() >= 2 && audit.put_slice_bytes.get() > 0,
    "tail prefetch must admit filter and index via put_slice"
  );
  assert!(
    audit.load_slice_cnt.get() >= 2,
    "footer and data blocks must enter HybridCache as Rc<[u8]> slices"
  );

  let ptrs = audit.slice_ptrs.borrow().clone();
  let footer_off = meta.size_byte - FOOTER_LEN as u64;
  let (footer_key, footer_ptr, footer_len) = ptrs
    .iter()
    .copied()
    .find(|(k, ..)| k.kind == BlockKind::Meta && k.block_off == footer_off)
    .ok_or("missing audited footer slice load")?;
  assert_eq!(footer_len, FOOTER_LEN);
  let cached_footer = hybrid
    .get(footer_key)
    .await?
    .ok_or("footer must be cached")?;
  assert_eq!(cached_footer.as_ptr() as usize, footer_ptr);
  let (data_key, data_ptr, _) = ptrs
    .iter()
    .copied()
    .find(|(k, ..)| k.kind == BlockKind::Data)
    .ok_or("missing audited data slice load")?;
  let cached_data = hybrid.get(data_key).await?.ok_or("data must be cached")?;
  assert_eq!(cached_data.as_ptr() as usize, data_ptr);

  // Spill unaligned Rc<[u8]> slices (including 64B footer) to RegionCache and recover from disk.
  drop(cached_footer);
  drop(cached_data);
  hybrid.set_mem_max_byte(1);
  hybrid.try_drain_writes().await?;
  hybrid.set_mem_max_byte(512 * 1024);
  obj.clear_reads();
  assert_eq!(
    reader.get(&expected[0].0).await?,
    Some(expected[0].1.clone())
  );
  assert!(
    obj.reads().is_empty(),
    "disk-tier recovery of unaligned slices must hit RegionCache without origin reads"
  );
  reader.close().await?;
  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn os4_04_scan_and_scan_coalesced_avoid_aligned_copies_and_persist_slices() -> TestResult {
  let obj = RecordingObjStore::default();
  let shard_id = 406_u64;
  let expected = write_scan_fixture(obj.clone(), shard_id, 64).await?;
  let region_byte = 256 * io_align() as u64;

  // 1. `scan` coalesces cold data blocks through `SliceBlockLoader::load_payload`.
  let (dir_scan, hybrid_scan) = open_hybrid_cache("scan-path", 512 * 1024, region_byte).await?;
  let audit_scan = Rc::new(CachePathAudit::default());
  let cache_scan = AuditHybridCache {
    inner: hybrid_scan.clone(),
    audit: Rc::clone(&audit_scan),
  };
  let mut scan_cfg = LsmCfg::new(shard_id, Epoch(2));
  scan_cfg.block_size_byte = MIN_BLOCK_SIZE;
  let reader_scan: LsmEngine<RecordingObjStore, PlatDriver, AuditHybridCache> =
    LsmEngine::open_with_cache(scan_cfg, obj.clone(), cache_scan).await?;

  obj.clear_reads();
  let scan_rows = reader_scan.scan(b"", b"", false, 64).await?;
  assert_eq!(scan_rows, expected);
  assert_slice_only_cache_path(&audit_scan, "scan");
  assert_cached_slice_identity(&hybrid_scan, &audit_scan, "scan").await?;

  // Evict every scan-admitted slice to RegionCache disk and reload without origin reads.
  hybrid_scan.set_mem_max_byte(1);
  hybrid_scan.try_drain_writes().await?;
  hybrid_scan.set_mem_max_byte(512 * 1024);
  obj.clear_reads();
  let reload_rows = reader_scan.scan(b"", b"", false, 64).await?;
  assert_eq!(reload_rows, expected);
  assert!(
    obj.reads().is_empty(),
    "disk-tier reload of scanned slices must not read the origin, got {:?}",
    obj.reads()
  );
  reader_scan.close().await?;
  let _ = fs::remove_dir_all(dir_scan);

  // 2. `scan_coalesced` takes the same slice-only admission path.
  let (dir_coal, hybrid_coal) =
    open_hybrid_cache("scan-coalesced", 512 * 1024, region_byte).await?;
  let audit_coal = Rc::new(CachePathAudit::default());
  let cache_coal = AuditHybridCache {
    inner: hybrid_coal.clone(),
    audit: Rc::clone(&audit_coal),
  };
  let mut coal_cfg = LsmCfg::new(shard_id, Epoch(3));
  coal_cfg.block_size_byte = MIN_BLOCK_SIZE;
  let reader_coal: LsmEngine<RecordingObjStore, PlatDriver, AuditHybridCache> =
    LsmEngine::open_with_cache(coal_cfg, obj.clone(), cache_coal).await?;
  let coal_opts = ScanOpts {
    reverse: false,
    limit: usize::MAX,
    prefetch_blocks: 4,
    data_cache_hint: CacheHint::Normal,
  };

  obj.clear_reads();
  let coal_rows = reader_coal.scan_coalesced(b"", b"", coal_opts).await?;
  assert_eq!(coal_rows, expected);
  assert_slice_only_cache_path(&audit_coal, "scan_coalesced");
  assert_cached_slice_identity(&hybrid_coal, &audit_coal, "scan_coalesced").await?;

  hybrid_coal.set_mem_max_byte(1);
  hybrid_coal.try_drain_writes().await?;
  hybrid_coal.set_mem_max_byte(512 * 1024);
  obj.clear_reads();
  let coal_reload = reader_coal.scan_coalesced(b"", b"", coal_opts).await?;
  assert_eq!(coal_reload, expected);
  assert!(
    obj.reads().is_empty(),
    "disk-tier reload of coalesced scan slices must not read the origin, got {:?}",
    obj.reads()
  );
  reader_coal.close().await?;
  let _ = fs::remove_dir_all(dir_coal);
  Ok(())
}

#[hio::test]
async fn os4_04_truncation_corrupt_and_cancel_recovery_preserve_contracts() -> TestResult {
  let obj = RecordingObjStore::default();
  let shard_id = 405_u64;
  let mut wcfg = LsmCfg::new(shard_id, Epoch(1));
  wcfg.durability = DurabilityMode::AsyncBatch;
  wcfg.block_size_byte = MIN_BLOCK_SIZE;
  let writer: LsmEngine<RecordingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(wcfg, obj.clone(), large_cache()).await?;
  writer.put(b"k1".to_vec(), b"v1-payload".to_vec()).await?;
  let meta = writer.flush().await?.ok_or("expected SST meta")?;
  writer.close().await?;

  let (dir, hybrid) = open_os4_04_hybrid("fault-recover").await?;
  let reader: LsmEngine<RecordingObjStore, PlatDriver, HybridCache<PlatDriver>> =
    LsmEngine::open_with_cache(LsmCfg::new(shard_id, Epoch(2)), obj.clone(), hybrid.clone())
      .await?;
  let footer_key = BlockKey {
    shard: ShardId::new(shard_id),
    sst_id: meta.sst_id,
    block_off: meta.size_byte - FOOTER_LEN as u64,
    block_len: FOOTER_LEN as u32,
    kind: BlockKind::Meta,
  };

  // 1. Short/truncated origin read must fail closed without caching partial bytes.
  obj.truncate_next.set(true);
  assert!(reader.get(b"k1").await.is_err());
  assert!(hybrid.get(footer_key).await?.is_none());

  // 2. Corrupt origin tail bytes must fail closed without poisoning cache.
  obj.corrupt_next.set(true);
  assert!(reader.get(b"k1").await.is_err());
  assert!(hybrid.get(footer_key).await?.is_none());

  // 3. Dropping an in-flight read mid-load must leave the flight clean so retry recovers.
  obj.pending_once.set(true);
  {
    let mut fut = pin!(reader.get(b"k1"));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }
  assert_eq!(reader.get(b"k1").await?, Some(b"v1-payload".to_vec()));
  assert!(hybrid.get(footer_key).await?.is_some());

  reader.close().await?;
  let _ = fs::remove_dir_all(dir);
  Ok(())
}
