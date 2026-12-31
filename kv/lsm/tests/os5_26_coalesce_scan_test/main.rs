//! Regression tests for OS5_26 range-coalesced cold SST scans and metadata reads.

mod zero_copy;

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  task::Poll,
};
use std::{error::Error, rc::Rc};

use anydb_kv_format::{
  BlockHandle, CodecKind, DataBlock, EntryKind, FOOTER_LEN, FilterKeyDomain, FilterPolicy,
  MIN_BLOCK_SIZE, SST_TAIL_PREFETCH_BYTES, SstBuilder, SstFooter, SstIndexRef, SstMeta,
};
use anydb_kv_lsm::{CacheHint, DurabilityMode, LsmCfg, LsmEngine, ScanOpts};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type ReadLog = Rc<RefCell<Vec<(String, u64, u32)>>>;

#[derive(Clone, Default)]
struct RecordingObjStore {
  inner: MemObjStore,
  reads: ReadLog,
  truncate_next: Rc<Cell<bool>>,
  corrupt_next: Rc<Cell<bool>>,
  pending_once: Rc<Cell<bool>>,
}

impl RecordingObjStore {
  fn clear_reads(&self) {
    self.reads.borrow_mut().clear();
  }

  fn reads(&self) -> Vec<(String, u64, u32)> {
    self.reads.borrow().clone()
  }
}

impl ObjStreamStore for RecordingObjStore {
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

impl ObjStore for RecordingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.pending_once.replace(false) {
      let mut yielded = false;
      poll_fn(|_| {
        if yielded {
          Poll::Ready(())
        } else {
          yielded = true;
          Poll::Pending
        }
      })
      .await;
    }
    self
      .reads
      .borrow_mut()
      .push((key.as_str().to_string(), range.off, range.len));
    let mut data = self.inner.range_read(key, range).await?;
    if self.truncate_next.replace(false) && !data.is_empty() {
      data.truncate(data.len() / 2);
    } else if self.corrupt_next.replace(false) && !data.is_empty() {
      let last = data.len() - 1;
      data[last] ^= 0xff;
    }
    Ok(data)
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

fn decode_flat_handles(raw: &[u8]) -> TestResult<(SstFooter, Vec<BlockHandle>)> {
  if raw.len() < FOOTER_LEN {
    return Err("sst shorter than footer".into());
  }
  let footer = SstFooter::decode(&raw[raw.len() - FOOTER_LEN..])?;
  let idx_off = usize::try_from(footer.index_off)?;
  let idx_end = idx_off + usize::try_from(footer.index_len)?;
  let index = SstIndexRef::decode_checked(
    raw
      .get(idx_off..idx_end)
      .ok_or("index slice out of bounds")?,
  )?;
  let mut handles = Vec::new();
  let mut cur = index.cursor();
  while cur.valid() {
    let (_, handle) = cur.entry()?;
    handles.push(handle);
    if !cur.advance() {
      break;
    }
  }
  Ok((footer, handles))
}

async fn build_flushed_sst(
  shard_id: u64,
  key_cnt: u32,
  val_len: usize,
) -> TestResult<(
  RecordingObjStore,
  String,
  SstFooter,
  Vec<BlockHandle>,
  Vec<(Vec<u8>, Vec<u8>)>,
)> {
  let obj = RecordingObjStore::default();
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.l0_compression = Some(CodecKind::Raw);
  cfg.memtable_max_byte = 4 * 1024 * 1024;
  let lsm: LsmEngine<RecordingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default()).await?;

  let pad = "a".repeat(val_len);
  let mut expected = Vec::with_capacity(key_cnt as usize);
  for i in 0..key_cnt {
    let k = format!("k:{i:05}").into_bytes();
    let v = format!("v:{i:05}:{pad}").into_bytes();
    lsm.put(k.clone(), v.clone()).await?;
    expected.push((k, v));
  }
  let meta = lsm.flush().await?.ok_or("expected flushed SST")?;
  lsm.close().await?;

  let sst_key_str = meta.sst_obj_key(shard_id);
  let sst_key = ObjKey::parse(&sst_key_str)?;
  let raw = obj.inner.get(&sst_key).await?.data;
  let (footer, handles) = decode_flat_handles(&raw)?;
  Ok((obj, sst_key_str, footer, handles, expected))
}

fn large_cache() -> MockHybridCache {
  MockHybridCache::new(MockCacheCfg {
    mem_cap_byte: 4 * 1024 * 1024,
    disk_cap_byte: 8 * 1024 * 1024,
    default_retry_ms: 5,
  })
}

#[hio::test]
async fn os5_26_coalesces_16_adjacent_data_blocks_and_hits_cache_zero_rereads() -> TestResult {
  let (obj, sst_key_str, footer, handles, expected) = build_flushed_sst(261, 32, 2048).await?;
  assert!(
    handles.len() >= 16,
    "expected >= 16 data blocks, got {}",
    handles.len()
  );

  // Open a cold engine instance to ensure zero cached blocks before scan.
  let mut cfg = LsmCfg::new(261, Epoch(2));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let cold_lsm: LsmEngine<RecordingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), large_cache()).await?;

  obj.clear_reads();
  let rows = cold_lsm.scan(b"", b"", false, 64).await?;
  assert_eq!(rows, expected);

  let cold_reads = obj.reads();
  let data_reads: Vec<_> = cold_reads
    .iter()
    .filter(|(k, off, _)| k == &sst_key_str && *off < footer.filter_off)
    .collect();
  assert!(
    !data_reads.is_empty() && data_reads.len() <= 2,
    "expected 16+ adjacent uncached data blocks to coalesce into <= 2 range_reads, got {} ({data_reads:?})",
    data_reads.len()
  );

  // Repeat scan must hit cache with zero additional ObjStore range_read calls.
  obj.clear_reads();
  let warm_rows = cold_lsm.scan(b"", b"", false, 64).await?;
  assert_eq!(warm_rows, expected);
  assert!(
    obj.reads().is_empty(),
    "cached repeat scan must issue zero range_reads, got {:?}",
    obj.reads()
  );
  cold_lsm.close().await?;

  // Verify cold reverse scan coalesces adjacent blocks and preserves exact reverse order.
  let mut rev_cfg = LsmCfg::new(261, Epoch(3));
  rev_cfg.block_size_byte = MIN_BLOCK_SIZE;
  let rev_lsm: LsmEngine<RecordingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(rev_cfg, obj.clone(), large_cache()).await?;
  obj.clear_reads();
  let rev_rows = rev_lsm.scan(b"", b"", true, 64).await?;
  let mut expected_rev = expected;
  expected_rev.reverse();
  assert_eq!(rev_rows, expected_rev);
  let rev_data_reads: Vec<_> = obj
    .reads()
    .into_iter()
    .filter(|(k, off, _)| k == &sst_key_str && *off < footer.filter_off)
    .collect();
  assert!(
    !rev_data_reads.is_empty() && rev_data_reads.len() <= 2,
    "expected reverse scan to coalesce into <= 2 range_reads, got {}",
    rev_data_reads.len()
  );
  rev_lsm.close().await?;
  Ok(())
}

#[hio::test]
async fn os5_26_does_not_coalesce_across_large_cached_gap() -> TestResult {
  let (obj, sst_key_str, footer, handles, expected) = build_flushed_sst(262, 48, 2048).await?;
  assert!(
    handles.len() >= 24,
    "expected >= 24 data blocks, got {}",
    handles.len()
  );

  let sst_key = ObjKey::parse(&sst_key_str)?;
  let raw = obj.inner.get(&sst_key).await?.data;
  let mut mid_keys = Vec::new();
  for &handle in &handles[4..(handles.len() - 4)] {
    let off = usize::try_from(handle.off)?;
    let end = off + usize::try_from(handle.len)?;
    let blk = DataBlock::decode(raw.get(off..end).ok_or("block slice out of bounds")?)?;
    let cur = blk.cursor();
    if cur.valid() {
      let (key, ..) = cur.entry()?;
      mid_keys.push(key.to_vec());
    }
  }
  assert!(mid_keys.len() >= 16);

  let mut cfg = LsmCfg::new(262, Epoch(2));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let lsm: LsmEngine<RecordingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), large_cache()).await?;

  // Warm the middle >= 16 blocks (>= 64 KiB) so cold head and tail runs have a large gap.
  for key in &mid_keys {
    assert!(lsm.get(key).await?.is_some());
  }

  obj.clear_reads();
  let rows = lsm.scan(b"", b"", false, 64).await?;
  assert_eq!(rows, expected);

  let data_reads: Vec<_> = obj
    .reads()
    .into_iter()
    .filter(|(k, off, _)| k == &sst_key_str && *off < footer.filter_off)
    .collect();
  assert_eq!(
    data_reads.len(),
    2,
    "expected 2 disjoint range_reads around large cached middle gap, got {data_reads:?}"
  );

  let bytes_read: u64 = data_reads.iter().map(|(_, _, len)| u64::from(*len)).sum();
  let total_data_bytes: u64 = handles.iter().map(|h| u64::from(h.len)).sum();
  assert!(
    bytes_read * 2 < total_data_bytes,
    "coalesced scan must not read across large cached gap: read={bytes_read}, total={total_data_bytes}"
  );
  lsm.close().await?;
  Ok(())
}

#[hio::test]
async fn os5_26_coalesces_overflow_filter_index_partitioned_leaves_and_scan_coalesced() -> TestResult
{
  // Part A: Large flat SST whose Filter + Index both overflow the 64 KiB tail window.
  let obj = RecordingObjStore::default();
  let mut cfg = LsmCfg::new(263, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let lsm: LsmEngine<RecordingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), large_cache()).await?;
  lsm.put(b"zzz_seed_a".to_vec(), b"s".to_vec()).await?;
  let seed_a = lsm.flush().await?.ok_or("expected seed_a sst")?;

  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_compression(CodecKind::Lz4Fast)
    .with_filter_policy(FilterPolicy::FastLocalBloom { bits_per_key: 64 })?
    .with_index_partition_cfg(usize::MAX, 4096);
  let pad = "x".repeat(3800);
  let mut expected = Vec::with_capacity(20000);
  for i in 0..20000_u32 {
    let k = format!("big:{i:05}").into_bytes();
    let v = format!("val:{i:05}:{pad}").into_bytes();
    builder.push(&k, EntryKind::Put, &v)?;
    expected.push((k, v));
  }
  let built = builder.finish()?;
  assert!(built.block_cnt >= 2000);
  let tail_off = (built.bytes.len() as u64).saturating_sub(SST_TAIL_PREFETCH_BYTES as u64);
  assert!(
    built.footer.filter_off < tail_off && built.footer.index_off < tail_off,
    "expected both Filter and Index to overflow 64 KiB tail window"
  );

  let sst_id = seed_a.sst_id + 1;
  let sst_key_str = format!("shard/263/sst/{sst_id:020}");
  let sst_key = ObjKey::parse(&sst_key_str)?;
  obj
    .put(
      &sst_key,
      &built.bytes,
      PutCond::fence("shard:263", Epoch(1)),
    )
    .await?;
  let meta = SstMeta::new(
    sst_id,
    1,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  lsm.publish_compaction(&[seed_a.sst_id], vec![meta]).await?;

  obj.clear_reads();
  let rows = lsm
    .scan_coalesced(
      b"big:00000",
      b"big:00040",
      ScanOpts {
        reverse: false,
        limit: 32,
        prefetch_blocks: 4,
        data_cache_hint: CacheHint::Normal,
      },
    )
    .await?;
  assert_eq!(rows, expected[..32]);

  let meta_reads = obj.reads();
  let expected_meta_len = built.footer.filter_len + built.footer.index_len;
  assert!(
    meta_reads.iter().any(|(k, off, len)| k == &sst_key_str
      && *off == built.footer.filter_off
      && *len == expected_meta_len),
    "expected Filter + Index overflowing 64 KiB tail window to coalesce into one range_read, got {meta_reads:?}"
  );

  // Second pass via `scan_coalesced` with `CacheHint::Normal` hits cache with zero duplicate reads.
  let (obj_c, sst_key_c, footer_c, handles_c, expected_c) =
    build_flushed_sst(264, 64, 2048).await?;
  assert!(handles_c.len() >= 32);
  let mut cfg_c = LsmCfg::new(264, Epoch(2));
  cfg_c.block_size_byte = MIN_BLOCK_SIZE;
  let lsm_c: LsmEngine<RecordingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg_c, obj_c.clone(), large_cache()).await?;
  obj_c.clear_reads();
  let first_64 = lsm_c
    .scan_coalesced(
      b"",
      b"",
      ScanOpts {
        reverse: false,
        limit: usize::MAX,
        prefetch_blocks: 4,
        data_cache_hint: CacheHint::Normal,
      },
    )
    .await?;
  assert_eq!(first_64, expected_c);
  let data_reads_64: Vec<_> = obj_c
    .reads()
    .into_iter()
    .filter(|(k, off, len)| {
      k == &sst_key_c && off.saturating_add(u64::from(*len)) <= footer_c.filter_off
    })
    .collect();
  assert!(
    !data_reads_64.is_empty() && data_reads_64.len() <= 2,
    "expected 32 blocks for 64 keys to coalesce into <= 2 range_reads, got {}",
    data_reads_64.len()
  );

  obj_c.clear_reads();
  let cached_64 = lsm_c
    .scan_coalesced(
      b"",
      b"",
      ScanOpts {
        reverse: false,
        limit: usize::MAX,
        prefetch_blocks: 4,
        data_cache_hint: CacheHint::Normal,
      },
    )
    .await?;
  assert_eq!(cached_64, expected_c);
  assert!(obj_c.reads().is_empty());
  lsm_c.close().await?;

  // Part B: Partitioned index SST coalesces leaf index partition blocks into a single range_read.
  let mut p_builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_compression(CodecKind::Raw)
    .with_index_partition_cfg(256, 256);
  let mut p_expected = Vec::with_capacity(200);
  for i in 0..200_u32 {
    let k = format!("part:{i:05}").into_bytes();
    let v = format!("pv:{i:05}:{pad}").into_bytes();
    p_builder.push(&k, EntryKind::Put, &v)?;
    p_expected.push((k, v));
  }
  let p_built = p_builder.finish()?;
  assert!(p_built.block_cnt >= 90);
  let p_sst_id = sst_id + 1;
  let p_sst_key_str = format!("shard/263/sst/{p_sst_id:020}");
  let p_sst_key = ObjKey::parse(&p_sst_key_str)?;
  obj
    .put(
      &p_sst_key,
      &p_built.bytes,
      PutCond::fence("shard:263", Epoch(1)),
    )
    .await?;
  let p_meta = SstMeta::new(
    p_sst_id,
    1,
    p_built.min_key,
    p_built.max_key,
    p_built.bytes.len() as u64,
    p_built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  lsm.publish_compaction(&[sst_id], vec![p_meta]).await?;

  obj.clear_reads();
  let p_rows = lsm.scan(b"part:00000", b"part:00200", false, 32).await?;
  assert_eq!(p_rows, p_expected[..32]);
  let part_reads: Vec<_> = obj
    .reads()
    .into_iter()
    .filter(|(k, off, len)| {
      k == &p_sst_key_str && off.saturating_add(u64::from(*len)) <= p_built.footer.filter_off
    })
    .collect();
  // One coalesced read for partition index leaves + one coalesced read for 16 data blocks.
  assert!(
    part_reads.len() <= 2,
    "expected partitioned index leaves + data blocks to coalesce into <= 2 range_reads, got {part_reads:?}"
  );

  lsm.close().await?;
  Ok(())
}
