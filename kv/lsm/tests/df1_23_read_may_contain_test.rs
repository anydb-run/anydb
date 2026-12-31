//! Regression test for `DF1_23` on the `kv/lsm` read path: `LsmEngine::get` delegates
//! point filtering to `SstFilterRef::may_contain` for `O(log C)` chunk narrowing without
//! multi-chunk false-positive amplification or `UserKeyPrefix` false negatives.

use core::{cell::Cell, error::Error, future::Future};
use std::rc::Rc;

use anydb_kv_format::{
  EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, SstBuilder, SstMeta, parse_filter_header_key_domain,
};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  range_reads: Rc<Cell<usize>>,
}

impl CountingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      range_reads: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.range_reads.set(0);
  }
}

impl ObjStreamStore for CountingObjStore {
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

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_reads.set(self.range_reads.get() + 1);
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

fn mvcc_key(prefix: &str, ts: u64, logical: u32) -> Vec<u8> {
  let mut key = Vec::with_capacity(prefix.len() + 13);
  key.extend_from_slice(prefix.as_bytes());
  key.extend_from_slice(&ts.to_be_bytes());
  key.extend_from_slice(&logical.to_be_bytes());
  key.push(0x01);
  key
}

fn large_mock_cache() -> MockHybridCache {
  MockHybridCache::new(MockCacheCfg {
    mem_cap_byte: 8 * 1024 * 1024,
    disk_cap_byte: 16 * 1024 * 1024,
    default_retry_ms: 5,
  })
}

#[hio::test]
async fn df1_23_read_path_16_chunk_may_contain_prunes_at_single_chunk_fpr() -> TestResult {
  let shard_id = 230_u64;
  let obj = CountingObjStore::new();
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.filter_key_domain = FilterKeyDomain::UserKeyPrefix;
  let lsm: LsmEngine<CountingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), large_mock_cache()).await?;

  // Seed one flushed L0 SST so publish_compaction can replace it with a 16-chunk L1 SST.
  lsm.put(b"seed".to_vec(), b"seed_val".to_vec()).await?;
  let seed_meta = lsm
    .flush()
    .await?
    .ok_or("expected seed sst after initial flush")?;

  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_level(1)?
    .with_filter_chunk_keys(512)
    .with_key_domain(FilterKeyDomain::UserKeyPrefix);
  let total_keys = 16_usize * 512;
  for i in 0..total_keys {
    let key = mvcc_key(&format!("k:{:06}:present", i * 2), 500, 0);
    let val = format!("val:{i:06}:{}", "x".repeat(120)).into_bytes();
    builder.push(&key, EntryKind::Put, &val)?;
  }
  let built = builder.finish()?;
  let f_start = built.footer.filter_off as usize;
  let f_end = f_start + built.footer.filter_len as usize;
  assert_eq!(
    parse_filter_header_key_domain(&built.bytes[f_start..f_end])?,
    FilterKeyDomain::UserKeyPrefix
  );

  let out_id = seed_meta.sst_id + 1;
  let out_meta = SstMeta::new(
    out_id,
    1,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::UserKeyPrefix,
  );
  let out_key = ObjKey::parse(&out_meta.sst_obj_key(shard_id))?;
  obj
    .put(
      &out_key,
      &built.bytes,
      PutCond::fence("shard:230", Epoch(1)),
    )
    .await?;
  lsm
    .publish_compaction(&[seed_meta.sst_id], vec![out_meta])
    .await?;

  // Warm the SST tail (footer + filter + index) once, then verify positive reads across all
  // 16 chunks and measure false-positive data block reads across 2,000 absent probes.
  for chunk in 0_usize..16 {
    let idx = chunk * 512 + 17;
    let present = mvcc_key(&format!("k:{:06}:present", idx * 2), 500, 0);
    let expected = format!("val:{idx:06}:{}", "x".repeat(120)).into_bytes();
    assert_eq!(lsm.get(&present).await?, Some(expected));
  }

  // An interior user_key with a different 13-byte MVCC trailer must still pass the UserKeyPrefix
  // filter via O(log C) chunk narrowing and inspect its data block once.
  obj.reset();
  let diff_ts_probe = mvcc_key(&format!("k:{:06}:present", (5 * 512 + 200) * 2), 999, 1);
  assert_eq!(lsm.get(&diff_ts_probe).await?, None);
  assert_eq!(obj.range_reads.get(), 1);

  // Query 2,000 distinct absent user keys spread across all 16 chunks; O(log C) single-chunk
  // lookup keeps false-positive data-block reads well within <= 2% (unlike 16x linear probing).
  obj.reset();
  let mut probes = 0_usize;
  for chunk in 0_usize..16 {
    for off in 100_usize..225 {
      let idx = chunk * 512 + off;
      let absent = mvcc_key(&format!("k:{:06}:absent", idx * 2), 777, 1);
      assert_eq!(lsm.get(&absent).await?, None);
      probes += 1;
    }
  }
  assert_eq!(probes, 2_000);

  let fp_data_reads = obj.range_reads.get();
  assert!(
    fp_data_reads <= 40,
    "expected <= 40 false-positive data reads across 2,000 probes (<= 2%), got {fp_data_reads}"
  );
  Ok(())
}
