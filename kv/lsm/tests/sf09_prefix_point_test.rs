use core::{cell::Cell, mem::size_of};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{
  EntryKind, FilterKeyDomain, FormatErr, SstFilterRef, SstStreamBuilder, WAL_OP_PUT, WalOp, crc32c,
  mvcc_user_key_split,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio_cache::RegionCfg;
use ihash::hash64;

#[derive(Clone)]
struct ReadCounterObj {
  inner: MemObjStore,
  range_reads: Rc<Cell<usize>>,
  non_tail_reads: Rc<Cell<usize>>,
}

impl ReadCounterObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      range_reads: Rc::new(Cell::new(0)),
      non_tail_reads: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.range_reads.set(0);
    self.non_tail_reads.set(0);
  }
}

impl ObjStore for ReadCounterObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_reads.set(self.range_reads.get() + 1);
    let obj_len = self.inner.head(key).await?.size_byte;
    if range.off.saturating_add(u64::from(range.len)) < obj_len {
      self.non_tail_reads.set(self.non_tail_reads.get() + 1);
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

fn encode_mvcc_test_key(user_key: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 12);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ts).to_be_bytes());
  out.extend_from_slice(&(!0_u32).to_be_bytes());
  out
}

fn encode_mvcc_end(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 12);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&[0xFF; 12]);
  out
}

fn temp_cache_dir(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  env::temp_dir().join(format!("anydb_sf09_{tag}_{}_{}", process::id(), nanos))
}

#[test]
fn sf09_aflt_chunk_table_is_zero_alloc_and_rejects_corruption() {
  // Verify SstFilterRef is a small Copy stack handle without Vec heap allocations.
  assert!(size_of::<SstFilterRef<'_>>() <= 48);

  let mut sb = SstStreamBuilder::new(4096)
    .with_level(1)
    .unwrap()
    .with_filter_chunk_keys(64)
    .with_key_split(mvcc_user_key_split);
  for i in 0..320_u32 {
    let uk = format!("tenant_alpha:key_{i:05}");
    let ik = encode_mvcc_test_key(uk.as_bytes(), 1000 + u64::from(i));
    let _ = sb.push(&ik, EntryKind::Put, b"payload").unwrap();
  }
  let tail = sb.finish().unwrap();
  let filter_raw = &tail.filter_bytes;

  let view = SstFilterRef::decode(filter_raw).unwrap();
  let fast_view = SstFilterRef::from_verified(filter_raw).unwrap();
  assert_eq!(view.chunk_cnt(), 5);
  assert_eq!(fast_view.chunk_cnt(), 5);

  let target_uk = b"tenant_alpha:key_00250";
  let target_end = encode_mvcc_end(target_uk);
  assert!(fast_view.may_contain_prefix_hash(target_uk, &target_end, hash64(target_uk)));

  let missing_uk = b"tenant_alpha:missing_99999";
  let missing_end = encode_mvcc_end(missing_uk);
  assert!(!fast_view.may_contain_prefix_hash(missing_uk, &missing_end, hash64(missing_uk)));

  // Tamper chunk offset slot in table -> must be rejected by decode().
  let mut bad = filter_raw.clone();
  bad[12] ^= 0x01;
  assert!(matches!(
    SstFilterRef::decode(&bad),
    Err(FormatErr::CorruptCrc { .. })
  ));
}

#[hio::test]
async fn sf09_get_latest_by_prefix_prunes_100_mvcc_ssts_via_user_key_filter() {
  let dir = temp_cache_dir("100sst");
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let obj = ReadCounterObj::new();
  let driver = hio::try_current_driver().expect("active hio driver");
  let region = open_region_cache(driver, RegionCfg::new(&dir, 4, 64 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(2 * 1024 * 1024, region, obj.clone());

  let mut cfg = LsmCfg::new(71, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.filter_key_domain = FilterKeyDomain::UserKeyPrefix;
  let engine = LsmEngine::open_paginated(cfg, obj.clone(), cache)
    .await
    .unwrap();

  // Flush 100 distinct SSTs; every SST spans "tenant_01:0000" .. "tenant_01:ffff" so min/max
  // bounds overlap, sharing an identical 10-byte prefix, with disjoint user keys inside each SST.
  for sst_idx in 0..100_u32 {
    let mut ops = Vec::with_capacity(140);
    // Lower anchor so min_key <= target user_key in all SSTs.
    let anchor_lo = encode_mvcc_test_key(b"tenant_01:0000_anchor", 10);
    ops.push(WalOp::put(anchor_lo, b"a".to_vec()));
    for j in 0..130_u32 {
      let uk = format!("tenant_01:u_{sst_idx:03}_{j:03}");
      ops.push(WalOp::put(
        encode_mvcc_test_key(uk.as_bytes(), 100 + u64::from(j)),
        format!("val-{sst_idx}-{j}").into_bytes(),
      ));
    }
    let anchor_hi = encode_mvcc_test_key(b"tenant_01:zzzz_anchor", 10);
    ops.push(WalOp::put(anchor_hi, b"z".to_vec()));
    ops.sort_by(|a, b| a.key.cmp(&b.key));
    let _ = engine.write_batch(ops, None).await.unwrap();
    let _ = engine.flush().await.unwrap();
  }

  // Query absent user_key: populate tail caches cleanly, then measure a warm absent query
  // (plus initial cold query) to verify negative pruning >= 99% and zero unnecessary data reads.
  let absent_uk = b"tenant_01:u_absent_key";
  let absent_seek = encode_mvcc_test_key(absent_uk, 500);
  let absent_end = encode_mvcc_end(absent_uk);

  // Warm tail metadata cache on SSTs once via first absent pass, then verify <= 1 block read
  // across 100 overlapping SSTs even on warm + repeated probes, AND check data read count directly!
  let _ = engine
    .get_latest_by_prefix(absent_uk, &absent_seek, &absent_end)
    .await
    .unwrap();
  let cold_data_reads = obj.non_tail_reads.get();
  assert!(
    cold_data_reads <= 1,
    "negative point filter across 100 SSTs leaked too many data reads: {cold_data_reads}"
  );

  // Warm query for absent key should do <= 1 cache/origin data read (expected 0).
  obj.reset();
  let miss = engine
    .get_latest_by_prefix(absent_uk, &absent_seek, &absent_end)
    .await
    .unwrap();
  assert_eq!(miss, None);
  assert_eq!(obj.range_reads.get(), 0);

  // Query an existing MVCC user_key stored in SST #57 at multiple timestamps.
  let target_uk = b"tenant_01:u_057_042";
  // Write a newer version ts=200 of same user_key into SST #100? Put directly in SST #101.
  let up_ops = vec![WalOp {
    kind: WAL_OP_PUT,
    key: encode_mvcc_test_key(target_uk, 200),
    val: b"new-200".to_vec(),
  }];
  engine.write_batch(up_ops, None).await.unwrap();
  engine.flush().await.unwrap();
  let exact_200 = encode_mvcc_test_key(target_uk, 200);
  assert_eq!(
    engine.get(&exact_200).await.unwrap(),
    Some(b"new-200".to_vec())
  );

  let seek_150 = encode_mvcc_test_key(target_uk, 150);
  let end_target = encode_mvcc_end(target_uk);
  let (got_k, got_v) = engine
    .get_latest_by_prefix(target_uk, &seek_150, &end_target)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(got_k, encode_mvcc_test_key(target_uk, 142));
  assert_eq!(got_v, b"val-57-42");

  // Also test version <= 250 hits newer version 200 from SST #101.
  let seek_250 = encode_mvcc_test_key(target_uk, 250);
  let (got_k2, got_v2) = engine
    .get_latest_by_prefix(target_uk, &seek_250, &end_target)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(got_k2, encode_mvcc_test_key(target_uk, 200));
  assert_eq!(got_v2, b"new-200");

  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn rv55_01_default_full_key_cfg_get_latest_by_prefix_no_false_negatives() {
  let obj = ReadCounterObj::new();
  let dir = temp_cache_dir("rv55_01_default");
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let region = open_region_cache(driver, RegionCfg::new(&dir, 4, 64 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(2 * 1024 * 1024, region, obj.clone());
  let mut cfg = LsmCfg::new(71, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.memtable_max_byte = 64 * 1024;
  // Explicitly keep default `FilterKeyDomain::FullKey`.
  assert_eq!(cfg.filter_key_domain, FilterKeyDomain::FullKey);

  let engine = LsmEngine::open_paginated(cfg, obj, cache).await.unwrap();

  let uk = b"tenant:user_001";
  let k_old = encode_mvcc_test_key(uk, 100);
  let k_new = encode_mvcc_test_key(uk, 200);
  engine
    .write_batch(
      vec![
        WalOp {
          kind: WAL_OP_PUT,
          key: k_old,
          val: b"v100".to_vec(),
        },
        WalOp {
          kind: WAL_OP_PUT,
          key: k_new.clone(),
          val: b"v200".to_vec(),
        },
      ],
      None,
    )
    .await
    .unwrap();
  engine.flush().await.unwrap();

  // Both direct prefix bounds and MVCC seek bounds must return the newest record without false negative.
  let seek = encode_mvcc_test_key(uk, 500);
  let end = encode_mvcc_end(uk);
  let got = engine
    .get_latest_by_prefix(uk, &seek, &end)
    .await
    .unwrap()
    .expect("default FullKey engine must not false-negative prune get_latest_by_prefix");
  assert_eq!(got, (k_new, b"v200".to_vec()));

  // Also tamper byte 7 (key_domain) on an AFLT frame and confirm decode rejects unknown domain tags.
  let mut sb = SstStreamBuilder::new(4096)
    .with_level(1)
    .unwrap()
    .with_key_domain(FilterKeyDomain::UserKeyPrefix);
  let k = encode_mvcc_test_key(b"u01", 10);
  let _ = sb.push(&k, EntryKind::Put, b"val").unwrap();
  let mut raw = sb.finish().unwrap().filter_bytes;
  raw[7] = 99;
  let end_pos = raw.len() - 4;
  let sum = crc32c(&raw[..end_pos]);
  raw[end_pos..].copy_from_slice(&sum.to_le_bytes());
  assert!(matches!(
    SstFilterRef::decode(&raw),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    SstFilterRef::from_verified(&raw),
    Err(FormatErr::InvalidBlock(_))
  ));

  let _ = fs::remove_dir_all(dir);
}
