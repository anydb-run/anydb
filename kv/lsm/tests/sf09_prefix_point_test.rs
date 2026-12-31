use core::{cell::Cell, future::Future};
use std::{
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{
  EntryKind, FilterKeyDomain, FormatErr, SstBuilder, SstFilterRef, SstMeta, SstStreamBuilder,
  WAL_OP_PUT, WalOp, crc32c, mvcc_user_key_split,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align};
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

impl ObjStreamStore for ReadCounterObj {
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

fn encode_mvcc_test_key(user_key: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ts).to_be_bytes());
  out.extend_from_slice(&(!0_u32).to_be_bytes());
  out.push(0x01);
  out
}

fn encode_mvcc_start(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&[0x00; 13]);
  out
}

fn encode_mvcc_end(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&[0xFF; 13]);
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
  let region = open_region_cache(driver, RegionCfg::new(&dir, 4, 16 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(2 * 1024 * 1024, region);

  let mut cfg = LsmCfg::new(71, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.filter_key_domain = FilterKeyDomain::UserKeyPrefix;
  let engine = LsmEngine::open(cfg, obj.clone(), cache).await.unwrap();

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
  let region = open_region_cache(driver, RegionCfg::new(&dir, 4, 16 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(2 * 1024 * 1024, region);
  let mut cfg = LsmCfg::new(71, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.memtable_max_byte = 64 * 1024;
  // Explicitly keep default `FilterKeyDomain::FullKey`.
  assert_eq!(cfg.filter_key_domain, FilterKeyDomain::FullKey);

  let engine = LsmEngine::open(cfg, obj, cache).await.unwrap();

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

#[hio::test]
async fn sf12_split_comparer_isolates_prefix_keys_a_and_ab() -> Result<(), Box<dyn Error>> {
  let obj = ReadCounterObj::new();
  let dir = temp_cache_dir("sf12_split_prefix");
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().ok_or("active hio driver")?;
  let region = open_region_cache(driver, RegionCfg::new(&dir, 4, 16 * io_align() as u64)).await?;
  let cache = HybridCache::new(512 * 1024, region);
  let mut cfg = LsmCfg::new(72, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.filter_key_domain = FilterKeyDomain::UserKeyPrefix;
  let engine = LsmEngine::open(cfg, obj, cache).await?;

  let k_a_100 = encode_mvcc_test_key(b"a", 100);
  let k_a_200 = encode_mvcc_test_key(b"a", 200);
  let k_a0_150 = encode_mvcc_test_key(b"a\x00", 150);
  let k_ab_300 = encode_mvcc_test_key(b"ab", 300);

  engine
    .write_batch(
      vec![
        WalOp::put(k_ab_300.clone(), b"val_ab_300".to_vec()),
        WalOp::put(k_a0_150.clone(), b"val_a0_150".to_vec()),
        WalOp::put(k_a_100.clone(), b"val_a_100".to_vec()),
        WalOp::put(k_a_200.clone(), b"val_a_200".to_vec()),
      ],
      None,
    )
    .await?;

  // Range `[a||0x00*13, a||0xFF*13)` must never include `b"a\x00"` or `b"ab"`.
  let rows_a = engine
    .scan(&encode_mvcc_start(b"a"), &encode_mvcc_end(b"a"), false, 16)
    .await?;
  assert_eq!(
    rows_a,
    vec![
      (k_a_200.clone(), b"val_a_200".to_vec()),
      (k_a_100.clone(), b"val_a_100".to_vec()),
    ]
  );

  // Prefix point lookup at ts=150 for `b"a"` must hit `k_a_100`, isolated from `b"a\x00"` and `b"ab"`.
  let seek_a_150 = encode_mvcc_test_key(b"a", 150);
  assert_eq!(
    engine
      .get_latest_by_prefix(b"a", &seek_a_150, &encode_mvcc_end(b"a"))
      .await?,
    Some((k_a_100.clone(), b"val_a_100".to_vec()))
  );

  let seek_ab_500 = encode_mvcc_test_key(b"ab", 500);
  assert_eq!(
    engine
      .get_latest_by_prefix(b"ab", &seek_ab_500, &encode_mvcc_end(b"ab"))
      .await?,
    Some((k_ab_300.clone(), b"val_ab_300".to_vec()))
  );

  // Full scan preserves `user_key` ascending then timestamp descending order.
  let all = engine.scan(&[], &[], false, 16).await?;
  let keys: Vec<&[u8]> = all.iter().map(|(k, _)| k.as_slice()).collect();
  assert_eq!(
    keys,
    vec![
      k_a_200.as_slice(),
      k_a_100.as_slice(),
      k_a0_150.as_slice(),
      k_ab_300.as_slice(),
    ]
  );

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

async fn assert_split_scans(
  engine: &LsmEngine<ReadCounterObj, PlatDriver>,
  rows: &[(Vec<u8>, Vec<u8>)],
) -> Result<(), Box<dyn Error>> {
  for i in 0..rows.len() {
    for j in i + 1..=rows.len() {
      let start = if i == 0 {
        &[][..]
      } else {
        rows[i].0.as_slice()
      };
      let end = rows.get(j).map_or(&[][..], |(key, _)| key.as_slice());
      for reverse in [false, true] {
        let mut expected = rows[i..j].to_vec();
        if reverse {
          expected.reverse();
        }
        for limit in [1, 2, 16] {
          let got = engine.scan(start, end, reverse, limit).await?;
          assert_eq!(
            got,
            expected[..limit.min(expected.len())],
            "{i}..{j} reverse={reverse} limit={limit}"
          );
        }
      }
    }
  }
  Ok(())
}

#[hio::test]
async fn sf12_same_sst_flush_and_reopen_isolates_prefix_keys_a_and_ab() -> Result<(), Box<dyn Error>>
{
  let obj = ReadCounterObj::new();
  let dir1 = temp_cache_dir("sf12_same_sst_1");
  let dir2 = temp_cache_dir("sf12_same_sst_2");
  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
  let _ = fs::create_dir_all(&dir1);
  let _ = fs::create_dir_all(&dir2);
  let driver = hio::try_current_driver().ok_or("active hio driver")?;
  let region1 = open_region_cache(
    driver.clone(),
    RegionCfg::new(&dir1, 4, 16 * io_align() as u64),
  )
  .await?;
  let cache1 = HybridCache::new(512 * 1024, region1);
  let mut cfg = LsmCfg::mvcc(73, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  assert_eq!(cfg.filter_key_domain, FilterKeyDomain::UserKeyPrefix);
  let engine1 = LsmEngine::open(cfg.clone(), obj.clone(), cache1).await?;

  let k_a_100 = encode_mvcc_test_key(b"a", 100);
  let k_a_200 = encode_mvcc_test_key(b"a", 200);
  let k_a0_150 = encode_mvcc_test_key(b"a\x00", 150);
  let k_ab_300 = encode_mvcc_test_key(b"ab", 300);

  engine1
    .write_batch(
      vec![
        WalOp::put(k_ab_300.clone(), b"val_ab_300".to_vec()),
        WalOp::put(k_a0_150.clone(), b"val_a0_150".to_vec()),
        WalOp::put(k_a_100.clone(), b"val_a_100".to_vec()),
        WalOp::put(k_a_200.clone(), b"val_a_200".to_vec()),
      ],
      None,
    )
    .await?;
  let expected = [
    (k_a_200.clone(), b"val_a_200".to_vec()),
    (k_a_100.clone(), b"val_a_100".to_vec()),
    (k_a0_150.clone(), b"val_a0_150".to_vec()),
    (k_ab_300.clone(), b"val_ab_300".to_vec()),
  ];
  assert_split_scans(&engine1, &expected).await?;
  let hot = engine1.flush().await?.ok_or("missing L0 SST")?;
  assert_split_scans(&engine1, &expected).await?;
  drop(engine1);

  let region2 = open_region_cache(driver, RegionCfg::new(&dir2, 4, 16 * io_align() as u64)).await?;
  let cache2 = HybridCache::new(512 * 1024, region2);
  cfg.epoch = Epoch(2);
  obj.reset();
  let engine2 = LsmEngine::open(cfg.clone(), obj.clone(), cache2).await?;
  assert_eq!(engine2.key_domain(), FilterKeyDomain::UserKeyPrefix);
  assert_eq!(
    obj.range_reads.get(),
    0,
    "verified manifest needs no SST probe"
  );
  assert_split_scans(&engine2, &expected).await?;

  // Exact point lookups from the single flushed SST under Split order.
  assert_eq!(engine2.get(&k_a_200).await?, Some(b"val_a_200".to_vec()));
  assert_eq!(engine2.get(&k_a_100).await?, Some(b"val_a_100".to_vec()));
  assert_eq!(engine2.get(&k_a0_150).await?, Some(b"val_a0_150".to_vec()));
  assert_eq!(engine2.get(&k_ab_300).await?, Some(b"val_ab_300".to_vec()));

  // Prefix range scan and prefix point lookup on reopened SST.
  let rows_a = engine2
    .scan(&encode_mvcc_start(b"a"), &encode_mvcc_end(b"a"), false, 16)
    .await?;
  assert_eq!(
    rows_a,
    vec![
      (k_a_200.clone(), b"val_a_200".to_vec()),
      (k_a_100.clone(), b"val_a_100".to_vec()),
    ]
  );

  let seek_a_150 = encode_mvcc_test_key(b"a", 150);
  assert_eq!(
    engine2
      .get_latest_by_prefix(b"a", &seek_a_150, &encode_mvcc_end(b"a"))
      .await?,
    Some((k_a_100.clone(), b"val_a_100".to_vec()))
  );

  let seek_ab_500 = encode_mvcc_test_key(b"ab", 500);
  assert_eq!(
    engine2
      .get_latest_by_prefix(b"ab", &seek_ab_500, &encode_mvcc_end(b"ab"))
      .await?,
    Some((k_ab_300.clone(), b"val_ab_300".to_vec()))
  );

  // Rebuild the compacted SST with two filter chunks and a cold-tier policy.
  let mut builder = SstBuilder::new(cfg.block_size_byte)
    .with_key_domain(engine2.key_domain())
    .with_filter_chunk_keys(2)
    .with_level(2)?;
  for (key, value) in &expected {
    builder.push(key, EntryKind::Put, value)?;
  }
  let built = builder.finish()?;
  let off = built.footer.filter_off as usize;
  let filter = SstFilterRef::decode(&built.bytes[off..off + built.footer.filter_len as usize])?;
  assert_eq!(filter.chunk_cnt(), 2);
  assert_eq!(filter.key_domain(), engine2.key_domain());
  let cold = SstMeta::new(
    hot.sst_id + 1,
    2,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    engine2.key_domain(),
  );
  obj
    .put(
      &ObjKey::parse(&cold.sst_obj_key(cfg.shard_id))?,
      &built.bytes,
      PutCond::fence(cfg.scope, cfg.epoch),
    )
    .await?;
  engine2
    .publish_compaction(&[hot.sst_id], vec![cold])
    .await?;
  assert_split_scans(&engine2, &expected).await?;

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
  Ok(())
}
