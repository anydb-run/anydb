//! Regression tests for ST1_17: LSM writes reject oversized entries before WAL visibility, while
//! exact-boundary and residual SST entries flush into decodable bounded blocks and recover cleanly.

use core::error::Error;

use anydb_kv_format::{
  BlockBuilder, CodecKind, DEFAULT_MAX_BLOCK_RAW_LEN, DataBlock, DataBlockScanState, EntryKind,
  FOOTER_LEN, FormatErr, MAX_BLOCK_SIZE, SstFooter, SstIndexRef, WalOp, shard_sst_key, wal_prefix,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type Engine = LsmEngine<MemObjStore, PlatDriver, MockHybridCache>;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[hio::test]
async fn st1_17_oversized_entry_rejected_without_wal_or_visibility() -> TestResult {
  const SHARD: u64 = 71;
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::new(SHARD, Epoch(1));
  cfg.memtable_max_byte = 128 * 1024 * 1024;
  cfg.durability = DurabilityMode::AsyncBatch;
  let engine: Engine =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default()).await?;
  let key = b"k".to_vec();
  let seq_before = engine.next_seq();
  let over_val = vec![b'x'; BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN + 1];

  for mode in [DurabilityMode::AsyncBatch, DurabilityMode::SyncWal] {
    let res = engine
      .write_batch(vec![WalOp::put(key.clone(), over_val.clone())], Some(mode))
      .await;
    let err = res.expect_err("oversized entry must be rejected");
    assert!(
      matches!(
        err,
        LsmErr::Format(FormatErr::WalTooLarge | FormatErr::PayloadTooLarge { .. })
      ),
      "unexpected error {err:?}"
    );
    assert_eq!(engine.next_seq(), seq_before);
    assert_eq!(engine.get(&key).await?, None);
    assert!(obj.prefix_empty(&wal_prefix(SHARD), None).await?);
  }

  assert_eq!(engine.put(b"ok".to_vec(), b"1".to_vec()).await?, seq_before);
  engine.close().await?;
  Ok(())
}

#[hio::test]
async fn st1_17_flush_boundary_and_residual_blocks_decode_and_recover() -> TestResult {
  const SHARD: u64 = 72;
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::new(SHARD, Epoch(1));
  cfg.block_size_byte = MAX_BLOCK_SIZE;
  cfg.memtable_max_byte = 128 * 1024 * 1024;
  cfg.wal_group_max_bytes = 4 * 1024 * 1024;
  cfg.l0_compression = Some(CodecKind::Raw);
  cfg.durability = DurabilityMode::SyncWal;
  let engine: Engine =
    LsmEngine::open_with_cache(cfg.clone(), obj.clone(), MockHybridCache::default()).await?;

  let val_a = vec![b'a'; 8192];
  let residual_len = BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN - 4096;
  let val_b = vec![b'b'; residual_len];
  let val_y = vec![b'y'; BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN];
  engine
    .write_batch(vec![WalOp::put(b"a".to_vec(), val_a.clone())], None)
    .await?;
  engine
    .write_batch(vec![WalOp::put(b"b".to_vec(), val_b.clone())], None)
    .await?;
  engine
    .write_batch(vec![WalOp::put(b"y".to_vec(), val_y.clone())], None)
    .await?;

  let wal_empty = obj.prefix_empty(&wal_prefix(SHARD), None).await?;
  assert!(
    !wal_empty,
    "SyncWal writes must persist WAL objects before flush"
  );

  // Drop before flush to verify WAL crash recovery replay readability at exact boundary.
  drop(engine);
  let mut replay_cfg = cfg.clone();
  replay_cfg.epoch = Epoch(2);
  let replayed: Engine =
    LsmEngine::open_with_cache(replay_cfg, obj.clone(), MockHybridCache::default()).await?;
  assert_eq!(replayed.get(b"a").await?, Some(val_a.clone()));
  assert_eq!(replayed.get(b"b").await?, Some(val_b.clone()));
  assert_eq!(replayed.get(b"y").await?, Some(val_y.clone()));

  let sst = replayed.flush().await?.ok_or("flush must emit an SST")?;
  let sst_key = ObjKey::parse(&shard_sst_key(SHARD, sst.sst_id))?;
  let sst_bytes = obj.get(&sst_key).await?.data;
  if sst_bytes.len() < FOOTER_LEN {
    return Err("flushed sst shorter than footer".into());
  }
  let footer = SstFooter::decode(&sst_bytes[sst_bytes.len() - FOOTER_LEN..])?;
  let idx_off = usize::try_from(footer.index_off)?;
  let idx_end = idx_off
    .checked_add(usize::try_from(footer.index_len)?)
    .ok_or("index range overflow")?;
  let index = SstIndexRef::decode_checked(&sst_bytes[idx_off..idx_end])?;
  let mut handle_li = Vec::new();
  let mut cur = index.cursor();
  while cur.valid() {
    let (_, handle) = cur.entry()?;
    handle_li.push(handle);
    if !cur.advance() {
      break;
    }
  }
  assert!(
    handle_li.len() >= 3,
    "expected residual cut to emit at least 3 blocks, got {}",
    handle_li.len()
  );

  let mut seen_a = 0_usize;
  let mut seen_b = 0_usize;
  let mut seen_y = 0_usize;
  for handle in handle_li {
    let off = usize::try_from(handle.off)?;
    let end = off
      .checked_add(usize::try_from(handle.len)?)
      .ok_or("block range overflow")?;
    let raw_block = sst_bytes.get(off..end).ok_or("block slice out of bounds")?;
    let raw_len = u32::from_le_bytes(
      raw_block
        .get(3..7)
        .ok_or("block header shorter than raw_len field")?
        .try_into()?,
    ) as usize;
    assert!(raw_len <= DEFAULT_MAX_BLOCK_RAW_LEN);
    let block = DataBlock::decode(raw_block)?;
    let mut state = DataBlockScanState::default();
    block.start_scan(&mut state)?;
    while let Some((key, kind, val)) = block.next_from(&mut state)? {
      assert_eq!(kind, EntryKind::Put);
      match key {
        b"a" => {
          assert_eq!(val, val_a.as_slice());
          seen_a += 1;
        }
        b"b" => {
          assert_eq!(val, val_b.as_slice());
          seen_b += 1;
        }
        b"y" => {
          assert_eq!(val, val_y.as_slice());
          seen_y += 1;
        }
        other => return Err(format!("unexpected key {other:?}").into()),
      }
    }
  }
  assert_eq!((seen_a, seen_b, seen_y), (1, 1, 1));

  replayed.close().await?;
  let mut reopen_cfg = cfg;
  reopen_cfg.epoch = Epoch(3);
  let reopened: Engine =
    LsmEngine::open_with_cache(reopen_cfg, obj, MockHybridCache::default()).await?;
  assert_eq!(reopened.get(b"a").await?, Some(val_a));
  assert_eq!(reopened.get(b"b").await?, Some(val_b));
  assert_eq!(reopened.get(b"y").await?, Some(val_y));
  reopened.close().await?;
  Ok(())
}
