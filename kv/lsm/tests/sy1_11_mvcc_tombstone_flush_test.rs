//! Regression tests for SY1_11 MVCC `0x00`/`0x02` logical tombstone accounting during L0 flush.

use core::error::Error;

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type Engine = LsmEngine<MemObjStore, PlatDriver, MockHybridCache>;
type TestResult = Result<(), Box<dyn Error>>;

fn encode_mvcc_key(user_key: &[u8], ms: u64, logical: u32) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ms).to_be_bytes());
  out.extend_from_slice(&(!logical).to_be_bytes());
  out.push(0x01);
  out
}

fn encode_intent_key(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.resize(user_key.len() + 13, 0);
  out
}

fn encode_txn_key(ms: u64, logical: u32, txn_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(23);
  out.extend_from_slice(&[0x00, 0x02]);
  out.extend_from_slice(&ms.to_be_bytes());
  out.extend_from_slice(&logical.to_be_bytes());
  out.extend_from_slice(&txn_id.to_be_bytes());
  out.push(0x02);
  out
}

fn encode_mvcc_put(val: &[u8], src: u8) -> Vec<u8> {
  let mut out = Vec::with_capacity(val.len() + 2);
  out.extend_from_slice(val);
  if src == 0 {
    out.push(0x01);
  } else {
    out.push(src);
    out.push(0x03);
  }
  out
}

#[hio::test]
async fn mvcc_flush_counts_0x00_and_0x02_tombstones_without_miscounting_live_or_meta() -> TestResult
{
  let obj = MemObjStore::new();
  let engine =
    Engine::open_with_cache(LsmCfg::mvcc(111, Epoch(1)), obj, MockHybridCache::default()).await?;

  // 2 unsourced live MVCC puts (0x01) + 2 sourced live MVCC puts (0x03).
  engine
    .put(
      encode_mvcc_key(b"live_a", 500, 1),
      encode_mvcc_put(b"va", 0),
    )
    .await?;
  engine
    .put(
      encode_mvcc_key(b"live_b", 500, 1),
      encode_mvcc_put(b"vb", 0),
    )
    .await?;
  engine
    .put(
      encode_mvcc_key(b"live_src_a", 500, 1),
      encode_mvcc_put(b"vc", 5),
    )
    .await?;
  engine
    .put(
      encode_mvcc_key(b"live_src_b", 500, 1),
      encode_mvcc_put(b"vd", 9),
    )
    .await?;

  // 3 unsourced MVCC 0x00 tombstones + 2 sourced MVCC 0x02 tombstones.
  for name in [b"del_0".as_slice(), b"del_1", b"del_2"] {
    engine
      .put(encode_mvcc_key(name, 500, 1), vec![0x00])
      .await?;
  }
  engine
    .put(encode_mvcc_key(b"del_src_a", 500, 1), vec![0x07, 0x02])
    .await?;
  engine
    .put(encode_mvcc_key(b"del_src_b", 500, 1), vec![0x11, 0x02])
    .await?;

  // 2PC intent/txn metadata Puts whose payloads resemble 0x00/0x02 must NOT count as tombstones.
  engine
    .put(encode_intent_key(b"intent_meta"), vec![0x00])
    .await?;
  engine
    .put(encode_txn_key(500, 1, 42), vec![0x03, 0x02])
    .await?;

  // 1 physical EntryKind::Delete on an intent key must still be counted.
  engine.delete(encode_intent_key(b"intent_del")).await?;

  let meta = engine.flush().await?.ok_or("expected flushed L0 SST")?;
  assert_eq!(meta.entry_cnt, 12);
  assert_eq!(meta.tombstone_cnt, 6);
  Ok(())
}

#[hio::test]
async fn full_key_flush_does_not_miscount_0x00_or_0x02_values_as_tombstones() -> TestResult {
  let obj = MemObjStore::new();
  let engine =
    Engine::open_with_cache(LsmCfg::new(112, Epoch(1)), obj, MockHybridCache::default()).await?;

  engine
    .put(encode_mvcc_key(b"raw_a", 500, 1), vec![0x00])
    .await?;
  engine
    .put(encode_mvcc_key(b"raw_b", 500, 1), vec![0x07, 0x02])
    .await?;
  engine.delete(b"raw_del".to_vec()).await?;

  let meta = engine.flush().await?.ok_or("expected flushed L0 SST")?;
  assert_eq!(meta.entry_cnt, 3);
  assert_eq!(meta.tombstone_cnt, 1);
  Ok(())
}

#[hio::test]
async fn multi_sst_split_flush_accounts_mvcc_tombstones_per_sst() -> TestResult {
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::mvcc(113, Epoch(1));
  cfg.block_size_byte = 4 * 1024;
  cfg.sst_max_bytes = 8 * 1024;
  cfg.memtable_max_byte = 1024;
  cfg.l0_compression = Some(anydb_kv_format::CodecKind::Raw);
  let engine = Engine::open_with_cache(cfg, obj, MockHybridCache::default()).await?;

  let mut batch = Vec::new();
  for idx in 0..40_u32 {
    let key = encode_mvcc_key(format!("k-{idx:04}").as_bytes(), 800, 0);
    let val = if idx % 2 == 0 {
      vec![0x00]
    } else if idx % 3 == 0 {
      vec![0x04, 0x02]
    } else {
      encode_mvcc_put(&[b'x'; 1024], 0)
    };
    batch.push(WalOp::put(key, val));
  }
  engine.write_batch(batch, None).await?;
  assert!(engine.flush().await?.is_some());

  let snap = engine.manifest_snapshot();
  assert!(snap.sst_li.len() >= 2, "expected split L0 SSTs");
  let total_entries: u64 = snap.sst_li.iter().map(|s| s.entry_cnt).sum();
  let total_tombstones: u64 = snap.sst_li.iter().map(|s| s.tombstone_cnt).sum();
  assert_eq!(total_entries, 40);
  // 20 even (0x00) + 7 odd multiples of 3 (3,9,15,21,27,33,39) = 27 tombstones.
  assert_eq!(total_tombstones, 27);
  Ok(())
}
