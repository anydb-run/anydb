//! Default `ShardMgr` assembly must enforce `UserKeyPrefix` across create, flush, compaction, and takeover.

pub mod common;

use std::{error::Error, time::Duration};

use anydb_kv_format::{DEFAULT_BLOCK_SIZE, EntryKind, FilterKeyDomain, SstBuilder, SstMeta, WalOp};
use anydb_kv_lsm::{DurabilityMode, LsmEngine};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::LeaseSpi;
use anydb_spi_obj::{ObjKey, ObjStore, ObjStreamStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use common::ClusterLeaseHarness;
use hio::PlatDriver;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
const SHARD: ShardId = ShardId(0);

fn mvcc_key(user_key: &[u8], ms: u64, log: u32) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ms).to_be_bytes());
  out.extend_from_slice(&(!log).to_be_bytes());
  out.push(0x01);
  out
}

fn mvcc_start(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.resize(user_key.len() + 13, 0);
  out
}

fn mvcc_end(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.resize(user_key.len() + 13, 0xFF);
  out
}

async fn assert_prefix_order<O: ObjStore + ObjStreamStore + Clone + 'static>(
  eng: &LsmEngine<O, PlatDriver>,
  expected: &[(Vec<u8>, Vec<u8>)],
) -> TestResult {
  assert_eq!(eng.key_domain(), FilterKeyDomain::UserKeyPrefix);
  for (k, v) in expected {
    assert_eq!(eng.get(k).await?.as_ref(), Some(v));
  }
  assert_eq!(eng.scan(b"", b"", false, 32).await?, expected);
  let mut rev_expected = expected.to_vec();
  rev_expected.reverse();
  assert_eq!(eng.scan(b"", b"", true, 32).await?, rev_expected);
  assert_eq!(
    eng
      .get_latest_by_prefix(b"a", &mvcc_key(b"a", 210, 0), &mvcc_end(b"a"))
      .await?,
    Some((mvcc_key(b"a", 200, 0), b"va_200".to_vec()))
  );
  assert_eq!(
    eng
      .scan(&mvcc_start(b"a"), &mvcc_end(b"a"), false, 8)
      .await?,
    expected
      .iter()
      .filter(|(k, _)| k.len() == b"a".len() + 13 && k.starts_with(b"a"))
      .cloned()
      .collect::<Vec<_>>()
  );
  Ok(())
}

#[hio::test]
async fn ur7_01_default_shard_mgr_uses_user_key_prefix_through_compaction_and_takeover()
-> TestResult {
  let obj = MemObjStore::new();
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("ur7-n1", 0, obj.clone(), 500, Duration::from_millis(250))
    .await;
  let mut c2 = h
    .make_client("ur7-n2", 1, obj.clone(), 500, Duration::from_millis(250))
    .await;

  let g1 = c1.acquire(SHARD).await?;
  let eng1 = c1.shard_mgr().engine(SHARD, h.clock_ms.get())?;
  assert_eq!(eng1.key_domain(), FilterKeyDomain::UserKeyPrefix);

  let k_a_200 = mvcc_key(b"a", 200, 0);
  let k_a_100 = mvcc_key(b"a", 100, 0);
  let k_a0_150 = mvcc_key(b"a\0", 150, 0);
  let k_a1_300 = mvcc_key(b"a\x01", 300, 0);
  eng1
    .write_batch(
      vec![
        WalOp::put(k_a1_300.clone(), b"va1_300".to_vec()),
        WalOp::put(k_a0_150.clone(), b"va0_150".to_vec()),
        WalOp::put(k_a_100.clone(), b"va_100".to_vec()),
        WalOp::put(k_a_200.clone(), b"va_200".to_vec()),
      ],
      Some(DurabilityMode::SyncWal),
    )
    .await?;

  let base = vec![
    (k_a_200.clone(), b"va_200".to_vec()),
    (k_a_100.clone(), b"va_100".to_vec()),
    (k_a0_150.clone(), b"va0_150".to_vec()),
    (k_a1_300.clone(), b"va1_300".to_vec()),
  ];
  assert_prefix_order(&eng1, &base).await?;

  // Flush and compact into L2 under default shard key domain.
  let hot = eng1.flush().await?.ok_or("missing flushed L0 sst")?;
  assert_prefix_order(&eng1, &base).await?;

  let mut builder = SstBuilder::new(DEFAULT_BLOCK_SIZE)
    .with_key_domain(eng1.key_domain())
    .with_level(2)?;
  for (k, v) in &base {
    builder.push(k, EntryKind::Put, v)?;
  }
  let built = builder.finish()?;
  let cold = SstMeta::new(
    hot.sst_id + 1,
    2,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    eng1.key_domain(),
  );
  obj
    .put(
      &ObjKey::parse(&cold.sst_obj_key(SHARD.0))?,
      &built.bytes,
      PutCond::fence("shard:0", g1.epoch),
    )
    .await?;
  eng1.publish_compaction(&[hot.sst_id], vec![cold]).await?;
  assert_prefix_order(&eng1, &base).await?;

  // Leave a newer version in WAL across lease takeover and replay on node 2.
  let k_a_250 = mvcc_key(b"a", 250, 0);
  eng1
    .write_batch(
      vec![WalOp::put(k_a_250.clone(), b"va_250".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await?;
  let _ = c2.authoritative_sync_view(SHARD).await?;
  h.clock_ms.set(h.clock_ms.get() + 2_000);
  let g2 = c2.acquire(SHARD).await?;
  assert!(g2.epoch > Epoch(g1.epoch.0));
  let eng2 = c2.shard_mgr().engine(SHARD, h.clock_ms.get())?;

  let expected_after = vec![
    (k_a_250, b"va_250".to_vec()),
    (k_a_200, b"va_200".to_vec()),
    (k_a_100, b"va_100".to_vec()),
    (k_a0_150, b"va0_150".to_vec()),
    (k_a1_300, b"va1_300".to_vec()),
  ];
  assert_prefix_order(&eng2, &expected_after).await?;

  h.shutdown().await;
  Ok(())
}
