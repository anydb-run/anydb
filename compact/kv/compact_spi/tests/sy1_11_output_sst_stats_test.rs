//! Regression tests for SY1_11 output SST tombstone stats codec and store operations.

use core::error::Error;
use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  thread::yield_now,
};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, SstId};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::Epoch;
use crc32c_simd::Crc32cHasher;
use icode::Encode;

type TestResult = Result<(), Box<dyn Error>>;

const AOST_MAGIC: [u8; 4] = *b"AOST";
const AOST_VER: u16 = 1;

fn wrap_aost_frame(sst_id: SstId, body: &[u8]) -> Vec<u8> {
  let mut prefix = Vec::with_capacity(14);
  prefix.extend_from_slice(&AOST_MAGIC);
  prefix.extend_from_slice(&AOST_VER.to_le_bytes());
  prefix.extend_from_slice(&sst_id.0.to_le_bytes());
  let mut hasher = Crc32cHasher::new();
  hasher.update(&prefix);
  hasher.update(body);
  let crc = hasher.finalize();
  let mut out = Vec::with_capacity(18 + body.len());
  out.extend_from_slice(&prefix);
  out.extend_from_slice(&crc.to_le_bytes());
  out.extend_from_slice(body);
  out
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  loop {
    match pinned.as_mut().poll(&mut cx) {
      Poll::Ready(v) => return v,
      Poll::Pending => yield_now(),
    }
  }
}

#[test]
fn output_sst_stats_roundtrip_validation_and_fencing() -> TestResult {
  block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let mut store = CompactionsStore::new(obj.clone(), "sy1-11-stats");

    // Missing stats cleanly returns None.
    assert_eq!(store.load_output_sst_stats(SstId(10)).await?, None);

    // Invalid counts must be rejected before writing.
    assert!(matches!(
      store.save_output_sst_stats(SstId(10), 5, 6, 0).await,
      Err(CompactErr::InvalidInput(_))
    ));
    assert!(matches!(
      store.save_output_sst_stats(SstId(10), 5, 3, 4).await,
      Err(CompactErr::InvalidInput(_))
    ));

    // Persist physical + MVCC 0x00/0x02 counts and roundtrip.
    store.save_output_sst_stats(SstId(10), 100, 42, 37).await?;
    assert_eq!(
      store.load_output_sst_stats(SstId(10)).await?,
      Some((100, 42, 37))
    );

    // Tampered payload bytes or mismatched SST ID must fail with CorruptFormat.
    let key10 = store.output_sst_stats_key(SstId(10))?;
    let mut raw = obj.get(&key10).await?.data;
    let last_idx = raw.len().saturating_sub(1);
    raw[last_idx] ^= 0x01;
    obj.put(&key10, &raw, PutCond::overwrite()).await?;
    assert!(matches!(
      store.load_output_sst_stats(SstId(10)).await,
      Err(CompactErr::CorruptFormat)
    ));

    // Copy SST 10's valid payload under SST 11's key: header sst_id mismatch must reject.
    store.save_output_sst_stats(SstId(10), 50, 12, 10).await?;
    let valid10 = obj.get(&key10).await?.data;
    let key11 = store.output_sst_stats_key(SstId(11))?;
    obj.put(&key11, &valid10, PutCond::overwrite()).await?;
    assert!(matches!(
      store.load_output_sst_stats(SstId(11)).await,
      Err(CompactErr::CorruptFormat)
    ));

    // Sweep retains specified IDs and removes stale IDs across > 256 entries.
    let mut retain = vec![SstId(10), SstId(299)];
    for id in 20..=300_u64 {
      store.save_output_sst_stats(SstId(id), 10, 4, 4).await?;
    }
    let swept = store.sweep_output_sst_stats(&retain).await?;
    // Deleted: SST 11 (from earlier copy) + 20..=298 (279) + 300 (1) = 281.
    assert_eq!(swept, 281);
    assert_eq!(
      store.load_output_sst_stats(SstId(10)).await?,
      Some((50, 12, 10))
    );
    assert_eq!(
      store.load_output_sst_stats(SstId(299)).await?,
      Some((10, 4, 4))
    );
    assert_eq!(store.load_output_sst_stats(SstId(20)).await?, None);

    retain.clear();
    assert!(store.delete_output_sst_stats(SstId(10)).await?);
    assert!(!store.delete_output_sst_stats(SstId(10)).await?);
    assert_eq!(store.sweep_output_sst_stats(&retain).await?, 1);

    // Epoch fencing blocks stale writer.
    let stale_store = store.clone();
    store.advance_epoch(Epoch(2)).await?;
    assert!(matches!(
      stale_store
        .save_output_sst_stats(SstId(301), 10, 2, 2)
        .await,
      Err(CompactErr::StaleEpoch { .. })
    ));
    store.save_output_sst_stats(SstId(301), 10, 2, 2).await?;
    assert_eq!(
      store.load_output_sst_stats(SstId(301)).await?,
      Some((10, 2, 2))
    );
    Ok(())
  }))
}

#[test]
fn gv7_70_rejects_aost_missing_tail_field_and_extra_trailing_bytes() -> TestResult {
  #[derive(Encode)]
  struct OutputSstStatsMissingMvcc {
    entry_cnt: u64,
    tombstone_cnt: u64,
  }

  #[derive(Encode)]
  struct OutputSstStatsFull {
    entry_cnt: u64,
    tombstone_cnt: u64,
    mvcc_tombstone_cnt: u64,
  }

  block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj.clone(), "sy1-11-gv7-70");

    // Valid CRC frame whose icode payload omits the trailing mvcc_tombstone_cnt field.
    let sst_missing = SstId(401);
    let key_missing = store.output_sst_stats_key(sst_missing)?;
    let body_missing = icode::encode(&OutputSstStatsMissingMvcc {
      entry_cnt: 100,
      tombstone_cnt: 42,
    });
    let frame_missing = wrap_aost_frame(sst_missing, &body_missing);
    obj
      .put(&key_missing, &frame_missing, PutCond::overwrite())
      .await?;
    assert!(matches!(
      store.load_output_sst_stats(sst_missing).await,
      Err(CompactErr::CorruptFormat)
    ));

    // Valid CRC frame whose icode payload carries extra trailing bytes past OutputSstStatsWire.
    let sst_extra = SstId(402);
    let key_extra = store.output_sst_stats_key(sst_extra)?;
    let mut body_extra = icode::encode(&OutputSstStatsFull {
      entry_cnt: 100,
      tombstone_cnt: 42,
      mvcc_tombstone_cnt: 37,
    });
    body_extra.extend_from_slice(&[0x00, 0x01]);
    let frame_extra = wrap_aost_frame(sst_extra, &body_extra);
    obj
      .put(&key_extra, &frame_extra, PutCond::overwrite())
      .await?;
    assert!(matches!(
      store.load_output_sst_stats(sst_extra).await,
      Err(CompactErr::CorruptFormat)
    ));

    Ok(())
  }))
}
