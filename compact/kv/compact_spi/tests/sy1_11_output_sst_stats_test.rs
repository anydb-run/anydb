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

type TestResult = Result<(), Box<dyn Error>>;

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
    obj.put(&key10, &raw, PutCond::unconditional()).await?;
    assert!(matches!(
      store.load_output_sst_stats(SstId(10)).await,
      Err(CompactErr::CorruptFormat)
    ));

    // Copy SST 10's valid payload under SST 11's key: header sst_id mismatch must reject.
    store.save_output_sst_stats(SstId(10), 50, 12, 10).await?;
    let valid10 = obj.get(&key10).await?.data;
    let key11 = store.output_sst_stats_key(SstId(11))?;
    obj.put(&key11, &valid10, PutCond::unconditional()).await?;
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
