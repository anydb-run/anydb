//! Regression tests for SY1_11 + FD2_31 output SST tombstone stats embedded in `head.acmp`
//! without `.aost` out_meta small objects.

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
use anydb_spi_obj::{ListPageReq, ObjStore};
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
fn output_sst_stats_roundtrip_validation_fencing_and_no_aost_objects() -> TestResult {
  block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let mut store = CompactionsStore::new(obj.clone(), "sy1-11-stats");

    // Missing stats cleanly returns None.
    assert_eq!(store.load_output_sst_stats(SstId(10)).await?, None);

    // Invalid counts and zero SST ID must be rejected before writing.
    assert!(matches!(
      store.save_output_sst_stats(SstId(0), 5, 0, 0).await,
      Err(CompactErr::InvalidInput(_))
    ));
    assert!(matches!(
      store.save_output_sst_stats(SstId(10), 5, 6, 0).await,
      Err(CompactErr::InvalidInput(_))
    ));
    assert!(matches!(
      store.save_output_sst_stats(SstId(10), 5, 3, 4).await,
      Err(CompactErr::InvalidInput(_))
    ));

    // Persist physical + MVCC 0x00/0x02 counts and roundtrip via head.acmp.
    store.save_output_sst_stats(SstId(10), 100, 42, 37).await?;
    assert_eq!(
      store.load_output_sst_stats(SstId(10)).await?,
      Some((100, 42, 37))
    );

    // Overwrite existing stats entry cleanly.
    store.save_output_sst_stats(SstId(10), 50, 12, 10).await?;
    assert_eq!(
      store.load_output_sst_stats(SstId(10)).await?,
      Some((50, 12, 10))
    );

    // Sweep retains specified IDs and removes stale IDs across > 256 entries.
    let mut retain = vec![SstId(10), SstId(299)];
    for id in 20..=300_u64 {
      store.save_output_sst_stats(SstId(id), 10, 4, 4).await?;
    }
    let swept = store.sweep_output_sst_stats(&retain).await?;
    // Deleted: 20..=298 (279) + 300 (1) = 280.
    assert_eq!(swept, 280);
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

    // Verify zero `.aost` out_meta objects were written to object storage.
    let page = obj
      .list_page(&ListPageReq::prefix("compactions/sy1-11-stats/", 512))
      .await?;
    assert!(
      page.item_li.iter().all(
        |item| !item.key.as_str().contains("out_meta") && !item.key.as_str().ends_with(".aost")
      ),
      "unexpected .aost out_meta object persisted: {:?}",
      page
        .item_li
        .iter()
        .map(|i| i.key.as_str())
        .collect::<Vec<_>>()
    );
    Ok(())
  }))
}
