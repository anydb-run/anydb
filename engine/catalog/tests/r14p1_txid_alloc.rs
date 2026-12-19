//! Durable epoch-tagged per-database write transaction-id allocator tests (r14p1).

use std::error;

use anydb_base::TimeoutBudget;
use anydb_catalog::{
  AUTOID_KIND_TXID, Catalog, Error, FIRST_NORMAL_TXID, TXID_BATCH_SIZE, TXID_WATERMARK_LEN,
  TxIdAllocator, TxIdWatermark, parse_autoid_key, txid_watermark_key,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::{MockRuntime, spawn_local};
use ihash::HashSet;

type TestResult = Result<(), Box<dyn error::Error>>;

fn client(cluster: &MockCluster) -> Result<MockTiKvClient, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(MockTiKvClient::new(cluster.clone(), codec))
}

#[test]
fn watermark_codec_round_trip_and_strict_validation() -> TestResult {
  let key = txid_watermark_key(7, 42);
  let parsed = parse_autoid_key(&key).ok_or("expected parseable autoid key")?;
  assert_eq!(parsed.org_id, 7);
  assert_eq!(parsed.db_id, 42);
  assert_eq!(parsed.kind, AUTOID_KIND_TXID);
  assert_eq!(parsed.object_id, 0);
  assert_eq!(parsed.sub_id, 0);

  let wm = TxIdWatermark {
    epoch: 9,
    next_xid: 3 + TXID_BATCH_SIZE,
  };
  let encoded = wm.encode();
  assert_eq!(encoded.len(), TXID_WATERMARK_LEN);
  assert_eq!(TxIdWatermark::decode(&encoded)?, wm);

  // Reject truncated, trailing, zero epoch and reserved xid values.
  assert!(matches!(
    TxIdWatermark::decode(&encoded[..15]),
    Err(Error::CorruptValue)
  ));
  let mut trailing = encoded.to_vec();
  trailing.push(0);
  assert!(matches!(
    TxIdWatermark::decode(&trailing),
    Err(Error::CorruptValue)
  ));
  assert!(matches!(
    TxIdWatermark::decode(
      &TxIdWatermark {
        epoch: 0,
        next_xid: u64::from(FIRST_NORMAL_TXID),
      }
      .encode()
    ),
    Err(Error::CorruptValue)
  ));
  for reserved in 0..u64::from(FIRST_NORMAL_TXID) {
    assert!(matches!(
      TxIdWatermark::decode(
        &TxIdWatermark {
          epoch: 1,
          next_xid: reserved,
        }
        .encode()
      ),
      Err(Error::CorruptValue)
    ));
  }
  let past_end = TxIdWatermark {
    epoch: 1,
    next_xid: u64::from(u32::MAX) + 2,
  };
  assert!(matches!(
    TxIdWatermark::decode(&past_end.encode()),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn allocator_skips_reserved_ids_and_advances_monotonically_across_restart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let alloc_a = TxIdAllocator::new(client(&cluster)?, 1, 2);
    let first = alloc_a.alloc().await?;
    let second = alloc_a.alloc().await?;
    assert_eq!(first, FIRST_NORMAL_TXID);
    assert_eq!(second, FIRST_NORMAL_TXID + 1);
    assert!(first >= 3);
    assert_eq!(alloc_a.try_alloc_local(), Some(FIRST_NORMAL_TXID + 2));

    // Simulate a node restart by discarding the local range and reopening.
    drop(alloc_a);
    let alloc_b = TxIdAllocator::new(client(&cluster)?, 1, 2);
    let after_restart = alloc_b.alloc().await?;
    assert!(after_restart >= FIRST_NORMAL_TXID + TXID_BATCH_SIZE as u32);
    assert!(after_restart > second);
    Ok(())
  })
}

#[test]
fn concurrent_dual_allocators_reserve_disjoint_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let a = TxIdAllocator::with_batch_size(client(&cluster)?, 5, 9, 16)?;
    let b = TxIdAllocator::with_batch_size(client(&cluster)?, 5, 9, 16)?;

    let task_a = spawn_local(async move {
      let mut out = Vec::with_capacity(64);
      for _ in 0..64 {
        out.push(a.alloc().await?);
      }
      Ok::<_, Error>(out)
    });
    let task_b = spawn_local(async move {
      let mut out = Vec::with_capacity(64);
      for _ in 0..64 {
        out.push(b.alloc().await?);
      }
      Ok::<_, Error>(out)
    });

    let list_a = task_a.await??;
    let list_b = task_b.await??;
    let mut seen = HashSet::default();
    for xid in list_a.into_iter().chain(list_b) {
      assert!(xid >= FIRST_NORMAL_TXID);
      assert!(seen.insert(xid), "duplicate xid allocated: {xid}");
    }
    assert_eq!(seen.len(), 128);
    Ok(())
  })
}

#[test]
fn allocator_refuses_wraparound_near_u32_max_and_zero_batch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    assert!(matches!(
      TxIdAllocator::with_batch_size(client(&cluster)?, 1, 2, 0),
      Err(Error::InvalidTxIdBatch { batch_size: 0 })
    ));

    let near_end = TxIdWatermark {
      epoch: 4,
      next_xid: u64::from(u32::MAX) - 10,
    };
    let c = client(&cluster)?;
    let catalog = Catalog::new(c.clone())?;
    let key = txid_watermark_key(1, 2);
    catalog
      .put_raw(&key, &near_end.encode(), TimeoutBudget::empty())
      .await?;

    let alloc = TxIdAllocator::new(c, 1, 2);
    let err = alloc.alloc().await;
    assert!(matches!(err, Err(Error::TxIdExhausted { epoch: 4, .. })));

    let exact_end = TxIdWatermark {
      epoch: 5,
      next_xid: u64::from(u32::MAX) + 1,
    };
    let c2 = client(&cluster)?;
    catalog
      .put_raw(&key, &exact_end.encode(), TimeoutBudget::empty())
      .await?;
    let alloc2 = TxIdAllocator::with_batch_size(c2, 1, 2, 1)?;
    assert!(matches!(
      alloc2.alloc().await,
      Err(Error::TxIdExhausted { epoch: 5, .. })
    ));
    Ok(())
  })
}
