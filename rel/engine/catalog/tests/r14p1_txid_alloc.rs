//! Durable epoch-tagged per-database 64-bit write transaction-id allocator tests (r14p1, df1_32).

use std::error;

use anydb_base::TimeoutBudget;
use anydb_catalog::{
  AUTOID_KIND_TXID, Catalog, Error, FIRST_NORMAL_TXID, TXID_BATCH_SIZE, TxIdAllocator,
  TxIdWatermark, parse_autoid_key, txid_watermark_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use hio::{MockRuntime, spawn_local};
use ihash::HashSet;

type TestResult = Result<(), Box<dyn error::Error>>;

const BEYOND_32BIT_EPOCH: u64 = ((u32::MAX as u64) + 1) / TXID_BATCH_SIZE;

fn client(cluster: &MockKvCluster) -> Result<ScopedMemKvStore, Box<dyn error::Error>> {
  Ok(cluster.scoped_by_name("anydb")?)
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

  let wm = TxIdWatermark { epoch: 9 };
  let encoded = wm.encode();
  assert!(!encoded.is_empty());
  assert_eq!(wm.next_xid(), Some(3 + 9 * TXID_BATCH_SIZE));
  assert_eq!(TxIdWatermark::decode(&encoded)?, wm);

  // Reject empty payloads, truncated multi-byte frames, and trailing bytes.
  assert!(matches!(
    TxIdWatermark::decode(&[]),
    Err(Error::CorruptValue)
  ));
  let wide = TxIdWatermark {
    epoch: 0x1_0000_0000,
  }
  .encode();
  assert!(wide.len() > 1);
  assert!(matches!(
    TxIdWatermark::decode(&wide[..wide.len() - 1]),
    Err(Error::CorruptValue)
  ));
  let mut trailing = encoded.clone();
  trailing.push(0);
  assert!(matches!(
    TxIdWatermark::decode(&trailing),
    Err(Error::CorruptValue)
  ));

  // Reject zero epoch and u64 multiplication overflow.
  assert!(matches!(
    TxIdWatermark::decode(&TxIdWatermark { epoch: 0 }.encode()),
    Err(Error::CorruptValue)
  ));
  let overflow = TxIdWatermark {
    epoch: (u64::MAX / TXID_BATCH_SIZE) + 1,
  };
  assert!(overflow.next_xid().is_none());
  assert!(matches!(
    TxIdWatermark::decode(&overflow.encode()),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn allocator_skips_reserved_ids_and_advances_monotonically_across_restart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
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
    assert_eq!(after_restart, FIRST_NORMAL_TXID + TXID_BATCH_SIZE);
    assert!(after_restart > second);
    Ok(())
  }))
}

#[test]
fn concurrent_dual_allocators_reserve_disjoint_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let a = TxIdAllocator::new(client(&cluster)?, 5, 9);
    let b = TxIdAllocator::new(client(&cluster)?, 5, 9);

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
  }))
}

#[test]
fn same_core_concurrent_refill_preserves_every_tail_id() -> TestResult {
  use std::rc::Rc;

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let alloc = Rc::new(TxIdAllocator::new(client(&cluster)?, 3, 4));
    let mut task_li = Vec::with_capacity(4);
    for _ in 0..4 {
      let shared = Rc::clone(&alloc);
      task_li.push(spawn_local(async move { shared.alloc().await }));
    }
    let mut seen = HashSet::default();
    for task in task_li {
      let xid = task.await??;
      assert!(seen.insert(xid), "duplicate leader xid: {xid}");
    }
    while let Some(xid) = alloc.try_alloc_local() {
      assert!(seen.insert(xid), "duplicate cached xid: {xid}");
    }
    assert_eq!(seen.len() % (TXID_BATCH_SIZE as usize), 0);
    assert!(seen.len() >= TXID_BATCH_SIZE as usize);
    let max_xid = *seen.iter().max().ok_or("expected allocated xids")?;
    let expected_end = FIRST_NORMAL_TXID + seen.len() as u64;
    assert_eq!(max_xid + 1, expected_end);
    Ok(())
  }))
}

#[test]
fn allocator_crosses_32bit_boundary_without_exhaustion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let c = client(&cluster)?;
    let catalog = Catalog::new(c.clone())?;
    let key = txid_watermark_key(1, 2);

    // Start in the batch straddling `u32::MAX` (`epoch * 4096 + 3 <= u32::MAX < end`).
    let wm = TxIdWatermark {
      epoch: BEYOND_32BIT_EPOCH - 1,
    };
    catalog
      .put_raw(&key, &wm.encode(), TimeoutBudget::empty())
      .await?;
    let alloc = TxIdAllocator::new(c, 1, 2);
    let first = alloc.alloc().await?;
    let start_expected = wm.next_xid().ok_or("valid pre-32bit xid")?;
    assert_eq!(first, start_expected);
    assert!(first <= u64::from(u32::MAX));

    // Step across `u32::MAX` -> `u32::MAX + 1` locally, then spill to the next KV batch.
    let mut prev = first;
    while let Some(next) = alloc.try_alloc_local() {
      assert_eq!(next, prev + 1);
      prev = next;
    }
    assert!(prev > u64::from(u32::MAX));
    let spilled = alloc.alloc().await?;
    assert_eq!(spilled, prev + 1);

    // Reopening from persisted watermark continues strictly above `spilled`.
    drop(alloc);
    let reopened = TxIdAllocator::new(client(&cluster)?, 1, 2);
    let after_reopen = reopened.alloc().await?;
    assert_eq!(after_reopen, start_expected + 2 * TXID_BATCH_SIZE);
    assert!(after_reopen > spilled);
    Ok(())
  }))
}

#[test]
fn allocator_rejects_u64_overflow_without_corrupting_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let c = client(&cluster)?;
    let catalog = Catalog::new(c.clone())?;
    let key = txid_watermark_key(8, 9);

    let max_epoch = u64::MAX / TXID_BATCH_SIZE;
    let wm = TxIdWatermark { epoch: max_epoch };
    assert!(wm.next_xid().is_some());
    let encoded = wm.encode();
    catalog
      .put_raw(&key, &encoded, TimeoutBudget::empty())
      .await?;

    let alloc = TxIdAllocator::new(c.clone(), 8, 9);
    let err = alloc.alloc().await.expect_err("must reject u64 overflow");
    assert!(matches!(
      err,
      Error::Wire(anydb_base::Error::LimitExceeded(_))
    ));
    assert_eq!(
      catalog.get_raw(&key, TimeoutBudget::empty()).await?,
      Some(encoded)
    );
    Ok(())
  }))
}
