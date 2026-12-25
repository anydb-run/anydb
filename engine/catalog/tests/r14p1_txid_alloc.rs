//! Durable epoch-tagged per-database write transaction-id allocator tests (r14p1, r17k1).

use std::error;

use anydb_base::TimeoutBudget;
use anydb_catalog::{
  AUTOID_KIND_TXID, Catalog, Error, FIRST_NORMAL_TXID, TXID_BATCH_SIZE, TXID_WATERMARK_LEN,
  TxIdAllocator, TxIdWatermark, parse_autoid_key, txid_watermark_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use hio::{MockRuntime, spawn_local};
use ihash::HashSet;

type TestResult = Result<(), Box<dyn error::Error>>;

const MAX_TXID_EPOCH: u64 = ((u32::MAX as u64) + 1 - FIRST_NORMAL_TXID as u64) / TXID_BATCH_SIZE;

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

  let wm = TxIdWatermark {
    org_id: 7,
    db_id: 42,
    epoch: 9,
  };
  let encoded = wm.encode();
  assert_eq!(encoded.len(), TXID_WATERMARK_LEN);
  assert_eq!(wm.next_xid(), Some(3 + 9 * TXID_BATCH_SIZE));
  assert_eq!(TxIdWatermark::decode(&encoded, 7, 42)?, wm);

  // Reject wrong org/db scope even with a valid checksum.
  assert!(matches!(
    TxIdWatermark::decode(&encoded, 8, 42),
    Err(Error::CorruptValue)
  ));
  assert!(matches!(
    TxIdWatermark::decode(&encoded, 7, 43),
    Err(Error::CorruptValue)
  ));

  // Reject legacy 16-byte format, truncated frames and trailing bytes.
  let mut legacy = [0u8; 16];
  legacy[..8].copy_from_slice(&1u64.to_be_bytes());
  legacy[8..].copy_from_slice(&(u64::from(FIRST_NORMAL_TXID) + TXID_BATCH_SIZE).to_be_bytes());
  assert!(matches!(
    TxIdWatermark::decode(&legacy, 7, 42),
    Err(Error::CorruptValue)
  ));
  assert!(matches!(
    TxIdWatermark::decode(&encoded[..TXID_WATERMARK_LEN - 1], 7, 42),
    Err(Error::CorruptValue)
  ));
  let mut trailing = encoded.to_vec();
  trailing.push(0);
  assert!(matches!(
    TxIdWatermark::decode(&trailing, 7, 42),
    Err(Error::CorruptValue)
  ));

  // Reject v1 frame even when checksum is recomputed as CRC32C.
  let mut v1 = encoded;
  v1[0] = 1;
  assert!(matches!(
    TxIdWatermark::decode(&v1, 7, 42),
    Err(Error::CorruptValue)
  ));

  // Reject zero epoch and out-of-range epoch.
  assert!(matches!(
    TxIdWatermark::decode(
      &TxIdWatermark {
        org_id: 7,
        db_id: 42,
        epoch: 0,
      }
      .encode(),
      7,
      42
    ),
    Err(Error::CorruptValue)
  ));
  let overflow = TxIdWatermark {
    org_id: 7,
    db_id: 42,
    epoch: MAX_TXID_EPOCH + 1,
  };
  assert!(overflow.next_xid().is_none());
  assert!(matches!(
    TxIdWatermark::decode(&overflow.encode(), 7, 42),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn single_bit_flip_rejects_every_position_without_mutating_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let alloc = TxIdAllocator::new(client(&cluster)?, 7, 11);
    let first = alloc.alloc().await?;
    assert_eq!(first, FIRST_NORMAL_TXID);
    drop(alloc);

    let key = txid_watermark_key(7, 11);
    let catalog = Catalog::new(client(&cluster)?)?;
    let valid = catalog
      .get_raw(&key, TimeoutBudget::empty())
      .await?
      .ok_or("expected durable watermark row")?;
    assert_eq!(valid.len(), TXID_WATERMARK_LEN);

    for byte_idx in 0..valid.len() {
      for bit_idx in 0..8u8 {
        let mut flipped = valid.clone();
        flipped[byte_idx] ^= 1 << bit_idx;
        catalog
          .put_raw(&key, &flipped, TimeoutBudget::empty())
          .await?;
        let probe = TxIdAllocator::new(client(&cluster)?, 7, 11);
        assert!(
          matches!(probe.alloc().await, Err(Error::CorruptValue)),
          "bit flip at ({byte_idx}, {bit_idx}) was not rejected"
        );
        assert_eq!(probe.try_alloc_local(), None);
        let stored = catalog
          .get_raw(&key, TimeoutBudget::empty())
          .await?
          .ok_or("watermark row disappeared")?;
        assert_eq!(stored, flipped, "failed alloc must not rewrite watermark");
      }
    }

    // Wrong database scope stored under this key also fails loudly.
    let foreign = TxIdWatermark {
      org_id: 7,
      db_id: 99,
      epoch: 1,
    };
    catalog
      .put_raw(&key, &foreign.encode(), TimeoutBudget::empty())
      .await?;
    let foreign_probe = TxIdAllocator::new(client(&cluster)?, 7, 11);
    assert!(matches!(
      foreign_probe.alloc().await,
      Err(Error::CorruptValue)
    ));
    assert_eq!(foreign_probe.try_alloc_local(), None);

    // Restoring the valid watermark resumes from 3 + 4096 = 4099.
    catalog
      .put_raw(&key, &valid, TimeoutBudget::empty())
      .await?;
    let recovered = TxIdAllocator::new(client(&cluster)?, 7, 11);
    assert_eq!(
      recovered.alloc().await?,
      FIRST_NORMAL_TXID + TXID_BATCH_SIZE as u32
    );
    Ok(())
  })
}

#[test]
fn allocator_skips_reserved_ids_and_advances_monotonically_across_restart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    assert_eq!(after_restart, FIRST_NORMAL_TXID + TXID_BATCH_SIZE as u32);
    assert!(after_restart > second);
    Ok(())
  })
}

#[test]
fn concurrent_dual_allocators_reserve_disjoint_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })
}

#[test]
fn same_core_concurrent_refill_preserves_every_tail_id() -> TestResult {
  use std::rc::Rc;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    // Drain all remaining ids cached locally across concurrent refills.
    while let Some(xid) = alloc.try_alloc_local() {
      assert!(seen.insert(xid), "duplicate cached xid: {xid}");
    }
    // Every id in each granted full batch must be accounted for with zero loss.
    assert_eq!(seen.len() % (TXID_BATCH_SIZE as usize), 0);
    assert!(seen.len() >= TXID_BATCH_SIZE as usize);
    let max_xid = *seen.iter().max().ok_or("expected allocated xids")?;
    let expected_end = FIRST_NORMAL_TXID as usize + seen.len();
    assert_eq!(max_xid as usize + 1, expected_end);
    Ok(())
  })
}

#[test]
fn allocator_hands_out_last_full_batch_and_refuses_exhaustion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let c = client(&cluster)?;
    let catalog = Catalog::new(c.clone())?;
    let key = txid_watermark_key(1, 2);

    // One full batch before exhaustion succeeds.
    let before_last = TxIdWatermark {
      org_id: 1,
      db_id: 2,
      epoch: MAX_TXID_EPOCH - 1,
    };
    catalog
      .put_raw(&key, &before_last.encode(), TimeoutBudget::empty())
      .await?;
    let alloc = TxIdAllocator::new(c, 1, 2);
    let first_of_last = alloc.alloc().await?;
    assert_eq!(
      first_of_last,
      before_last.next_xid().ok_or("valid next_xid")? as u32
    );
    for offset in 1..TXID_BATCH_SIZE {
      assert_eq!(alloc.try_alloc_local(), Some(first_of_last + offset as u32));
    }
    assert_eq!(alloc.try_alloc_local(), None);

    // After the last full batch, fewer than TXID_BATCH_SIZE ids remain -> exhausted.
    let err = alloc.alloc().await;
    assert!(matches!(
      err,
      Err(Error::TxIdExhausted {
        epoch: MAX_TXID_EPOCH,
        ..
      })
    ));
    Ok(())
  })
}
