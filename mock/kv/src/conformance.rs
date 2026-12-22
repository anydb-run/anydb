//! Trait-only async conformance checks for `anydb_spi_kv` implementations.

use std::time::{Duration, Instant};

use anydb_spi_kv::{
  CdcOp, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvStore, KvTxn, LockMode, LockWaitPolicy,
  WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::Epoch;
use hlc_clock::HlcTs;

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond {
    Ok(())
  } else {
    Err(Box::from(msg))
  }
}

fn put_item(key: &[u8], val: &[u8], cond: WriteCond) -> WriteItem {
  WriteItem {
    key: key.to_vec(),
    op: WriteOp::Put(val.to_vec()),
    cond,
  }
}

/// Verifies core [`KvStore`] CRUD, conditional writes, epoch fencing, bounded forward/reverse
/// scans, snapshot isolation, conflict detection, locking, `delete_range`, and deadline checks.
pub async fn verify_kv_store<S: KvStore>(store: &S) -> Result<(), Box<str>> {
  let base_epoch = store.epoch();
  let higher_epoch = Epoch::new(base_epoch.get().saturating_add(10));

  // Precondition checks: IfPresent missing, stale epoch, IfAbsent duplicate.
  let missing_res = store
    .write_batch(&[put_item(b"conf_kv/missing", b"v", WriteCond::IfPresent)], None)
    .await;
  check(
    matches!(missing_res, Err(KvErr::KeyNotFound)),
    "IfPresent on missing key must return KeyNotFound",
  )?;

  let stale_res = store
    .write_batch(
      &[put_item(
        b"conf_kv/stale",
        b"v",
        WriteCond::EpochAtLeast(higher_epoch),
      )],
      None,
    )
    .await;
  check(
    matches!(stale_res, Err(KvErr::StaleEpoch { .. })),
    "EpochAtLeast above store epoch must return StaleEpoch",
  )?;

  let ts1 = store
    .write_batch(
      &[
        put_item(b"conf_kv/a1", b"v1", WriteCond::IfAbsent),
        put_item(b"conf_kv/a2", b"v2", WriteCond::EpochAtLeast(base_epoch)),
        put_item(b"conf_kv/a3", b"v3", WriteCond::None),
      ],
      None,
    )
    .await
    .map_err(|e| format!("seed write_batch failed: {e}").into_boxed_str())?;

  let dup_res = store
    .write_batch(&[put_item(b"conf_kv/a1", b"dup", WriteCond::IfAbsent)], None)
    .await;
  check(
    matches!(dup_res, Err(KvErr::AlreadyExists)),
    "IfAbsent on existing key must return AlreadyExists",
  )?;

  // Point and batch reads.
  check(
    store
      .get(b"conf_kv/a1", None, None)
      .await
      .map_err(|e| format!("get failed: {e}").into_boxed_str())?
      == Some(b"v1".to_vec()),
    "get mismatch",
  )?;
  let batch = store
    .batch_get(
      &[b"conf_kv/a1", b"conf_kv/none", b"conf_kv/a3"],
      None,
      None,
    )
    .await
    .map_err(|e| format!("batch_get failed: {e}").into_boxed_str())?;
  check(
    batch == vec![Some(b"v1".to_vec()), None, Some(b"v3".to_vec())],
    "batch_get mismatch",
  )?;

  // Forward, reverse, and invalid range scans.
  let fwd = store
    .scan(&KeyRange::forward(b"conf_kv/a1", b"conf_kv/a9", 2), None, None)
    .await
    .map_err(|e| format!("forward scan failed: {e}").into_boxed_str())?;
  check(
    fwd
      == vec![
        KvPair {
          key: b"conf_kv/a1".to_vec(),
          val: b"v1".to_vec(),
        },
        KvPair {
          key: b"conf_kv/a2".to_vec(),
          val: b"v2".to_vec(),
        },
      ],
    "forward scan mismatch",
  )?;
  let rev = store
    .scan(&KeyRange::reverse(b"conf_kv/a1", b"conf_kv/a9", 2), None, None)
    .await
    .map_err(|e| format!("reverse scan failed: {e}").into_boxed_str())?;
  check(
    rev
      == vec![
        KvPair {
          key: b"conf_kv/a3".to_vec(),
          val: b"v3".to_vec(),
        },
        KvPair {
          key: b"conf_kv/a2".to_vec(),
          val: b"v2".to_vec(),
        },
      ],
    "reverse scan mismatch",
  )?;
  check(
    matches!(
      store
        .scan(&KeyRange::forward(b"z", b"a", 4), None, None)
        .await,
      Err(KvErr::InvalidRange)
    ),
    "invalid scan range must return InvalidRange",
  )?;

  // Snapshot isolation, read-your-own-writes, and write-write conflict.
  let mut tx_old = store
    .begin(None)
    .await
    .map_err(|e| format!("begin tx_old failed: {e}").into_boxed_str())?;
  let mut tx_new = store
    .begin(None)
    .await
    .map_err(|e| format!("begin tx_new failed: {e}").into_boxed_str())?;
  tx_new
    .put(b"conf_kv/a1".to_vec(), b"v1-new".to_vec())
    .map_err(|e| format!("tx_new put failed: {e}").into_boxed_str())?;
  tx_new
    .commit(None)
    .await
    .map_err(|e| format!("tx_new commit failed: {e}").into_boxed_str())?;

  check(
    tx_old
      .get(b"conf_kv/a1", None)
      .await
      .map_err(|e| format!("tx_old get failed: {e}").into_boxed_str())?
      == Some(b"v1".to_vec()),
    "snapshot isolation violated",
  )?;
  tx_old
    .put(b"conf_kv/a4".to_vec(), b"v4".to_vec())
    .map_err(|e| format!("tx_old put own failed: {e}").into_boxed_str())?;
  check(
    tx_old
      .get(b"conf_kv/a4", None)
      .await
      .map_err(|e| format!("tx_old read own failed: {e}").into_boxed_str())?
      == Some(b"v4".to_vec()),
    "read-your-own-writes violated",
  )?;
  tx_old
    .put(b"conf_kv/a1".to_vec(), b"v1-stale".to_vec())
    .map_err(|e| format!("tx_old conflict put failed: {e}").into_boxed_str())?;
  check(
    matches!(tx_old.commit(None).await, Err(KvErr::Conflict)),
    "conflicting commit must return Conflict",
  )?;

  // Historical snapshot read at ts1 sees original value.
  check(
    store
      .get(b"conf_kv/a1", Some(ts1), None)
      .await
      .map_err(|e| format!("historical get failed: {e}").into_boxed_str())?
      == Some(b"v1".to_vec()),
    "historical read at ts1 mismatch",
  )?;

  // Shared/exclusive lock coexistence and release.
  let mut tx_l1 = store
    .begin(None)
    .await
    .map_err(|e| format!("begin tx_l1 failed: {e}").into_boxed_str())?;
  let mut tx_l2 = store
    .begin(None)
    .await
    .map_err(|e| format!("begin tx_l2 failed: {e}").into_boxed_str())?;
  tx_l1
    .lock_keys(&[b"conf_kv/a2"], LockMode::Shared, LockWaitPolicy::NoWait, None)
    .await
    .map_err(|e| format!("tx_l1 shared lock failed: {e}").into_boxed_str())?;
  tx_l2
    .lock_keys(&[b"conf_kv/a2"], LockMode::Shared, LockWaitPolicy::NoWait, None)
    .await
    .map_err(|e| format!("tx_l2 shared lock failed: {e}").into_boxed_str())?;
  check(
    matches!(
      tx_l1
        .lock_keys(
          &[b"conf_kv/a2"],
          LockMode::Exclusive,
          LockWaitPolicy::NoWait,
          None
        )
        .await,
      Err(KvErr::KeyLocked)
    ),
    "exclusive lock must conflict with peer shared lock",
  )?;
  tx_l2
    .unlock_keys(&[b"conf_kv/a2"])
    .await
    .map_err(|e| format!("tx_l2 unlock failed: {e}").into_boxed_str())?;
  tx_l1
    .rollback()
    .await
    .map_err(|e| format!("tx_l1 rollback failed: {e}").into_boxed_str())?;
  tx_l2
    .rollback()
    .await
    .map_err(|e| format!("tx_l2 rollback failed: {e}").into_boxed_str())?;

  // Expired deadline fails with LockTimeout.
  if let Some(expired) = Instant::now().checked_sub(Duration::from_secs(1)) {
    check(
      matches!(
        store.get(b"conf_kv/a1", None, Some(expired)).await,
        Err(KvErr::LockTimeout)
      ),
      "expired deadline must return LockTimeout",
    )?;
  }

  // Range delete removes seeded keys and is idempotent.
  let removed = store
    .delete_range(b"conf_kv/", b"conf_kw", None)
    .await
    .map_err(|e| format!("delete_range failed: {e}").into_boxed_str())?;
  check(removed == 3, "delete_range removed count mismatch")?;
  let removed_again = store
    .delete_range(b"conf_kv/", b"conf_kw", None)
    .await
    .map_err(|e| format!("repeat delete_range failed: {e}").into_boxed_str())?;
  check(removed_again == 0, "second delete_range must remove 0 keys")?;
  Ok(())
}

/// Verifies [`KvStore::scan_into`] reuses a warmed [`KvBatch`] without growing capacities.
pub async fn verify_kv_scan_into_reuse<S: KvStore>(store: &S) -> Result<(), Box<str>> {
  let item_li: Vec<WriteItem> = (0..16_u8)
    .map(|i| WriteItem {
      key: format!("conf_scan/{i:02}").into_bytes(),
      op: WriteOp::Put(format!("val/{i:02}").into_bytes()),
      cond: WriteCond::None,
    })
    .collect();
  store
    .write_batch(&item_li, None)
    .await
    .map_err(|e| format!("seed scan_into batch failed: {e}").into_boxed_str())?;

  let mut batch = KvBatch::new();
  let range = KeyRange::forward(b"conf_scan/".to_vec(), b"conf_scan0".to_vec(), 8);
  let hit = store
    .scan_into(&range, None, &mut batch, None)
    .await
    .map_err(|e| format!("warmup scan_into failed: {e}").into_boxed_str())?;
  check(hit, "warmup scan_into must report hit_limit == true")?;
  check(batch.len() == 8, "warmup scan_into must return 8 entries")?;
  let cap_arena = batch.arena_capacity();
  let cap_entry = batch.entry_capacity();

  for _ in 0..8 {
    batch.clear();
    let hit_again = store
      .scan_into(&range, None, &mut batch, None)
      .await
      .map_err(|e| format!("repeat scan_into failed: {e}").into_boxed_str())?;
    check(hit_again, "repeat scan_into must report hit_limit == true")?;
    check(batch.len() == 8, "repeat scan_into length mismatch")?;
    check(
      batch.arena_capacity() == cap_arena,
      "KvBatch arena capacity grew during reuse",
    )?;
    check(
      batch.entry_capacity() == cap_entry,
      "KvBatch entry capacity grew during reuse",
    )?;
  }

  let first = batch.iter().next();
  check(
    first == Some((b"conf_scan/00".as_slice(), b"val/00".as_slice())),
    "first scan_into pair mismatch",
  )?;

  let _ = store.delete_range(b"conf_scan/", b"conf_scan0", None).await;
  Ok(())
}

/// Verifies [`CdcSource::poll_cdc`] respects `limit == 0`, upper limit bounds,
/// and non-decreasing commit timestamp ordering.
pub async fn verify_cdc_source<S: CdcSource>(source: &S) -> Result<(), Box<str>> {
  let empty = source
    .poll_cdc(HlcTs::ZERO, 0, None)
    .await
    .map_err(|e| format!("poll_cdc(0) failed: {e}").into_boxed_str())?;
  check(empty.is_empty(), "poll_cdc with limit 0 must be empty")?;

  let ev_li = source
    .poll_cdc(HlcTs::ZERO, 16, None)
    .await
    .map_err(|e| format!("poll_cdc(16) failed: {e}").into_boxed_str())?;
  check(ev_li.len() <= 16, "poll_cdc exceeded limit")?;
  for pair in ev_li.windows(2) {
    check(
      pair[0].commit_ts <= pair[1].commit_ts,
      "poll_cdc events must be ordered non-decreasing by commit_ts",
    )?;
  }
  Ok(())
}

/// Verifies [`CdcSource`] emits ordered put and delete tombstone events for mutations
/// committed on a [`KvStore`].
pub async fn verify_cdc_source_with_writes<S: KvStore + CdcSource>(
  store: &S,
) -> Result<(), Box<str>> {
  verify_cdc_source(store).await?;

  let baseline = store
    .poll_cdc(HlcTs::ZERO, usize::MAX, None)
    .await
    .map_err(|e| format!("baseline poll_cdc failed: {e}").into_boxed_str())?;
  let after_ts = baseline.last().map_or(HlcTs::ZERO, |ev| ev.commit_ts);

  let put_ts = store
    .write_batch(
      &[put_item(b"conf_cdc/k1", b"v1", WriteCond::None)],
      None,
    )
    .await
    .map_err(|e| format!("cdc put failed: {e}").into_boxed_str())?;
  let mut tx = store
    .begin(None)
    .await
    .map_err(|e| format!("cdc begin failed: {e}").into_boxed_str())?;
  tx.delete(b"conf_cdc/k1".to_vec())
    .map_err(|e| format!("cdc delete stage failed: {e}").into_boxed_str())?;
  let del_res = tx
    .commit(None)
    .await
    .map_err(|e| format!("cdc delete commit failed: {e}").into_boxed_str())?;

  let ev_li = store
    .poll_cdc(after_ts, 10, None)
    .await
    .map_err(|e| format!("poll_cdc after writes failed: {e}").into_boxed_str())?;
  check(ev_li.len() >= 2, "expected put and delete CDC events")?;
  check(
    ev_li[0].commit_ts == put_ts && ev_li[0].op == CdcOp::Put && ev_li[0].key == b"conf_cdc/k1",
    "first CDC event must match put",
  )?;
  check(
    ev_li[1].commit_ts == del_res.commit_ts
      && ev_li[1].op == CdcOp::Delete
      && ev_li[1].key == b"conf_cdc/k1"
      && ev_li[1].val.is_none(),
    "second CDC event must match delete tombstone",
  )?;
  Ok(())
}
