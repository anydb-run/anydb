//! Trait-only async conformance checks for `anydb_spi_kv` implementations.

use anydb_spi_kv::{
  CdcCursor, CdcOp, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ScanStop, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond { Ok(()) } else { Err(Box::from(msg)) }
}

fn put_item(key: &[u8], val: &[u8], cond: WriteCond) -> WriteItem {
  WriteItem {
    key: key.to_vec(),
    op: WriteOp::Put(val.to_vec()),
    cond,
  }
}

fn collect_fences<S: KvStore>(store: &S, key_li: &[&[u8]]) -> Result<Vec<ShardFence>, Box<str>> {
  let mut fence_li: Vec<ShardFence> = Vec::new();
  for key in key_li {
    let fence = store
      .shard_fence(key)
      .map_err(|e| format!("shard_fence failed: {e}").into_boxed_str())?;
    if !fence_li
      .iter()
      .any(|existing| existing.shard == fence.shard)
    {
      fence_li.push(fence);
    }
  }
  Ok(fence_li)
}

/// Verifies core [`KvStore`] CRUD, conditional writes, exact shard fencing, bounded
/// forward/reverse scans, snapshot isolation across `delete_range`, conflict detection,
/// locking, duplicate write condition preservation, empty-key rejection, and deadline checks.
pub async fn verify_kv_store<S: KvStore>(store: &S) -> Result<(), Box<str>> {
  let fence = store
    .shard_fence(b"conf_kv/stale")
    .map_err(|e| format!("shard_fence failed: {e}").into_boxed_str())?;
  let stale_epoch = Epoch::new(fence.epoch.get().saturating_sub(1));
  let future_epoch = Epoch::new(fence.epoch.get().saturating_add(10));
  let wrong_owner = NodeId::new(fence.owner.get().saturating_add(1));

  // Precondition checks: IfPresent missing, exact shard fence matching, IfAbsent duplicate.
  let missing_fence = collect_fences(store, &[b"conf_kv/missing"])?;
  let empty_fence_res = store
    .write_batch(
      &[],
      &[put_item(b"conf_kv/missing", b"v", WriteCond::None)],
      None,
    )
    .await;
  check(
    matches!(empty_fence_res, Err(KvErr::StaleEpoch { .. })),
    "write_batch with empty fences must return StaleEpoch",
  )?;

  let missing_res = store
    .write_batch(
      &missing_fence,
      &[put_item(b"conf_kv/missing", b"v", WriteCond::IfPresent)],
      None,
    )
    .await;
  check(
    matches!(missing_res, Err(KvErr::KeyNotFound)),
    "IfPresent on missing key must return KeyNotFound",
  )?;

  let stale_fence = ShardFence::new(fence.shard, fence.owner, stale_epoch);
  let stale_res = store
    .write_batch(
      &[stale_fence],
      &[put_item(b"conf_kv/stale", b"v", WriteCond::None)],
      None,
    )
    .await;
  check(
    stale_res
      == Err(KvErr::StaleEpoch {
        expected: fence.epoch,
        actual: stale_epoch,
      }),
    "stale shard fence must return StaleEpoch with expected=authoritative, actual=caller",
  )?;

  let future_fence = ShardFence::new(fence.shard, fence.owner, future_epoch);
  let future_res = store
    .write_batch(
      &[future_fence],
      &[put_item(b"conf_kv/stale", b"v", WriteCond::None)],
      None,
    )
    .await;
  check(
    future_res
      == Err(KvErr::StaleEpoch {
        expected: fence.epoch,
        actual: future_epoch,
      }),
    "future shard fence must also be rejected under exact epoch match",
  )?;

  let wrong_owner_fence = ShardFence::new(fence.shard, wrong_owner, fence.epoch);
  let owner_res = store
    .write_batch(
      &[wrong_owner_fence],
      &[put_item(b"conf_kv/stale", b"v", WriteCond::None)],
      None,
    )
    .await;
  check(
    owner_res
      == Err(KvErr::NotOwner {
        expected: fence.owner,
        actual: wrong_owner,
      }),
    "wrong lease owner must return NotOwner",
  )?;

  let seed_fences = collect_fences(store, &[b"conf_kv/a1", b"conf_kv/a2", b"conf_kv/a3"])?;
  let ts1 = store
    .write_batch(
      &seed_fences,
      &[
        put_item(b"conf_kv/a1", b"v1", WriteCond::IfAbsent),
        put_item(b"conf_kv/a2", b"v2", WriteCond::None),
        put_item(b"conf_kv/a3", b"v3", WriteCond::None),
      ],
      None,
    )
    .await
    .map_err(|e| format!("seed write_batch failed: {e}").into_boxed_str())?;

  let a1_fences = collect_fences(store, &[b"conf_kv/a1"])?;
  let dup_res = store
    .write_batch(
      &a1_fences,
      &[put_item(b"conf_kv/a1", b"dup", WriteCond::IfAbsent)],
      None,
    )
    .await;
  check(
    matches!(dup_res, Err(KvErr::AlreadyExists)),
    "IfAbsent on existing key must return AlreadyExists",
  )?;

  // Duplicate write to the same key in one txn preserves prior WriteCond.
  let mut tx_dup_cond = store
    .begin(None)
    .await
    .map_err(|e| format!("begin tx_dup_cond failed: {e}").into_boxed_str())?;
  tx_dup_cond
    .put_cond(
      b"conf_kv/a1".to_vec(),
      b"dup-1".to_vec(),
      WriteCond::IfAbsent,
    )
    .map_err(|e| format!("put_cond failed: {e}").into_boxed_str())?;
  tx_dup_cond
    .put(b"conf_kv/a1".to_vec(), b"dup-2".to_vec())
    .map_err(|e| format!("second put failed: {e}").into_boxed_str())?;
  check(
    matches!(
      tx_dup_cond.commit(&a1_fences, None).await,
      Err(KvErr::AlreadyExists)
    ),
    "second write in same txn must preserve prior WriteCond::IfAbsent",
  )?;

  // Empty key must be rejected with InvalidRange.
  let mut tx_empty = store
    .begin(None)
    .await
    .map_err(|e| format!("begin tx_empty failed: {e}").into_boxed_str())?;
  check(
    matches!(
      tx_empty.put(Vec::new(), b"v".to_vec()),
      Err(KvErr::InvalidRange)
    ),
    "empty key put must return InvalidRange",
  )?;
  tx_empty
    .rollback()
    .await
    .map_err(|e| format!("tx_empty rollback failed: {e}").into_boxed_str())?;

  // Precise versioned CAS (IF36) with real distinct versions and ABA prevention.
  let a2_fences = collect_fences(store, &[b"conf_kv/a2"])?;
  let v1_meta = store
    .get_versioned(b"conf_kv/a2", None, None)
    .await
    .map_err(|e| format!("get_versioned failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("expected versioned value for conf_kv/a2"))?;
  check(v1_meta.val == b"v2", "get_versioned value mismatch")?;
  store
    .write_batch(
      &a2_fences,
      &[put_item(
        b"conf_kv/a2",
        b"v2-b",
        WriteCond::IfVersion(v1_meta.version),
      )],
      None,
    )
    .await
    .map_err(|e| format!("IfVersion update failed: {e}").into_boxed_str())?;
  let v2_meta = store
    .get_versioned(b"conf_kv/a2", None, None)
    .await
    .map_err(|e| format!("get_versioned after update failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("expected updated versioned value for conf_kv/a2"))?;
  check(
    v2_meta.val == b"v2-b",
    "updated get_versioned value mismatch",
  )?;
  check(
    v2_meta.version != v1_meta.version,
    "two distinct commits must produce distinct KeyVersions",
  )?;
  check(
    matches!(
      store
        .write_batch(
          &a2_fences,
          &[put_item(
            b"conf_kv/a2",
            b"v2-bad",
            WriteCond::IfVersion(v1_meta.version)
          )],
          None
        )
        .await,
      Err(KvErr::VersionMismatch)
    ),
    "stale IfVersion must return VersionMismatch",
  )?;
  // Restore original payload bytes -> old KeyVersion still fails (ABA prevention).
  store
    .write_batch(
      &a2_fences,
      &[put_item(b"conf_kv/a2", b"v2", WriteCond::None)],
      None,
    )
    .await
    .map_err(|e| format!("restore conf_kv/a2 failed: {e}").into_boxed_str())?;
  check(
    matches!(
      store
        .write_batch(
          &a2_fences,
          &[put_item(
            b"conf_kv/a2",
            b"aba",
            WriteCond::IfVersion(v1_meta.version)
          )],
          None
        )
        .await,
      Err(KvErr::VersionMismatch)
    ),
    "IfVersion must reject stale version even when payload bytes revert (ABA)",
  )?;
  check(
    matches!(
      store
        .write_batch(
          &a2_fences,
          &[put_item(
            b"conf_kv/a2",
            b"aba2",
            WriteCond::IfVersion(v2_meta.version)
          )],
          None
        )
        .await,
      Err(KvErr::VersionMismatch)
    ),
    "IfVersion must reject prior version after unconditional overwrite",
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
    .batch_get(&[b"conf_kv/a1", b"conf_kv/none", b"conf_kv/a3"], None, None)
    .await
    .map_err(|e| format!("batch_get failed: {e}").into_boxed_str())?;
  check(
    batch == vec![Some(b"v1".to_vec()), None, Some(b"v3".to_vec())],
    "batch_get mismatch",
  )?;
  check(
    store
      .batch_get(&[], None, None)
      .await
      .map_err(|e| format!("empty batch_get failed: {e}").into_boxed_str())?
      .is_empty(),
    "empty batch_get must return empty vec",
  )?;
  check(
    matches!(
      store.batch_get(&[], None, Some(DeadlineMs::new(0))).await,
      Err(KvErr::LockTimeout)
    ),
    "empty batch_get with expired deadline must return LockTimeout",
  )?;
  let dup_batch = store
    .batch_get(
      &[b"conf_kv/a1", b"conf_kv/a2", b"conf_kv/a1", b"conf_kv/none"],
      None,
      None,
    )
    .await
    .map_err(|e| format!("duplicate-key batch_get failed: {e}").into_boxed_str())?;
  check(
    dup_batch.len() == 4
      && dup_batch[0] == Some(b"v1".to_vec())
      && dup_batch[1] == Some(b"v2".to_vec())
      && dup_batch[2] == dup_batch[0]
      && dup_batch[3].is_none(),
    "duplicate-key batch_get mismatch",
  )?;
  let snap_batch = store
    .batch_get(
      &[b"conf_kv/a1", b"conf_kv/a2", b"conf_kv/a1", b"conf_kv/none"],
      Some(ts1),
      None,
    )
    .await
    .map_err(|e| format!("snapshot batch_get failed: {e}").into_boxed_str())?;
  check(
    snap_batch == dup_batch,
    "explicit snapshot duplicate-key batch_get mismatch",
  )?;

  // Forward, reverse, and invalid range scans.
  let fwd = store
    .scan(
      &KeyRange::forward(b"conf_kv/a1", b"conf_kv/a9", 2),
      None,
      None,
    )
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
    .scan(
      &KeyRange::reverse(b"conf_kv/a1", b"conf_kv/a9", 2),
      None,
      None,
    )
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
    .commit(&a1_fences, None)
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
  let tx_old_fences = collect_fences(store, &[b"conf_kv/a1", b"conf_kv/a4"])?;
  check(
    matches!(
      tx_old.commit(&tx_old_fences, None).await,
      Err(KvErr::Conflict)
    ),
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
    .lock_keys(
      &[b"conf_kv/a2"],
      LockMode::Shared,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .map_err(|e| format!("tx_l1 shared lock failed: {e}").into_boxed_str())?;
  tx_l2
    .lock_keys(
      &[b"conf_kv/a2"],
      LockMode::Shared,
      LockWaitPolicy::NoWait,
      None,
    )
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
  check(
    matches!(
      store
        .get(b"conf_kv/a1", None, Some(DeadlineMs::new(0)))
        .await,
      Err(KvErr::LockTimeout)
    ),
    "expired deadline must return LockTimeout",
  )?;

  // Snapshot isolation across delete_range (prior txn + historical read still see old value).
  let tx_snap_before_del = store
    .begin(None)
    .await
    .map_err(|e| format!("begin snapshot before delete_range failed: {e}").into_boxed_str())?;
  let stale_del = store
    .delete_range(&[stale_fence], b"conf_kv/", b"conf_kw", None)
    .await;
  check(
    matches!(stale_del, Err(KvErr::StaleEpoch { .. })),
    "delete_range with stale fence must fail",
  )?;
  let removed = store
    .delete_range(&seed_fences, b"conf_kv/", b"conf_kw", None)
    .await
    .map_err(|e| format!("delete_range failed: {e}").into_boxed_str())?;
  check(removed == 3, "delete_range removed count mismatch")?;
  check(
    tx_snap_before_del
      .get(b"conf_kv/a3", None)
      .await
      .map_err(|e| format!("snapshot get after delete_range failed: {e}").into_boxed_str())?
      == Some(b"v3".to_vec()),
    "delete_range must preserve MVCC history for earlier snapshot transactions",
  )?;
  check(
    store
      .get(b"conf_kv/a3", Some(ts1), None)
      .await
      .map_err(|e| format!("historical get after delete_range failed: {e}").into_boxed_str())?
      == Some(b"v3".to_vec()),
    "delete_range must preserve MVCC history for historical reads",
  )?;
  tx_snap_before_del
    .rollback()
    .await
    .map_err(|e| format!("tx_snap_before_del rollback failed: {e}").into_boxed_str())?;
  let removed_again = store
    .delete_range(&seed_fences, b"conf_kv/", b"conf_kw", None)
    .await
    .map_err(|e| format!("repeat delete_range failed: {e}").into_boxed_str())?;
  check(removed_again == 0, "second delete_range must remove 0 keys")?;
  Ok(())
}

/// Verifies [`KvStore::scan_into`] reuses a warmed [`KvBatch`] without growing capacities,
/// reports exact [`ScanStatus`] stops, and never silently drops rows under `max_byte`.
pub async fn verify_kv_scan_into_reuse<S: KvStore>(store: &S) -> Result<(), Box<str>> {
  let item_li: Vec<WriteItem> = (0..16_u8)
    .map(|i| WriteItem {
      key: format!("conf_scan/{i:02}").into_bytes(),
      op: WriteOp::Put(format!("val/{i:02}").into_bytes()),
      cond: WriteCond::None,
    })
    .collect();
  let key_refs: Vec<&[u8]> = item_li.iter().map(|i| i.key.as_slice()).collect();
  let fences = collect_fences(store, &key_refs)?;
  store
    .write_batch(&fences, &item_li, None)
    .await
    .map_err(|e| format!("seed scan_into batch failed: {e}").into_boxed_str())?;

  let mut batch = KvBatch::new();
  let range = KeyRange::forward(b"conf_scan/".to_vec(), b"conf_scan0".to_vec(), 8);
  let status = store
    .scan_into(&range, None, &mut batch, None)
    .await
    .map_err(|e| format!("warmup scan_into failed: {e}").into_boxed_str())?;
  check(
    status == ScanStatus::More(ScanStop::Limit),
    "warmup scan_into must report More(Limit)",
  )?;
  check(batch.len() == 8, "warmup scan_into must return 8 entries")?;
  let cap_arena = batch.arena_capacity();
  let cap_entry = batch.entry_capacity();

  for _ in 0..8 {
    batch.clear();
    let status_again = store
      .scan_into(&range, None, &mut batch, None)
      .await
      .map_err(|e| format!("repeat scan_into failed: {e}").into_boxed_str())?;
    check(
      status_again == ScanStatus::More(ScanStop::Limit),
      "repeat scan_into must report More(Limit)",
    )?;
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

  // Byte budget boundary: 1 pair = 12 + 6 = 18 bytes; 40 bytes holds 2 pairs before BatchFull.
  let mut paged = KvBatch::with_max_byte(40);
  let p1 = store
    .scan_into(
      &KeyRange::forward(b"conf_scan/".to_vec(), b"conf_scan0".to_vec(), 16),
      None,
      &mut paged,
      None,
    )
    .await
    .map_err(|e| format!("paged scan_into failed: {e}").into_boxed_str())?;
  check(
    p1 == ScanStatus::More(ScanStop::BatchFull) && paged.len() == 2 && paged.byte_len() <= 40,
    "byte-limited scan_into must return More(BatchFull) without exceeding max_byte",
  )?;

  let mut tiny = KvBatch::with_max_byte(17);
  let too_big = store
    .scan_into(
      &KeyRange::forward(b"conf_scan/".to_vec(), b"conf_scan0".to_vec(), 4),
      None,
      &mut tiny,
      None,
    )
    .await;
  check(
    matches!(too_big, Err(KvErr::RowTooLarge)) && tiny.is_empty(),
    "undersized max_byte on first row must return RowTooLarge with empty batch",
  )?;

  let _ = store
    .delete_range(&fences, b"conf_scan/", b"conf_scan0", None)
    .await;
  Ok(())
}

/// Verifies [`CdcSource::poll_cdc`] respects `limit == 0`, upper limit bounds,
/// and strictly increasing `(commit_ts, seq)` cursor ordering.
pub async fn verify_cdc_source<S: CdcSource>(source: &S) -> Result<(), Box<str>> {
  let empty = source
    .poll_cdc(CdcCursor::ZERO, 0, None)
    .await
    .map_err(|e| format!("poll_cdc(0) failed: {e}").into_boxed_str())?;
  check(
    empty.event_li.is_empty() && !empty.has_more && empty.next_cursor == CdcCursor::ZERO,
    "poll_cdc with limit 0 must be empty",
  )?;

  let page = source
    .poll_cdc(CdcCursor::ZERO, 16, None)
    .await
    .map_err(|e| format!("poll_cdc(16) failed: {e}").into_boxed_str())?;
  check(page.event_li.len() <= 16, "poll_cdc exceeded limit")?;
  for pair in page.event_li.windows(2) {
    check(
      pair[0].cursor() < pair[1].cursor(),
      "poll_cdc events must be strictly ordered by (commit_ts, seq)",
    )?;
  }
  Ok(())
}

/// Verifies [`CdcSource`] emits ordered put/delete events and supports intra-commit
/// resumable cursor pagination across arbitrarily small page sizes.
pub async fn verify_cdc_source_with_writes<S: KvStore + CdcSource>(
  store: &S,
) -> Result<(), Box<str>> {
  verify_cdc_source(store).await?;

  let mut cursor = CdcCursor::ZERO;
  loop {
    let page = store
      .poll_cdc(cursor, 64, None)
      .await
      .map_err(|e| format!("baseline poll_cdc failed: {e}").into_boxed_str())?;
    cursor = page.next_cursor;
    if !page.has_more {
      break;
    }
  }

  let k1_fence = collect_fences(store, &[b"conf_cdc/k1"])?;
  let put_ts = store
    .write_batch(
      &k1_fence,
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
    .commit(&k1_fence, None)
    .await
    .map_err(|e| format!("cdc delete commit failed: {e}").into_boxed_str())?;

  let page = store
    .poll_cdc(cursor, 10, None)
    .await
    .map_err(|e| format!("poll_cdc after writes failed: {e}").into_boxed_str())?;
  check(
    page.event_li.len() >= 2,
    "expected put and delete CDC events",
  )?;
  check(
    page.event_li[0].commit_ts == put_ts
      && page.event_li[0].op == CdcOp::Put
      && page.event_li[0].key == b"conf_cdc/k1",
    "first CDC event must match put",
  )?;
  check(
    page.event_li[1].commit_ts == del_res.commit_ts
      && page.event_li[1].op == CdcOp::Delete
      && page.event_li[1].key == b"conf_cdc/k1"
      && page.event_li[1].val.is_none(),
    "second CDC event must match delete tombstone",
  )?;

  // Same-commit 100-item batch paginated by 7 via resumable CdcCursor.
  cursor = page.next_cursor;
  let bulk_li: Vec<WriteItem> = (0..100_u32)
    .map(|i| {
      put_item(
        format!("conf_cdc_bulk/{i:03}").as_bytes(),
        format!("val/{i:03}").as_bytes(),
        WriteCond::None,
      )
    })
    .collect();
  let bulk_refs: Vec<&[u8]> = bulk_li.iter().map(|i| i.key.as_slice()).collect();
  let bulk_fences = collect_fences(store, &bulk_refs)?;
  let bulk_ts = store
    .write_batch(&bulk_fences, &bulk_li, None)
    .await
    .map_err(|e| format!("bulk write failed: {e}").into_boxed_str())?;

  let mut collected = Vec::new();
  loop {
    let p = store
      .poll_cdc(cursor, 7, None)
      .await
      .map_err(|e| format!("bulk poll_cdc failed: {e}").into_boxed_str())?;
    check(p.event_li.len() <= 7, "bulk poll_cdc exceeded page size")?;
    for ev in &p.event_li {
      check(ev.commit_ts == bulk_ts, "bulk event commit_ts mismatch")?;
      collected.push(ev.key.clone());
    }
    cursor = p.next_cursor;
    if !p.has_more {
      break;
    }
  }
  let expected_li: Vec<Vec<u8>> = (0..100_u32)
    .map(|i| format!("conf_cdc_bulk/{i:03}").into_bytes())
    .collect();
  check(
    collected == expected_li,
    "single-commit 100-item CDC cursor pagination mismatch",
  )?;

  let _ = store
    .delete_range(&bulk_fences, b"conf_cdc_bulk/", b"conf_cdc_bull", None)
    .await;
  Ok(())
}
