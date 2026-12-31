//! Reusable batch scanning and CDC source conformance checks.

use anydb_spi_kv::{
  CdcCursor, CdcOp, CdcSource, KeyRange, KvBatch, KvErr, KvStore, KvTxn, ScanStatus, ScanStop,
  WriteCond, WriteItem, WriteOp,
};

use super::{check, collect_fences, put_item};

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

  // Reverse pagination across BatchFull boundary must emit all 16 items without drops.
  let mut rev_batch = KvBatch::with_max_byte(24);
  let mut cursor_end = b"conf_scan0".to_vec();
  let mut seen = Vec::new();
  loop {
    let s = store
      .scan_into(
        &KeyRange::reverse(b"conf_scan/".to_vec(), cursor_end.clone(), 16),
        None,
        &mut rev_batch,
        None,
      )
      .await
      .map_err(|e| format!("reverse paged scan_into failed: {e}").into_boxed_str())?;
    for (k, _) in rev_batch.iter() {
      seen.push(k.to_vec());
      cursor_end = k.to_vec();
    }
    if s == ScanStatus::Exhausted {
      break;
    }
  }
  let expected: Vec<Vec<u8>> = (0..16_u8)
    .rev()
    .map(|i| format!("conf_scan/{i:02}").into_bytes())
    .collect();
  check(
    seen == expected,
    "reverse scan_into across BatchFull boundary must emit all entries in descending order",
  )?;

  let scan_start_fence = store
    .shard_fence(b"conf_scan/")
    .map_err(|e| format!("shard_fence for conf_scan cleanup failed: {e}").into_boxed_str())?;
  store
    .delete_range(&[scan_start_fence], b"conf_scan/", b"conf_scan0", None)
    .await
    .map_err(|e| format!("delete_range conf_scan cleanup failed: {e}").into_boxed_str())?;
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

  let bulk_start_fence = store
    .shard_fence(b"conf_cdc_bulk/")
    .map_err(|e| format!("shard_fence for conf_cdc_bulk cleanup failed: {e}").into_boxed_str())?;
  store
    .delete_range(
      &[bulk_start_fence],
      b"conf_cdc_bulk/",
      b"conf_cdc_bull",
      None,
    )
    .await
    .map_err(|e| format!("delete_range conf_cdc_bulk cleanup failed: {e}").into_boxed_str())?;
  loop {
    let drain = store
      .poll_cdc(cursor, 128, None)
      .await
      .map_err(|e| format!("drain after bulk delete_range failed: {e}").into_boxed_str())?;
    cursor = drain.next_cursor;
    if !drain.has_more {
      break;
    }
  }

  // Duplicate writes to the same key in one write_batch must collapse into a single CDC event.
  let fold_fences = collect_fences(store, &[b"conf_cdc_fold/k"])?;
  let fold_ts = store
    .write_batch(
      &fold_fences,
      &[
        put_item(b"conf_cdc_fold/k", b"v1", WriteCond::None),
        put_item(b"conf_cdc_fold/k", b"v2", WriteCond::None),
      ],
      None,
    )
    .await
    .map_err(|e| format!("folded cdc write_batch failed: {e}").into_boxed_str())?;
  let fold_page = store
    .poll_cdc(cursor, 10, None)
    .await
    .map_err(|e| format!("poll_cdc after folded write_batch failed: {e}").into_boxed_str())?;
  check(
    fold_page.event_li.len() == 1
      && fold_page.event_li[0].commit_ts == fold_ts
      && fold_page.event_li[0].op == CdcOp::Put
      && fold_page.event_li[0].key == b"conf_cdc_fold/k"
      && fold_page.event_li[0].val.as_deref() == Some(b"v2".as_slice()),
    "duplicate key writes in one write_batch must emit exactly one CDC event with final value",
  )?;
  let fold_start_fence = store
    .shard_fence(b"conf_cdc_fold/")
    .map_err(|e| format!("shard_fence for conf_cdc_fold cleanup failed: {e}").into_boxed_str())?;
  store
    .delete_range(
      &[fold_start_fence],
      b"conf_cdc_fold/",
      b"conf_cdc_fole",
      None,
    )
    .await
    .map_err(|e| format!("delete_range conf_cdc_fold cleanup failed: {e}").into_boxed_str())?;
  Ok(())
}
