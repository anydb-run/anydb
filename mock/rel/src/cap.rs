//! Capability trait implementations (`RelIndex`, `RelAutoId`, `RelCdc`) for [`MemRelEngine`].

use std::{collections::BTreeMap, ops::Bound};

use anydb_spi_kv::{CdcCursor, CdcOp, CdcSource, KeyRange, KvErr, KvStore};
use anydb_spi_rel::{
  CdcBuf, Handle, IdRange, IndexRange, RelAutoId, RelCdc, RelErr, RelIndex, RelResult, RelTxn,
};
use anydb_spi_type::{CommitTs, Datum, IndexId, TableId, Tso};

use crate::{
  MemRelEngine,
  codec::{has_null_datum, try_encode_key_col},
  key::{
    DecodedKey, decode_kv_key, index_range_bounds, non_unique_key_prefix, prefix_upper,
    unique_index_key,
  },
};

type KvEntry = (Vec<u8>, Vec<u8>);

impl MemRelEngine {
  /// Merges committed KV scan results at `read_ts` with any uncommitted overlay for `read_ts`.
  async fn scan_merged(
    &self,
    read_ts: Tso,
    start: Vec<u8>,
    end: Vec<u8>,
    reverse: bool,
    limit: usize,
  ) -> RelResult<Vec<KvEntry>> {
    if !end.is_empty() && start.as_slice() > end.as_slice() {
      return Err(RelErr::Kv(Box::new(KvErr::InvalidRange)));
    }
    if limit == 0 || (!end.is_empty() && start.as_slice() == end.as_slice()) {
      return Ok(Vec::new());
    }
    let (overlay_puts, overlay_deletes) = {
      let state = self.state.borrow();
      let mut puts = Vec::new();
      let mut deletes = Vec::new();
      if let Some(overlay) = state.overlay_map.get(&read_ts) {
        let upper = if end.is_empty() {
          Bound::Unbounded
        } else {
          Bound::Excluded(end.as_slice())
        };
        for (key, val_opt) in overlay
          .write_map
          .range::<[u8], _>((Bound::Included(start.as_slice()), upper))
        {
          match val_opt {
            Some(v) => puts.push((key.clone(), v.clone())),
            None => deletes.push(key.clone()),
          }
        }
      }
      (puts, deletes)
    };
    if overlay_puts.is_empty() && overlay_deletes.is_empty() {
      let range = if reverse {
        KeyRange::reverse(start, end, limit)
      } else {
        KeyRange::forward(start, end, limit)
      };
      let committed = self.kv.scan(&range, Some(read_ts.get()), None).await?;
      return Ok(
        committed
          .into_iter()
          .map(|pair| (pair.key, pair.val))
          .collect(),
      );
    }
    let fetch_limit = limit.saturating_add(overlay_deletes.len());
    let range = if reverse {
      KeyRange::reverse(start, end, fetch_limit)
    } else {
      KeyRange::forward(start, end, fetch_limit)
    };
    let committed = self.kv.scan(&range, Some(read_ts.get()), None).await?;
    let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for pair in committed {
      merged.insert(pair.key, pair.val);
    }
    for key in overlay_deletes {
      merged.remove(&key);
    }
    for (key, val) in overlay_puts {
      merged.insert(key, val);
    }
    let out: Vec<KvEntry> = if reverse {
      merged.into_iter().rev().take(limit).collect()
    } else {
      merged.into_iter().take(limit).collect()
    };
    Ok(out)
  }

  /// Reads one key at `read_ts` including any uncommitted overlay staged by that transaction.
  async fn get_merged(&self, read_ts: Tso, key: &[u8]) -> RelResult<Option<Vec<u8>>> {
    if let Some(overlay) = self.state.borrow().overlay_map.get(&read_ts)
      && let Some(val_opt) = overlay.write_map.get(key)
    {
      return Ok(val_opt.clone());
    }
    Ok(self.kv.get(key, Some(read_ts.get()), None).await?)
  }
}

impl RelIndex for MemRelEngine {
  async fn lookup<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    key_li: &[Datum<'_>],
  ) -> RelResult<Vec<Handle>> {
    let (meta, shard_li) = {
      let state = self.state.borrow();
      (
        state.table_meta(table)?,
        state.shard_li_for(table, txn.start_ts()),
      )
    };
    let idx_meta = meta
      .index(index)
      .ok_or_else(|| RelErr::NotFound(format!("index {index} on table {table}").into()))?;
    let mut key_bytes = Vec::new();
    try_encode_key_col(key_li, &mut key_bytes)?;
    let mut out = Vec::new();
    let colocated = meta.is_colocated();
    for shard in shard_li {
      if idx_meta.unique && (idx_meta.null_not_distinct || !has_null_datum(key_li)) {
        let ukey = unique_index_key(colocated, &shard, table, index, &key_bytes)?;
        if let Some(handle_raw) = self.get_merged(txn.start_ts(), ukey.as_slice()).await? {
          out.push(Handle::new(handle_raw));
        }
      } else {
        let prefix = non_unique_key_prefix(colocated, &shard, table, index, &key_bytes)?;
        let end = prefix_upper(&prefix)?;
        let pair_li = self
          .scan_merged(txn.start_ts(), prefix.clone(), end, false, usize::MAX)
          .await?;
        for (k, _) in pair_li {
          if let Some(DecodedKey::Index { handle, .. }) = decode_kv_key(&k) {
            out.push(Handle::new(handle));
          }
        }
      }
    }
    Ok(out)
  }

  async fn range<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    range: &IndexRange,
  ) -> RelResult<Vec<Handle>> {
    if range.limit == 0 {
      return Ok(Vec::new());
    }
    let meta = self.state.borrow().table_meta(table)?;
    let idx_meta = meta
      .index(index)
      .ok_or_else(|| RelErr::NotFound(format!("index {index} on table {table}").into()))?;
    let colocated = meta.is_colocated();
    let shard = range.shard.as_slice();
    let bounds = (range.start.as_slice(), range.end.as_slice());

    if !idx_meta.unique || idx_meta.null_not_distinct {
      let (start, end) =
        index_range_bounds(colocated, shard, table, index, idx_meta.unique, bounds)?;
      let pair_li = self
        .scan_merged(txn.start_ts(), start, end, range.reverse, range.limit)
        .await?;
      return Ok(decode_index_handles(&pair_li));
    }

    let (u_start, u_end) = index_range_bounds(colocated, shard, table, index, true, bounds)?;
    let unique_pairs = self
      .scan_merged(txn.start_ts(), u_start, u_end, range.reverse, range.limit)
      .await?;
    let (n_start, n_end) = index_range_bounds(colocated, shard, table, index, false, bounds)?;
    let null_pairs = self
      .scan_merged(txn.start_ts(), n_start, n_end, range.reverse, range.limit)
      .await?;
    if null_pairs.is_empty() {
      return Ok(decode_index_handles(&unique_pairs));
    }
    let mut merged = collect_index_entries(&unique_pairs);
    merged.extend(collect_index_entries(&null_pairs));
    merged.sort_by(|a, b| {
      let ord = a.0.cmp(b.0).then_with(|| a.1.cmp(b.1));
      if range.reverse { ord.reverse() } else { ord }
    });
    merged.truncate(range.limit);
    Ok(merged.into_iter().map(|(_, h)| Handle::new(h)).collect())
  }
}

type IndexSlice<'a> = (&'a [u8], &'a [u8]);

fn collect_index_entries(pair_li: &[KvEntry]) -> Vec<IndexSlice<'_>> {
  let mut out = Vec::with_capacity(pair_li.len());
  for (k, v) in pair_li {
    if let Some(DecodedKey::Index { key, handle, .. }) = decode_kv_key(k) {
      let resolved = if handle.is_empty() {
        v.as_slice()
      } else {
        handle
      };
      out.push((key, resolved));
    }
  }
  out
}

fn decode_index_handles(pair_li: &[KvEntry]) -> Vec<Handle> {
  collect_index_entries(pair_li)
    .into_iter()
    .map(|(_, h)| Handle::new(h))
    .collect()
}

impl RelAutoId for MemRelEngine {
  async fn fetch_range<T: RelTxn>(
    &self,
    _txn: &mut T,
    table: TableId,
    col: anydb_spi_type::ColId,
    budget: u32,
  ) -> RelResult<IdRange> {
    self
      .state
      .borrow_mut()
      .check_autoid_budget(table, col, budget)
  }
}

impl RelCdc for MemRelEngine {
  async fn poll_into(&self, after: CdcCursor, limit: usize, out: &mut CdcBuf) -> RelResult<usize> {
    out.clear();
    if limit == 0 {
      out.set_next_cursor(after);
      out.set_has_more(false);
      return Ok(0);
    }
    let mut cursor = after;
    let mut written = 0usize;
    let mut max_ts = after.commit_ts;
    let has_more;
    loop {
      let prev = cursor;
      let page = self.kv.poll_cdc(cursor, limit - written, None).await?;
      cursor = page.next_cursor;
      for ev in page.event_li {
        if ev.commit_ts > max_ts {
          max_ts = ev.commit_ts;
        }
        match decode_kv_key(&ev.key) {
          Some(DecodedKey::Row {
            table,
            shard,
            handle,
          }) => {
            match (ev.op, ev.val.as_deref()) {
              (CdcOp::Put, Some(val)) => out.push_row_put(table, shard, handle, val)?,
              (CdcOp::Delete, _) | (CdcOp::Put, None) => {
                out.push_row_delete(table, shard, handle)?;
              }
            }
            written += 1;
          }
          Some(DecodedKey::Index {
            table,
            index,
            key,
            handle,
          }) => {
            match (ev.op, ev.val.as_deref()) {
              (CdcOp::Put, Some(val)) => {
                let effective_handle = if handle.is_empty() { val } else { handle };
                out.push_index_put(table, index, key, effective_handle, val)?;
              }
              (CdcOp::Delete, _) | (CdcOp::Put, None) => {
                out.push_index_delete(table, index, key, handle)?;
              }
            }
            written += 1;
          }
          None => {}
        }
      }
      if written > 0 || !page.has_more || cursor <= prev {
        has_more = page.has_more;
        break;
      }
    }
    out.set_commit_ts(CommitTs::new(max_ts));
    out.set_next_cursor(cursor);
    out.set_has_more(has_more);
    Ok(written)
  }
}
