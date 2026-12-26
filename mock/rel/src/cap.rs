//! Capability trait implementations (`RelIndex`, `RelAutoId`, `RelCdc`) for [`MemRelEngine`].

use anydb_spi_kv::{CdcCursor, CdcOp, CdcSource, KeyRange, KvErr, KvStore, KvTxn};
use anydb_spi_rel::{
  CdcBuf, Handle, HandleLayout, IdRange, IndexRange, RelAutoId, RelCdc, RelErr, RelIndex,
  RelResult, RelTxn, ShardKey,
};
use anydb_spi_type::{CommitTs, Datum, IndexId, TableId, Tso};

use crate::{
  MemRelEngine,
  codec::{has_null_datum, try_encode_key_col},
  key::{
    DecodedKey, decode_kv_key, index_range_bounds, non_unique_key_prefix, prefix_upper,
    unique_index_key,
  },
  state::ActiveKv,
};

type KvEntry = (Vec<u8>, Vec<u8>);
const LOOKUP_SCAN_PAGE: usize = 1_024;

fn next_lex_key(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len() + 1);
  out.extend_from_slice(key);
  out.push(0);
  out
}

impl MemRelEngine {
  /// Scans committed KV entries at `read_ts` merged with any active uncommitted transaction.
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
    let range = if reverse {
      KeyRange::reverse(start, end, limit)
    } else {
      KeyRange::forward(start, end, limit)
    };
    let kv_overlay = self.state.borrow().overlay_kv_txn(read_ts);
    let pairs = if let Some(kv_rc) = kv_overlay {
      if kv_rc.borrow().is_some() {
        let active = ActiveKv::take(&kv_rc)?;
        active.as_ref()?.scan(&range, None).await?
      } else {
        self.kv.scan(&range, Some(read_ts.get()), None).await?
      }
    } else {
      self.kv.scan(&range, Some(read_ts.get()), None).await?
    };
    Ok(pairs.into_iter().map(|p| (p.key, p.val)).collect())
  }

  /// Reads one key at `read_ts` including any uncommitted writes of the active transaction.
  async fn get_merged(&self, read_ts: Tso, key: &[u8]) -> RelResult<Option<Vec<u8>>> {
    let kv_overlay = self.state.borrow().overlay_kv_txn(read_ts);
    if let Some(kv_rc) = kv_overlay
      && kv_rc.borrow().is_some()
    {
      let active = ActiveKv::take(&kv_rc)?;
      return Ok(active.as_ref()?.get(key, None).await?);
    }
    Ok(self.kv.get(key, Some(read_ts.get()), None).await?)
  }
}

impl RelIndex for MemRelEngine {
  async fn lookup<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    shard: &ShardKey,
    index: IndexId,
    key_li: &[Datum<'_>],
  ) -> RelResult<Vec<Handle>> {
    let meta = self.state.borrow().table_meta(table)?;
    let idx_meta = meta
      .index(index)
      .ok_or_else(|| RelErr::NotFound(format!("index {index} on table {table}").into()))?;
    let colocated = meta.is_colocated();
    let fixed8 = matches!(meta.handle, HandleLayout::IntPk(_));
    if colocated && shard.is_empty() {
      return Err(RelErr::TypeMismatch(Box::from(
        "colocated index lookup requires non-empty shard key",
      )));
    }
    let mut key_bytes = Vec::new();
    try_encode_key_col(key_li, &mut key_bytes)?;
    if idx_meta.unique && (idx_meta.null_not_distinct || !has_null_datum(key_li)) {
      let ukey = unique_index_key(colocated, shard.as_slice(), table, index, &key_bytes)?;
      let mut out = Vec::new();
      if let Some(handle_raw) = self.get_merged(txn.start_ts(), ukey.as_slice()).await? {
        out.push(Handle::new(handle_raw));
      }
      return Ok(out);
    }
    let prefix = non_unique_key_prefix(
      colocated,
      shard.as_slice(),
      table,
      index,
      fixed8,
      &key_bytes,
    )?;
    let end = prefix_upper(&prefix)?;
    let mut cursor = prefix;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .scan_merged(txn.start_ts(), cursor, end.clone(), false, LOOKUP_SCAN_PAGE)
        .await?;
      let page_len = pair_li.len();
      let mut last_key = None;
      for (k, v) in pair_li {
        match decode_kv_key(&k)? {
          Some(DecodedKey::Index { handle, .. }) => {
            let resolved = if handle.is_empty() {
              v
            } else {
              handle.to_vec()
            };
            out.push(Handle::new(resolved));
          }
          Some(_) | None => {
            return Err(RelErr::Internal(Box::from(
              "unexpected non-index key in non-unique index scan",
            )));
          }
        }
        last_key = Some(k);
      }
      if page_len < LOOKUP_SCAN_PAGE {
        break;
      }
      let Some(prev) = last_key else {
        break;
      };
      let next = next_lex_key(&prev);
      if next.as_slice() >= end.as_slice() {
        break;
      }
      cursor = next;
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
    let fixed8 = matches!(meta.handle, HandleLayout::IntPk(_));
    let shard = range.shard.as_slice();
    let bounds = (range.start.as_slice(), range.end.as_slice());

    if !idx_meta.unique || idx_meta.null_not_distinct {
      let (start, end) = index_range_bounds(
        colocated,
        shard,
        table,
        index,
        (idx_meta.unique, fixed8),
        bounds,
      )?;
      let pair_li = self
        .scan_merged(txn.start_ts(), start, end, range.reverse, range.limit)
        .await?;
      return decode_index_handles(&pair_li);
    }

    let (u_start, u_end) =
      index_range_bounds(colocated, shard, table, index, (true, fixed8), bounds)?;
    let unique_pairs = self
      .scan_merged(txn.start_ts(), u_start, u_end, range.reverse, range.limit)
      .await?;
    let (n_start, n_end) =
      index_range_bounds(colocated, shard, table, index, (false, fixed8), bounds)?;
    let null_pairs = self
      .scan_merged(txn.start_ts(), n_start, n_end, range.reverse, range.limit)
      .await?;
    if null_pairs.is_empty() {
      return decode_index_handles(&unique_pairs);
    }
    let mut merged = collect_index_entries(&unique_pairs)?;
    merged.extend(collect_index_entries(&null_pairs)?);
    merged.sort_by(|a, b| {
      let ord = a.0.cmp(b.0).then_with(|| a.1.cmp(b.1));
      if range.reverse { ord.reverse() } else { ord }
    });
    merged.truncate(range.limit);
    Ok(merged.into_iter().map(|(_, h)| Handle::new(h)).collect())
  }
}

type IndexSlice<'a> = (&'a [u8], &'a [u8]);

fn collect_index_entries(pair_li: &[KvEntry]) -> RelResult<Vec<IndexSlice<'_>>> {
  let mut out = Vec::with_capacity(pair_li.len());
  for (k, v) in pair_li {
    match decode_kv_key(k)? {
      Some(DecodedKey::Index { key, handle, .. }) => {
        let resolved = if handle.is_empty() {
          v.as_slice()
        } else {
          handle
        };
        out.push((key, resolved));
      }
      Some(_) | None => {
        return Err(RelErr::Internal(Box::from(
          "unexpected non-index key in index range scan",
        )));
      }
    }
  }
  Ok(out)
}

fn decode_index_handles(pair_li: &[KvEntry]) -> RelResult<Vec<Handle>> {
  Ok(
    collect_index_entries(pair_li)?
      .into_iter()
      .map(|(_, h)| Handle::new(h))
      .collect(),
  )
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
        match decode_kv_key(&ev.key)? {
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
            ..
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
          Some(DecodedKey::Fts { .. }) | None => {}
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
