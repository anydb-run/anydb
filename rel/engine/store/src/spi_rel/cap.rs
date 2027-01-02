//! Transaction-bound index reads and independent engine capabilities.

use anydb_catalog::{AUTOID_KIND_COLUMN, autoid_key as catalog_autoid_key, is_cas_conflict};
use anydb_spi_kv::{KeyRange, KvPair, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{
  Handle, HandleLayout, IdRange, IndexRange, RelAutoId, RelErr, RelIndex, RelResult, ShardKey,
  try_encode_spi_key_col,
};
use anydb_spi_type::{ColId, Datum, IndexId, TableId};
use ordkey::next_key;

use super::{
  KvRelEngine, KvRelTxn,
  codec::has_null_datum,
  key::{
    DecodedKey, decode_kv_key, index_range_bounds, non_unique_key_prefix, prefix_upper,
    unique_index_key,
  },
};

const LOOKUP_SCAN_PAGE: usize = 1_024;
const MAX_AUTOID_CAS_ROUND: usize = 32;
/// Maximum row handles materialized by one unbounded [`RelIndex::lookup`] call.
pub const MAX_LOOKUP_HANDLES: usize = 65_536;

fn autoid_key_for(org_id: u64, db_id: u64, table: TableId, col: ColId) -> Vec<u8> {
  catalog_autoid_key(
    org_id,
    db_id,
    AUTOID_KIND_COLUMN,
    table.get(),
    u64::from(col.get()),
  )
}

impl<S: KvStore> KvRelTxn<S> {
  async fn scan_index(
    &self,
    (start, end): (Vec<u8>, Vec<u8>),
    reverse: bool,
    limit: usize,
  ) -> RelResult<Vec<KvPair>> {
    let range = KeyRange {
      start,
      end,
      reverse,
      limit,
    };
    Ok(self.kv_txn.scan(&range, self.deadline).await?)
  }

  async fn scan_index_band(
    &self,
    bounds: (Vec<u8>, Vec<u8>),
    reverse: bool,
    limit: usize,
  ) -> RelResult<Vec<(Vec<u8>, Handle)>> {
    let pair_li = self.scan_index(bounds, reverse, limit).await?;
    let mut hit_li = Vec::with_capacity(pair_li.len());
    for KvPair { key: k, val: v } in pair_li {
      match decode_kv_key(&k)? {
        Some(DecodedKey::Index { key, handle, .. }) => {
          let resolved_handle = if handle.is_empty() {
            v
          } else {
            handle.to_vec()
          };
          hit_li.push((key.to_vec(), Handle::new(resolved_handle)));
        }
        Some(_) | None => {
          return Err(RelErr::Internal(Box::from(
            "unexpected non-index key in index range scan",
          )));
        }
      }
    }
    Ok(hit_li)
  }

  /// Returns encoded index columns and their row handles in the transaction's
  /// snapshot. Callers can resume at an index hit even if the row is locked.
  pub async fn range_with_key(
    &self,
    table: TableId,
    index: IndexId,
    range: &IndexRange,
  ) -> RelResult<Vec<(Vec<u8>, Handle)>> {
    if range.limit == 0 {
      return Ok(Vec::new());
    }
    let meta = self.table_meta(table)?;
    let idx_meta = meta
      .index(index)
      .ok_or_else(|| RelErr::NotFound(format!("index {index} on table {table}").into()))?;
    let colocated = meta.is_colocated();
    let fixed8 = matches!(meta.handle, HandleLayout::IntPk(_));
    let shard = range.shard.as_slice();
    let bounds = (range.start.as_slice(), range.end.as_slice());

    if !idx_meta.unique || idx_meta.null_not_distinct {
      let kv_bounds = index_range_bounds(
        colocated,
        shard,
        table,
        index,
        (idx_meta.unique, fixed8),
        bounds,
      )?;
      return self
        .scan_index_band(kv_bounds, range.reverse, range.limit)
        .await;
    }

    let unique_bounds = index_range_bounds(colocated, shard, table, index, (true, fixed8), bounds)?;
    let mut hit_li = self
      .scan_index_band(unique_bounds, range.reverse, range.limit)
      .await?;
    let null_bounds = index_range_bounds(colocated, shard, table, index, (false, fixed8), bounds)?;
    let null_hit_li = self
      .scan_index_band(null_bounds, range.reverse, range.limit)
      .await?;
    if !null_hit_li.is_empty() {
      hit_li.extend(null_hit_li);
      hit_li.sort_by(|a, b| {
        let ord = a.cmp(b);
        if range.reverse { ord.reverse() } else { ord }
      });
      hit_li.truncate(range.limit);
    }
    Ok(hit_li)
  }

  /// Looks up at most `limit` matching row handles within `shard`, returning
  /// `(handles, has_more)` so non-unique scans remain memory-bounded.
  pub async fn lookup_in_shard_bounded(
    &self,
    (table, index): (TableId, IndexId),
    shard: &ShardKey,
    key_li: &[Datum<'_>],
    limit: usize,
  ) -> RelResult<(Vec<Handle>, bool)> {
    let meta = self.table_meta(table)?;
    let idx_meta = meta
      .index(index)
      .ok_or_else(|| RelErr::NotFound(format!("index {index} on table {table}").into()))?;
    let mut key_bytes = Vec::new();
    try_encode_spi_key_col(key_li, &mut key_bytes)?;
    let colocated = meta.is_colocated();
    if colocated && shard.is_empty() {
      return Err(RelErr::TypeMismatch(Box::from(
        "colocated index lookup requires non-empty shard key",
      )));
    }
    let fixed8 = matches!(meta.handle, HandleLayout::IntPk(_));
    if idx_meta.unique && (idx_meta.null_not_distinct || !has_null_datum(key_li)) {
      let ukey = unique_index_key(colocated, shard.as_slice(), table, index, &key_bytes)?;
      let Some(handle_raw) = self.get_raw(ukey.as_slice()).await? else {
        return Ok((Vec::new(), false));
      };
      if limit == 0 {
        return Ok((Vec::new(), true));
      }
      return Ok((vec![Handle::new(handle_raw)], false));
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
    let mut has_more = false;
    loop {
      let remaining = limit.saturating_sub(out.len());
      let page_req = LOOKUP_SCAN_PAGE.min(remaining.saturating_add(1));
      let pair_li = self
        .scan_index((cursor, end.clone()), false, page_req)
        .await?;
      let page_len = pair_li.len();
      let mut last_key = None;
      for KvPair { key: k, .. } in pair_li {
        if out.len() >= limit {
          has_more = true;
          break;
        }
        match decode_kv_key(&k)? {
          Some(DecodedKey::Index { handle, .. }) => out.push(Handle::new(handle)),
          Some(_) | None => {
            return Err(RelErr::Internal(Box::from(
              "unexpected non-index key in non-unique index scan",
            )));
          }
        }
        last_key = Some(k);
      }
      if has_more || page_len < page_req {
        break;
      }
      let Some(prev) = last_key else {
        break;
      };
      let next = next_key(&prev);
      if next.as_slice() >= end.as_slice() {
        break;
      }
      cursor = next;
    }
    Ok((out, has_more))
  }
}

impl<S: KvStore> RelIndex for KvRelTxn<S> {
  async fn lookup(
    &self,
    table: TableId,
    shard: &ShardKey,
    index: IndexId,
    key_li: &[Datum<'_>],
  ) -> RelResult<Vec<Handle>> {
    let (handles, has_more) = self
      .lookup_in_shard_bounded((table, index), shard, key_li, MAX_LOOKUP_HANDLES)
      .await?;
    if has_more {
      return Err(RelErr::Internal(Box::from(
        "index lookup exceeded handle limit; use bounded scan",
      )));
    }
    Ok(handles)
  }

  async fn range(
    &self,
    table: TableId,
    index: IndexId,
    range: &IndexRange,
  ) -> RelResult<Vec<Handle>> {
    Ok(
      self
        .range_with_key(table, index, range)
        .await?
        .into_iter()
        .map(|(_, handle)| handle)
        .collect(),
    )
  }
}

impl<S: KvStore + Clone> RelAutoId for KvRelEngine<S> {
  async fn fetch_range(&self, table: TableId, col: ColId, budget: u32) -> RelResult<IdRange> {
    let (org_id, db_id) = {
      let state = self.state.borrow();
      let meta = state.table_meta(table)?;
      (meta.org_id.get(), meta.db_id.get())
    };
    let key = autoid_key_for(org_id, db_id, table, col);
    for _ in 0..MAX_AUTOID_CAS_ROUND {
      let mut kv_txn = self.kv.begin(None).await?;
      let cur_raw = match kv_txn.get(&key, None).await {
        Ok(raw) => raw,
        Err(err) => {
          let _ = kv_txn.rollback().await;
          return Err(err.into());
        }
      };
      let last_allocated = match &cur_raw {
        Some(bytes) => {
          let Ok(arr): Result<[u8; 8], _> = bytes.as_slice().try_into() else {
            let _ = kv_txn.rollback().await;
            return Err(RelErr::TypeMismatch(Box::from("corrupt autoid watermark")));
          };
          let val = i64::from_be_bytes(arr);
          if val < 0 {
            let _ = kv_txn.rollback().await;
            return Err(RelErr::TypeMismatch(Box::from("corrupt autoid watermark")));
          }
          val
        }
        None => 0,
      };
      if budget == 0 {
        kv_txn.rollback().await?;
        return IdRange::new(last_allocated.saturating_add(1), 0);
      }
      let Some(start) = last_allocated.checked_add(1) else {
        // reason: surface AutoIdExhausted instead of masking it with rollback errors
        let _ = kv_txn.rollback().await;
        return Err(RelErr::AutoIdExhausted);
      };
      let range = match IdRange::new(start, budget) {
        Ok(range) => range,
        Err(err) => {
          let _ = kv_txn.rollback().await;
          return Err(err);
        }
      };
      let fence = match self.kv.shard_fence(&key) {
        Ok(fence) => fence,
        Err(err) => {
          let _ = kv_txn.rollback().await;
          return Err(err.into());
        }
      };
      let cond = if cur_raw.is_some() {
        WriteCond::IfPresent
      } else {
        WriteCond::IfAbsent
      };
      let next_watermark = range.end() - 1;
      if let Err(err) = kv_txn.put_cond(key.clone(), next_watermark.to_be_bytes().to_vec(), cond) {
        let _ = kv_txn.rollback().await;
        return Err(err.into());
      }
      match kv_txn.commit(&[fence], None).await {
        Ok(_) => return Ok(range),
        Err(err) if is_cas_conflict(&err) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Err(RelErr::Internal(Box::from(
      "autoid CAS retry budget exceeded",
    )))
  }
}
