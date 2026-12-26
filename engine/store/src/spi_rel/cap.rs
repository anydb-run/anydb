//! Capability trait implementations (`RelIndex`, `RelAutoId`, `RelCdc`) for [`KvRelEngine`].

use std::{cmp::Ordering, ops::Bound};

use anydb_catalog::{AUTOID_KIND_COLUMN, autoid_key as catalog_autoid_key};
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{
  CdcMode, Handle, HandleLayout, IdRange, IndexRange, RelAutoId, RelErr, RelIndex, RelResult,
  RelTxn, ShardKey,
};
use anydb_spi_type::{ColId, Datum, IndexId, TableId, Tso};
use ordkey::next_key;

use super::{
  KvRelEngine,
  codec::has_null_datum,
  key::{
    DecodedKey, decode_kv_key, index_range_bounds, non_unique_key_prefix, prefix_upper,
    try_encode_spi_key_col, unique_index_key,
  },
};

type KvEntry = (Vec<u8>, Vec<u8>);
type OverlayEntry = (Vec<u8>, Option<Vec<u8>>);

const LOOKUP_SCAN_PAGE: usize = 1_024;
const MAX_AUTOID_CAS_ROUND: usize = 8;
/// Maximum row handles materialized by one unbounded [`KvRelEngine::lookup_in_shard`] call.
pub const MAX_LOOKUP_HANDLES: usize = 65_536;

struct DecodedIndexHit {
  key: Vec<u8>,
  handle: Vec<u8>,
}

fn autoid_key_for(org_id: u64, db_id: u64, table: TableId, col: ColId) -> Vec<u8> {
  catalog_autoid_key(
    org_id,
    db_id,
    AUTOID_KIND_COLUMN,
    table.get(),
    u64::from(col.get()),
  )
}

impl<S: KvStore + Clone> KvRelEngine<S> {
  async fn get_merged(&self, txn_id: u64, read_ts: Tso, key: &[u8]) -> RelResult<Option<Vec<u8>>> {
    if let Some(overlay) = self.state.borrow().overlay_map.get(&txn_id)
      && let Some(val_opt) = overlay.write_map.get(key)
    {
      return Ok(val_opt.clone());
    }
    Ok(self.kv.get(key, Some(read_ts.get()), None).await?)
  }

  async fn scan_merged(
    &self,
    txn_id: u64,
    read_ts: Tso,
    bounds: (Vec<u8>, Vec<u8>),
    reverse: bool,
    limit: usize,
  ) -> RelResult<Vec<KvEntry>> {
    let (start, end) = bounds;
    if limit == 0 {
      return Ok(Vec::new());
    }
    let mut overlay_hits: Vec<OverlayEntry> = Vec::new();
    let mut delete_count: usize = 0;
    if (end.is_empty() || start.as_slice() < end.as_slice())
      && let Some(overlay) = self.state.borrow().overlay_map.get(&txn_id)
    {
      let upper = if end.is_empty() {
        Bound::Unbounded
      } else {
        Bound::Excluded(end.as_slice())
      };
      for (key, val_opt) in overlay
        .write_map
        .range::<[u8], _>((Bound::Included(start.as_slice()), upper))
      {
        if val_opt.is_none() {
          delete_count = delete_count.saturating_add(1);
        }
        overlay_hits.push((key.clone(), val_opt.clone()));
      }
    }
    let fetch_limit = if overlay_hits.is_empty() {
      limit
    } else {
      limit.saturating_add(delete_count)
    };
    let range = if reverse {
      KeyRange::reverse(start, end, fetch_limit)
    } else {
      KeyRange::forward(start, end, fetch_limit)
    };
    let committed = self.kv.scan(&range, Some(read_ts.get()), None).await?;
    if overlay_hits.is_empty() {
      return Ok(committed.into_iter().map(|p| (p.key, p.val)).collect());
    }
    if reverse {
      overlay_hits.reverse();
    }
    let mut out = Vec::with_capacity(limit.min(committed.len().saturating_add(overlay_hits.len())));
    let mut c_iter = committed.into_iter().peekable();
    let mut o_iter = overlay_hits.into_iter().peekable();
    while out.len() < limit {
      match (c_iter.peek(), o_iter.peek()) {
        (Some(c), Some(o)) => {
          let ord = if reverse {
            o.0.cmp(&c.key)
          } else {
            c.key.cmp(&o.0)
          };
          match ord {
            Ordering::Less => {
              if let Some(pair) = c_iter.next() {
                out.push((pair.key, pair.val));
              }
            }
            Ordering::Greater => {
              if let Some((k, Some(v))) = o_iter.next() {
                out.push((k, v));
              }
            }
            Ordering::Equal => {
              let _ = c_iter.next();
              if let Some((k, Some(v))) = o_iter.next() {
                out.push((k, v));
              }
            }
          }
        }
        (Some(_), None) => {
          for pair in c_iter {
            if out.len() >= limit {
              break;
            }
            out.push((pair.key, pair.val));
          }
          break;
        }
        (None, Some(_)) => {
          for (k, val_opt) in o_iter {
            if out.len() >= limit {
              break;
            }
            if let Some(v) = val_opt {
              out.push((k, v));
            }
          }
          break;
        }
        (None, None) => break,
      }
    }
    Ok(out)
  }

  async fn scan_index_band(
    &self,
    txn_id: u64,
    read_ts: Tso,
    bounds: (Vec<u8>, Vec<u8>),
    reverse: bool,
    limit: usize,
  ) -> RelResult<Vec<DecodedIndexHit>> {
    let pair_li = self
      .scan_merged(txn_id, read_ts, bounds, reverse, limit)
      .await?;
    let mut hit_li = Vec::with_capacity(pair_li.len());
    for (k, v) in pair_li {
      match decode_kv_key(&k)? {
        Some(DecodedKey::Index { key, handle, .. }) => {
          let resolved_handle = if handle.is_empty() {
            v
          } else {
            handle.to_vec()
          };
          hit_li.push(DecodedIndexHit {
            key: key.to_vec(),
            handle: resolved_handle,
          });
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

  /// Looks up at most `limit` matching row handles within `shard`, returning
  /// `(handles, has_more)` so non-unique scans remain memory-bounded.
  pub async fn lookup_in_shard_bounded<T: RelTxn>(
    &self,
    txn: &T,
    (table, index): (TableId, IndexId),
    shard: &ShardKey,
    key_li: &[Datum<'_>],
    limit: usize,
  ) -> RelResult<(Vec<Handle>, bool)> {
    let meta = self.state.borrow().table_meta(table)?;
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
      let Some(handle_raw) = self
        .get_merged(txn.txn_id(), txn.start_ts(), ukey.as_slice())
        .await?
      else {
        return Ok((Vec::new(), false));
      };
      if limit == 0 {
        return Ok((Vec::new(), true));
      }
      return Ok((vec![Handle::new(handle_raw)], false));
    }
    if limit == 0 {
      let prefix = non_unique_key_prefix(
        colocated,
        shard.as_slice(),
        table,
        index,
        fixed8,
        &key_bytes,
      )?;
      let end = prefix_upper(&prefix)?;
      let probe = self
        .scan_merged(txn.txn_id(), txn.start_ts(), (prefix, end), false, 1)
        .await?;
      return Ok((Vec::new(), !probe.is_empty()));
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
        .scan_merged(
          txn.txn_id(),
          txn.start_ts(),
          (cursor, end.clone()),
          false,
          page_req,
        )
        .await?;
      let page_len = pair_li.len();
      let mut last_key = None;
      for (k, _) in pair_li {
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

  /// Looks up matching row handles within an explicit `shard` up to [`MAX_LOOKUP_HANDLES`].
  pub async fn lookup_in_shard<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    shard: &ShardKey,
    index: IndexId,
    key_li: &[Datum<'_>],
  ) -> RelResult<Vec<Handle>> {
    let (handles, has_more) = self
      .lookup_in_shard_bounded(txn, (table, index), shard, key_li, MAX_LOOKUP_HANDLES)
      .await?;
    if has_more {
      return Err(RelErr::Internal(Box::from(
        "index lookup exceeded handle limit; use bounded scan",
      )));
    }
    Ok(handles)
  }

  pub(super) fn cdc_mode_of(&self, table: TableId) -> CdcMode {
    self
      .state
      .borrow()
      .meta
      .static_map
      .get(&table)
      .map_or(CdcMode::Row, |schema| schema.cdc_mode)
  }
}

impl<S: KvStore + Clone> RelIndex for KvRelEngine<S> {
  async fn lookup<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    shard: &ShardKey,
    index: IndexId,
    key_li: &[Datum<'_>],
  ) -> RelResult<Vec<Handle>> {
    self.lookup_in_shard(txn, table, shard, index, key_li).await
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
      let kv_bounds = index_range_bounds(
        colocated,
        shard,
        table,
        index,
        (idx_meta.unique, fixed8),
        bounds,
      )?;
      let hit_li = self
        .scan_index_band(
          txn.txn_id(),
          txn.start_ts(),
          kv_bounds,
          range.reverse,
          range.limit,
        )
        .await?;
      return Ok(hit_li.into_iter().map(|h| Handle::new(h.handle)).collect());
    }

    let unique_bounds = index_range_bounds(colocated, shard, table, index, (true, fixed8), bounds)?;
    let mut hit_li = self
      .scan_index_band(
        txn.txn_id(),
        txn.start_ts(),
        unique_bounds,
        range.reverse,
        range.limit,
      )
      .await?;
    let null_bounds = index_range_bounds(colocated, shard, table, index, (false, fixed8), bounds)?;
    let null_hit_li = self
      .scan_index_band(
        txn.txn_id(),
        txn.start_ts(),
        null_bounds,
        range.reverse,
        range.limit,
      )
      .await?;
    if !null_hit_li.is_empty() {
      hit_li.extend(null_hit_li);
      hit_li.sort_by(|a, b| {
        let ord = a.key.cmp(&b.key).then_with(|| a.handle.cmp(&b.handle));
        if range.reverse { ord.reverse() } else { ord }
      });
      hit_li.truncate(range.limit);
    }
    Ok(hit_li.into_iter().map(|h| Handle::new(h.handle)).collect())
  }
}

impl<S: KvStore + Clone> RelAutoId for KvRelEngine<S> {
  async fn fetch_range<T: RelTxn>(
    &self,
    _txn: &mut T,
    table: TableId,
    col: ColId,
    budget: u32,
  ) -> RelResult<IdRange> {
    let (org_id, db_id) = {
      let state = self.state.borrow();
      state
        .meta
        .table_map
        .get(&table)
        .map_or((0, 0), |meta| (meta.org_id.get(), meta.db_id.get()))
    };
    let key = autoid_key_for(org_id, db_id, table, col);
    for _ in 0..MAX_AUTOID_CAS_ROUND {
      let mut kv_txn = self.kv.begin(None).await?;
      let cur_raw = kv_txn.get(&key, None).await?;
      let start = match &cur_raw {
        Some(bytes) => {
          let arr: [u8; 8] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| RelErr::TypeMismatch(Box::from("corrupt autoid watermark")))?;
          i64::from_be_bytes(arr)
        }
        None => 1,
      };
      let range = IdRange::new(start, budget)?;
      if budget == 0 {
        kv_txn.rollback().await?;
        return Ok(range);
      }
      let fence = self.kv.shard_fence(&key)?;
      let cond = if cur_raw.is_some() {
        WriteCond::IfPresent
      } else {
        WriteCond::IfAbsent
      };
      kv_txn.put_cond(key.clone(), range.end().to_be_bytes().to_vec(), cond)?;
      match kv_txn.commit(&[fence], None).await {
        Ok(_) => return Ok(range),
        Err(KvErr::Conflict | KvErr::AlreadyExists | KvErr::KeyNotFound) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Err(RelErr::Internal(Box::from(
      "autoid CAS retry budget exceeded",
    )))
  }
}
