//! Capability trait implementations (`RelIndex`, `RelAutoId`, `RelCdc`) for [`KvRelEngine`].

use std::{cmp::Ordering, ops::Bound};

use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_rel::{
  CdcMode, Handle, IdRange, IndexRange, RelAutoId, RelErr, RelIndex, RelResult, RelTxn, ShardKey,
  TableMeta,
};
use anydb_spi_type::{ColId, Datum, IndexId, TableId, TenantId, Tso};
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

const AUTOID_PREFIX: u8 = b'a';
const LOOKUP_SCAN_PAGE: usize = 1_024;

struct DecodedIndexHit {
  key: Vec<u8>,
  handle: Vec<u8>,
}

fn autoid_key(table: TableId, col: ColId) -> Vec<u8> {
  let mut key = Vec::with_capacity(13);
  key.push(AUTOID_PREFIX);
  key.extend_from_slice(&table.get().to_be_bytes());
  key.extend_from_slice(&col.get().to_be_bytes());
  key
}

fn resolve_lookup_shard(
  meta: &TableMeta,
  idx_col_li: &[ColId],
  key_li: &[Datum<'_>],
  tenant: TenantId,
) -> ShardKey {
  if !meta.is_colocated() {
    return ShardKey::empty();
  }
  if meta.shard_by.len() == 1 && idx_col_li.first() == Some(&meta.shard_by[0]) {
    match key_li.first() {
      Some(Datum::Uint8(v)) => return ShardKey::from_u64(*v),
      Some(Datum::Int8(v)) if *v >= 0 => return ShardKey::from_u64(*v as u64),
      _ => {}
    }
  }
  ShardKey::from_u64(tenant.get())
}

impl<S: KvStore + Clone> KvRelEngine<S> {
  async fn get_merged(&self, read_ts: Tso, key: &[u8]) -> RelResult<Option<Vec<u8>>> {
    if let Some(overlay) = self.state.borrow().overlay_map.get(&read_ts)
      && let Some(val_opt) = overlay.write_map.get(key)
    {
      return Ok(val_opt.clone());
    }
    Ok(self.kv.get(key, Some(read_ts.get()), None).await?)
  }

  async fn scan_merged(
    &self,
    read_ts: Tso,
    start: Vec<u8>,
    end: Vec<u8>,
    reverse: bool,
    limit: usize,
  ) -> RelResult<Vec<KvEntry>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let mut overlay_hits: Vec<OverlayEntry> = Vec::new();
    let mut delete_count: usize = 0;
    if (end.is_empty() || start.as_slice() < end.as_slice())
      && let Some(overlay) = self.state.borrow().overlay_map.get(&read_ts)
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
    read_ts: Tso,
    bounds: (Vec<u8>, Vec<u8>),
    reverse: bool,
    limit: usize,
  ) -> RelResult<Vec<DecodedIndexHit>> {
    let pair_li = self
      .scan_merged(read_ts, bounds.0, bounds.1, reverse, limit)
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

  /// Looks up matching row handles within an explicit `shard` without any shard registry.
  pub async fn lookup_in_shard<T: RelTxn>(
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
    let mut key_bytes = Vec::new();
    try_encode_spi_key_col(key_li, &mut key_bytes)?;
    let colocated = meta.is_colocated();
    if idx_meta.unique && (idx_meta.null_not_distinct || !has_null_datum(key_li)) {
      let ukey = unique_index_key(colocated, shard.as_slice(), table, index, &key_bytes)?;
      let mut out = Vec::new();
      if let Some(handle_raw) = self.get_merged(txn.start_ts(), ukey.as_slice()).await? {
        out.push(Handle::new(handle_raw));
      }
      return Ok(out);
    }
    let prefix = non_unique_key_prefix(colocated, shard.as_slice(), table, index, &key_bytes)?;
    let end = prefix_upper(&prefix)?;
    let mut cursor = prefix;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .scan_merged(txn.start_ts(), cursor, end.clone(), false, LOOKUP_SCAN_PAGE)
        .await?;
      let page_len = pair_li.len();
      let mut last_key = None;
      for (k, _) in pair_li {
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
      if page_len < LOOKUP_SCAN_PAGE {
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
    Ok(out)
  }

  pub(super) fn cdc_mode_of(&self, table: TableId) -> CdcMode {
    self
      .state
      .borrow()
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
    index: IndexId,
    key_li: &[Datum<'_>],
  ) -> RelResult<Vec<Handle>> {
    let shard = {
      let state = self.state.borrow();
      let meta = state.table_meta(table)?;
      let idx_meta = meta
        .index(index)
        .ok_or_else(|| RelErr::NotFound(format!("index {index} on table {table}").into()))?;
      resolve_lookup_shard(
        &meta,
        &idx_meta.key_col_li,
        key_li,
        txn.schema_fence().tenant,
      )
    };
    self
      .lookup_in_shard(txn, table, &shard, index, key_li)
      .await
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
      let kv_bounds = index_range_bounds(colocated, shard, table, index, idx_meta.unique, bounds)?;
      let hit_li = self
        .scan_index_band(txn.start_ts(), kv_bounds, range.reverse, range.limit)
        .await?;
      return Ok(hit_li.into_iter().map(|h| Handle::new(h.handle)).collect());
    }

    let unique_bounds = index_range_bounds(colocated, shard, table, index, true, bounds)?;
    let mut hit_li = self
      .scan_index_band(txn.start_ts(), unique_bounds, range.reverse, range.limit)
      .await?;
    let null_bounds = index_range_bounds(colocated, shard, table, index, false, bounds)?;
    let null_hit_li = self
      .scan_index_band(txn.start_ts(), null_bounds, range.reverse, range.limit)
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
    let has_cap = self.state.borrow().autoid_map.contains_key(&(table, col));
    if has_cap {
      return self
        .state
        .borrow_mut()
        .check_autoid_budget(table, col, budget);
    }
    let key = autoid_key(table, col);
    for _ in 0..8 {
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
        return Ok(range);
      }
      let fence = self.kv.shard_fence(&key)?;
      kv_txn.put(key.clone(), range.end().to_be_bytes().to_vec())?;
      match kv_txn.commit(&[fence], None).await {
        Ok(_) => return Ok(range),
        Err(anydb_spi_kv::KvErr::Conflict | anydb_spi_kv::KvErr::AlreadyExists) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Err(RelErr::Internal(Box::from(
      "autoid CAS retry budget exceeded",
    )))
  }
}
