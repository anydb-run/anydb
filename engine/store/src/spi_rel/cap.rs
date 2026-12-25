//! Capability trait implementations (`RelIndex`, `RelAutoId`, `RelCdc`) for [`KvRelEngine`].

use std::collections::BTreeMap;

use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_rel::{
  CdcMode, Handle, IdRange, IndexRange, RelAutoId, RelErr, RelIndex, RelResult, RelTxn,
};
use anydb_spi_type::{ColId, Datum, IndexId, TableId, Tso};

use super::{
  KvRelEngine,
  codec::has_null_datum,
  key::{
    DecodedKey, decode_kv_key, index_prefix, non_unique_key_prefix, prefix_upper,
    try_encode_spi_key_col, unique_index_key,
  },
};

type KvEntry = (Vec<u8>, Vec<u8>);

const AUTOID_PREFIX: u8 = b'a';

fn autoid_key(table: TableId, col: ColId) -> Vec<u8> {
  let mut key = Vec::with_capacity(13);
  key.push(AUTOID_PREFIX);
  key.extend_from_slice(&table.get().to_be_bytes());
  key.extend_from_slice(&col.get().to_be_bytes());
  key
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
    let range = if reverse {
      KeyRange::reverse(start.clone(), end.clone(), usize::MAX)
    } else {
      KeyRange::forward(start.clone(), end.clone(), usize::MAX)
    };
    let committed = self.kv.scan(&range, Some(read_ts.get()), None).await?;
    let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for pair in committed {
      merged.insert(pair.key, pair.val);
    }
    if let Some(overlay) = self.state.borrow().overlay_map.get(&read_ts) {
      for (key, val_opt) in &overlay.write_map {
        let in_start = key.as_slice() >= start.as_slice();
        let in_end = end.is_empty() || key.as_slice() < end.as_slice();
        if in_start && in_end {
          match val_opt {
            Some(v) => {
              merged.insert(key.clone(), v.clone());
            }
            None => {
              merged.remove(key);
            }
          }
        }
      }
    }
    let out = if reverse {
      merged.into_iter().rev().take(limit).collect()
    } else {
      merged.into_iter().take(limit).collect()
    };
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
    let (meta, shard_li) = {
      let state = self.state.borrow();
      (state.table_meta(table)?, state.shard_li_for(table))
    };
    let idx_meta = meta
      .index(index)
      .ok_or_else(|| RelErr::NotFound(format!("index {index} on table {table}").into()))?;
    let mut key_bytes = Vec::new();
    try_encode_spi_key_col(key_li, &mut key_bytes)?;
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
          .scan_merged(txn.start_ts(), prefix, end, false, usize::MAX)
          .await?;
        for (k, _) in pair_li {
          match decode_kv_key(&k)? {
            Some(DecodedKey::Index { handle, .. }) => out.push(Handle::new(handle)),
            Some(_) | None => {
              return Err(RelErr::Internal(Box::from(
                "unexpected non-index key in non-unique index scan",
              )));
            }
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
    let meta = self.state.borrow().table_meta(table)?;
    let prefix = index_prefix(meta.is_colocated(), range.shard.as_slice(), table, index)?;
    let mut start = prefix.clone();
    if !range.start.is_empty() {
      start.push(b'n');
      start.extend_from_slice(&range.start);
    }
    let end = if range.end.is_empty() {
      prefix_upper(&prefix)?
    } else {
      let mut upper = prefix;
      upper.push(b'n');
      upper.extend_from_slice(&range.end);
      upper
    };
    let pair_li = self
      .scan_merged(txn.start_ts(), start, end, range.reverse, range.limit)
      .await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (k, v) in pair_li {
      match decode_kv_key(&k)? {
        Some(DecodedKey::Index { handle, .. }) => {
          if handle.is_empty() {
            out.push(Handle::new(v));
          } else {
            out.push(Handle::new(handle));
          }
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
