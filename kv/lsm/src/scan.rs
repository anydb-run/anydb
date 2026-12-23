//! Bounded range and prefix scan execution with SST filter, upper-bound, and tombstone pruning.

use core::ops::Bound;

use anydb_cache_hybrid::BlockKey;
use anydb_kv_format::{DataBlock, EntryKind, SstFilterRef, SstIndexRef, SstMeta};
use anydb_spi_obj::ObjStore;
use hio_cache::BlockKind;
use hio_trait::FsExtDriver;
use ordkey::prefix_end;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::parse_key,
  replay::MemTable,
};

impl<O: ObjStore, D: FsExtDriver> LsmEngine<O, D> {
  /// Bounded forward or reverse scan across `[start, end)` (empty `end` means unbounded).
  pub async fn scan(
    &self,
    start: &[u8],
    end: &[u8],
    reverse: bool,
    limit: usize,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_inner(start, end, None, reverse, limit).await
  }

  /// Bounded forward or reverse prefix scan using explicit `prefix_end` upper bounds.
  pub async fn scan_prefix(
    &self,
    prefix: &[u8],
    reverse: bool,
    limit: usize,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let prefix_hint = if prefix.is_empty() {
      None
    } else {
      Some(prefix)
    };
    match prefix_end(prefix) {
      Some(end) => {
        self
          .scan_inner(prefix, &end, prefix_hint, reverse, limit)
          .await
      }
      None => {
        self
          .scan_inner(prefix, &[], prefix_hint, reverse, limit)
          .await
      }
    }
  }

  async fn scan_inner(
    &self,
    start: &[u8],
    end: &[u8],
    prefix_hint: Option<&[u8]>,
    reverse: bool,
    limit: usize,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if !end.is_empty() && start > end {
      return Err(LsmErr::InvalidRange);
    }
    if limit == 0 || (!end.is_empty() && start == end) {
      return Ok(Vec::new());
    }
    let mut merged: MemTable = MemTable::new();
    let sst_li = {
      let st = self.inner.state.borrow();
      merge_mem_range(&mut merged, &st.active, start, end);
      for imm in st.imm_li.iter().rev() {
        merge_mem_range(&mut merged, &imm.table, start, end);
      }
      let mut overlap: Vec<SstMeta> = st
        .manifest
        .sst_li
        .iter()
        .filter(|m| sst_overlaps(m, start, end))
        .cloned()
        .collect();
      overlap.reverse();
      overlap
    };

    for (idx, meta) in sst_li.iter().enumerate() {
      if scan_satisfied_by_upper_bound(&merged, &sst_li[idx..], reverse, limit) {
        break;
      }
      self
        .merge_sst_range(meta, start, end, prefix_hint, &mut merged)
        .await?;
    }

    let mut out = Vec::new();
    if reverse {
      for (k, v) in merged.into_iter().rev() {
        if let Some(val) = v {
          out.push((k, val));
          if out.len() >= limit {
            break;
          }
        }
      }
    } else {
      for (k, v) in merged {
        if let Some(val) = v {
          out.push((k, val));
          if out.len() >= limit {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  async fn merge_sst_range(
    &self,
    meta: &SstMeta,
    start: &[u8],
    end: &[u8],
    prefix_hint: Option<&[u8]>,
    merged: &mut MemTable,
  ) -> LsmResult<()> {
    let obj_key = parse_key(&meta.obj_key)?;
    let footer = self.fetch_footer(&obj_key, meta).await?;
    let filter_raw = self
      .inner
      .cache
      .fetch_block(
        &obj_key,
        BlockKey {
          shard_id: self.inner.cfg.shard_id,
          sst_id: meta.sst_id,
          block_off: footer.filter_off,
          block_len: footer.filter_len,
          block_kind: BlockKind::Filter,
        },
      )
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?;
    let filter = SstFilterRef::decode(&filter_raw)?;
    if let Some(prefix) = prefix_hint
      && !filter.may_contain_prefix(prefix)
    {
      return Ok(());
    }
    let lo = start.max(meta.min_key.as_slice());
    let hi = if end.is_empty() {
      meta.max_key.as_slice()
    } else {
      meta.max_key.as_slice().min(end)
    };
    if lo <= hi && !filter.may_have_range(lo, hi) {
      return Ok(());
    }

    let index_raw = self
      .inner
      .cache
      .fetch_block(
        &obj_key,
        BlockKey {
          shard_id: self.inner.cfg.shard_id,
          sst_id: meta.sst_id,
          block_off: footer.index_off,
          block_len: footer.index_len,
          block_kind: BlockKind::Index,
        },
      )
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?;
    let index = SstIndexRef::decode_checked(&index_raw)?;
    for i in 0..index.len() {
      let Some(entry) = index.get(i) else {
        continue;
      };
      if entry.last_key < start {
        continue;
      }
      if !end.is_empty() && entry.first_key >= end {
        break;
      }
      let block_raw = self
        .inner
        .cache
        .fetch_block(
          &obj_key,
          BlockKey {
            shard_id: self.inner.cfg.shard_id,
            sst_id: meta.sst_id,
            block_off: entry.handle.off,
            block_len: entry.handle.len,
            block_kind: BlockKind::Data,
          },
        )
        .await
        .map_err(|e| LsmErr::Cache(e.to_string().into()))?;
      let block = DataBlock::decode(&block_raw)?;
      for item in block.entry_li()? {
        if item.key.as_slice() < start {
          continue;
        }
        if !end.is_empty() && item.key.as_slice() >= end {
          break;
        }
        let val = match item.kind {
          EntryKind::Put => Some(item.val),
          EntryKind::Delete => None,
        };
        merged.entry(item.key).or_insert(val);
      }
    }
    Ok(())
  }
}

fn merge_mem_range(dst: &mut MemTable, src: &MemTable, start: &[u8], end: &[u8]) {
  let upper = if end.is_empty() {
    Bound::Unbounded
  } else {
    Bound::Excluded(end)
  };
  for (k, v) in src.range::<[u8], _>((Bound::Included(start), upper)) {
    dst.entry(k.clone()).or_insert_with(|| v.clone());
  }
}

fn scan_satisfied_by_upper_bound(
  merged: &MemTable,
  remaining_ssts: &[SstMeta],
  reverse: bool,
  limit: usize,
) -> bool {
  if reverse {
    let Some(rem_max) = remaining_ssts.iter().map(|m| m.max_key.as_slice()).max() else {
      return true;
    };
    let mut live_above = 0_usize;
    for (_, v) in merged.range::<[u8], _>((Bound::Excluded(rem_max), Bound::Unbounded)) {
      if v.is_some() {
        live_above += 1;
        if live_above >= limit {
          return true;
        }
      }
    }
    false
  } else {
    let Some(rem_min) = remaining_ssts.iter().map(|m| m.min_key.as_slice()).min() else {
      return true;
    };
    let mut live_below = 0_usize;
    for (_, v) in merged.range::<[u8], _>((Bound::Unbounded, Bound::Excluded(rem_min))) {
      if v.is_some() {
        live_below += 1;
        if live_below >= limit {
          return true;
        }
      }
    }
    false
  }
}

fn sst_overlaps(meta: &SstMeta, start: &[u8], end: &[u8]) -> bool {
  meta.max_key.as_slice() >= start && (end.is_empty() || meta.min_key.as_slice() < end)
}
