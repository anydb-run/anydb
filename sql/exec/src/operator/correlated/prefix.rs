use anydb_catalog::TableMeta;

use super::*;
use crate::scan::encode_pk_prefix_ordered;

/// Upper bound on distinct outer keys for batched full-primary-key probes.
pub const PREFIX_EXISTS_KEY_LIMIT: usize = 1 << 16;
/// Upper bound on distinct outer keys for serialized prefix-range probes.
///
/// A partial primary-key probe issues one range scan per distinct outer key, so
/// a large outer batch would serialize thousands of requests; falling back to a
/// single inner scan is cheaper beyond a small batch.
const PREFIX_EXISTS_RANGE_KEY_LIMIT: usize = 256;

/// Outer-driven primary-key probe state for a decorrelated `EXISTS`.
pub(crate) struct PkExistsProbe<B: KvClient = TiKvClient> {
  store: TableStore,
  txn: Rc<Mutex<SqlTxn<B>>>,
  projection: Vec<ColId>,
  inner_scan_residual: Option<Predicate>,
  outer_key_li: Vec<OuterKeyExpr>,
  point_key: bool,
  hit_cache: HashMap<Vec<u8>, bool>,
  payload_cache: HashMap<Vec<u8>, Vec<DataRow>>,
  disabled: bool,
}

impl<B: KvClient> PkExistsProbe<B> {
  pub(crate) fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    projection: Vec<ColId>,
    inner_scan_residual: Option<Predicate>,
    outer_key_li: Vec<OuterKeyExpr>,
    point_key: bool,
  ) -> Self {
    Self {
      store,
      txn,
      projection,
      inner_scan_residual,
      outer_key_li,
      point_key,
      hit_cache: HashMap::default(),
      payload_cache: HashMap::default(),
      disabled: false,
    }
  }

  pub(super) fn is_active(&self) -> bool {
    !self.disabled
  }

  pub(super) fn reset(&mut self) {
    self.hit_cache.clear();
    self.payload_cache.clear();
    self.disabled = false;
  }
}

/// Writes the enclosing-row stack for one outer row.
pub(super) fn fill_outer_stack(
  outer: Option<&OuterRowCell>,
  parent_outer: Option<&OuterRowCell>,
  row: &[OwnedDatum],
) {
  let Some(outer) = outer else {
    return;
  };
  let parent_len = parent_outer.map_or(0, |item| item.borrow().len());
  let mut stack = Vec::with_capacity(1usize.saturating_add(parent_len));
  stack.push(row.to_vec());
  if let Some(parent) = parent_outer {
    stack.extend(parent.borrow().iter().cloned());
  }
  *outer.borrow_mut() = stack;
}

/// Encodes one outer PK prefix tuple, returning `None` for a `NULL` or
/// unencodable key.
async fn encode_prefix_key<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  key_li: &[OuterKeyExpr],
  row: &[OwnedDatum],
  direct_outer: bool,
  point_key: bool,
  meta: &TableMeta,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<(Vec<u8>, Option<Handle>)>> {
  let mut owned_li: SmallVec<[OwnedDatum; 8]> = SmallVec::new();
  let mut ref_li: SmallVec<[&OwnedDatum; 8]> = SmallVec::with_capacity(key_li.len());
  if direct_outer {
    for key in key_li {
      let OuterKeyExpr::Col(col) = key else {
        return Ok(None);
      };
      let Some(value) = row.get(*col) else {
        return Ok(None);
      };
      if value.is_null() {
        return Ok(None);
      }
      ref_li.push(value);
    }
  } else {
    for key in key_li {
      let value = match key {
        OuterKeyExpr::Col(col) => match row.get(*col) {
          Some(value) => value.clone(),
          None => return Ok(None),
        },
        OuterKeyExpr::Expr(expr) => eval_row_async(ctx, |ctx| expr.eval_in(row, ctx)).await?,
      };
      if value.is_null() {
        return Ok(None);
      }
      owned_li.push(value);
    }
    ref_li.extend(owned_li.iter());
  }
  if point_key {
    let Some(handle) = encode_pk_handle_ordered(meta, &ref_li)? else {
      return Ok(None);
    };
    let bytes = handle.encode_handle();
    Ok(Some((bytes, Some(handle))))
  } else {
    let Some(prefix) = encode_pk_prefix_ordered(meta, &ref_li)? else {
      return Ok(None);
    };
    Ok(Some((prefix, None)))
  }
}

/// One distinct outer key gathered from a batch before probing.
struct ProbeKey {
  bytes: Vec<u8>,
  handle: Option<Handle>,
  cached: bool,
}

impl<B: KvClient> DecorrelatedExists<B> {
  /// Whether the prefix probe can still drive this EXISTS plan.
  pub(super) fn prefix_active(&self) -> bool {
    self
      .prefix_probe
      .as_ref()
      .is_some_and(|probe| probe.is_active())
  }

  /// Probes one outer batch by primary-key prefix ranges, returning `None`
  /// after disabling the probe when the distinct-key threshold is exceeded.
  pub(super) async fn probe_prefix_batch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    rows: &[DataRow],
    outer: Option<&OuterRowCell>,
    parent_outer: Option<&OuterRowCell>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<Vec<bool>>> {
    let DecorrelatedExists {
      prefix_probe,
      residual,
      payload_li,
      ..
    } = self;
    let Some(probe) = prefix_probe.as_mut() else {
      return Ok(None);
    };
    if probe.disabled {
      return Ok(None);
    }
    let residual = residual.as_ref();
    let payload_li = payload_li.as_slice();
    let PkExistsProbe {
      store,
      txn,
      projection,
      inner_scan_residual,
      outer_key_li,
      point_key,
      hit_cache,
      payload_cache,
      disabled,
    } = &mut **probe;
    let point_key = *point_key;
    let residual_mode = residual.is_some();
    let direct_outer = outer_key_li
      .iter()
      .all(|key| matches!(key, OuterKeyExpr::Col(_)));
    let meta = store.meta();
    let row_cnt = rows.len();
    let mut row_slot_li: Vec<Option<usize>> = vec![None; row_cnt];
    let mut key_map: HashMap<Vec<u8>, usize> = HashMap::default();
    let mut key_li: Vec<ProbeKey> = Vec::new();
    for (row_index, row) in rows.iter().enumerate() {
      ctx.tick(row_index)?;
      if !direct_outer || residual_mode {
        fill_outer_stack(outer, parent_outer, row);
      }
      let Some((key_bytes, handle_opt)) =
        encode_prefix_key(outer_key_li, row, direct_outer, point_key, meta, ctx).await?
      else {
        continue;
      };
      let idx = if let Some(&idx) = key_map.get(&key_bytes) {
        idx
      } else {
        let cached = if residual_mode {
          payload_cache.contains_key(&key_bytes)
        } else {
          hit_cache.contains_key(&key_bytes)
        };
        let idx = key_li.len();
        key_map.insert(key_bytes.clone(), idx);
        key_li.push(ProbeKey {
          bytes: key_bytes,
          handle: handle_opt,
          cached,
        });
        idx
      };
      row_slot_li[row_index] = Some(idx);
    }
    let uncached_cnt = key_li.iter().filter(|key| !key.cached).count();
    let cached_cnt = if residual_mode {
      payload_cache.len()
    } else {
      hit_cache.len()
    };
    let key_limit = if point_key {
      PREFIX_EXISTS_KEY_LIMIT
    } else {
      PREFIX_EXISTS_RANGE_KEY_LIMIT
    };
    if cached_cnt.saturating_add(uncached_cnt) > key_limit {
      *disabled = true;
      hit_cache.clear();
      payload_cache.clear();
      return Ok(None);
    }
    let mut fetch_idx_li = Vec::with_capacity(uncached_cnt);
    let mut unique_handle_li: Vec<Handle> = Vec::with_capacity(uncached_cnt);
    for (idx, key) in key_li.iter().enumerate() {
      if key.cached {
        continue;
      }
      fetch_idx_li.push(idx);
      if let Some(handle) = &key.handle {
        unique_handle_li.push(handle.clone());
      }
    }
    let mut fetched_li: Vec<Vec<DataRow>> = Vec::with_capacity(uncached_cnt);
    if uncached_cnt > 0 {
      let mut txn = ctx.race(txn.lock()).await?;
      if point_key {
        fetched_li = ctx
          .race(store.batch_get_projected_row_li(&mut txn, &unique_handle_li, projection))
          .await?
          .map_err(Error::from)?
          .into_iter()
          .map(|row_opt| row_opt.into_iter().collect())
          .collect();
      } else {
        for (step, &idx) in fetch_idx_li.iter().enumerate() {
          ctx.tick(step)?;
          let (begin, end) = PrefixRange::new(key_li[idx].bytes.as_slice()).into_bound();
          let row_li = ctx
            .race(store.scan_projected_row_li(
              &mut txn,
              (Some(begin.as_slice()), end.as_deref()),
              u32::MAX,
              projection,
            ))
            .await?
            .map_err(Error::from)?;
          fetched_li.push(row_li);
        }
      }
    }
    for (step, (key_idx, row_li)) in fetch_idx_li.into_iter().zip(fetched_li).enumerate() {
      ctx.tick(step)?;
      let mut kept = Vec::with_capacity(row_li.len());
      for inner_row in row_li {
        if let Some(pred) = inner_scan_residual.as_ref()
          && !pred.matches_in(&inner_row, ctx)?
        {
          continue;
        }
        kept.push(inner_row);
      }
      let key_bytes = key_li[key_idx].bytes.clone();
      if residual_mode {
        let mut payload_rows: Vec<DataRow> = Vec::with_capacity(kept.len());
        for inner_row in kept {
          let mut payload = Vec::with_capacity(payload_li.len());
          for expr in payload_li {
            payload.push(eval_row_async(ctx, |ctx| expr.eval_in(&inner_row, ctx)).await?);
          }
          payload_rows.push(payload);
        }
        payload_cache.insert(key_bytes, payload_rows);
      } else {
        hit_cache.insert(key_bytes, !kept.is_empty());
      }
    }
    if !residual_mode {
      let chunk_hit_li: Vec<bool> = key_li
        .iter()
        .map(|key| hit_cache.get(&key.bytes).copied().unwrap_or(false))
        .collect();
      let hits = row_slot_li
        .into_iter()
        .map(|slot| slot.is_some_and(|idx| chunk_hit_li[idx]))
        .collect();
      return Ok(Some(hits));
    }
    let Some(residual) = residual else {
      return Ok(None);
    };
    let mut groups: Vec<SmallVec<[usize; 1]>> = vec![SmallVec::new(); key_li.len()];
    for (row_index, slot) in row_slot_li.into_iter().enumerate() {
      if let Some(idx) = slot {
        groups[idx].push(row_index);
      }
    }
    let mut hits = vec![false; row_cnt];
    for (key_idx, group) in groups.into_iter().enumerate() {
      if group.is_empty() {
        continue;
      }
      let Some(payload_rows) = payload_cache.get(&key_li[key_idx].bytes) else {
        continue;
      };
      if payload_rows.is_empty() {
        continue;
      }
      for row_index in group {
        fill_outer_stack(outer, parent_outer, &rows[row_index]);
        let mut hit = false;
        for (step, payload) in payload_rows.iter().enumerate() {
          ctx.tick(step)?;
          if residual.matches_in(payload, ctx)? {
            hit = true;
            break;
          }
        }
        hits[row_index] = hit;
      }
    }
    Ok(Some(hits))
  }
}
