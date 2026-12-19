use anydb_catalog::TableMeta;

use super::*;
use crate::scan::encode_pk_prefix_ordered;

/// Upper bound on distinct outer keys for batched full-primary-key probes.
pub const PREFIX_EXISTS_KEY_LIMIT: usize = 1 << 16;
/// Upper bound on distinct outer keys per partial primary-key probe chunk.
///
/// A partial primary-key probe issues one range scan per distinct outer key, so
/// larger outer batches are split into bounded chunks instead of falling back
/// to an unbounded inner scan that does not fit `work_mem`.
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
    }
  }

  pub(super) fn reset(&mut self) {
    self.hit_cache.clear();
    self.payload_cache.clear();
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
}

/// Shared row context for evaluating one residual predicate over payloads.
struct ProbeResidual<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient> {
  rows: &'a [DataRow],
  residual: &'a Predicate,
  outer: Option<&'a OuterRowCell>,
  parent_outer: Option<&'a OuterRowCell>,
  ctx: &'a ExecContext<D, P, B>,
}

impl<D: SqlDialect, P: SysViewHostSpi, B: KvClient> ProbeResidual<'_, D, P, B> {
  /// Evaluates one residual predicate over payload rows for every outer row
  /// sharing one correlation key.
  fn apply(
    &self,
    group_row_li: &[usize],
    payload_rows: &[DataRow],
    hits: &mut [bool],
  ) -> Result<()> {
    if payload_rows.is_empty() {
      return Ok(());
    }
    for &row_index in group_row_li {
      fill_outer_stack(
        self.outer,
        self.parent_outer,
        &self.rows[row_index],
      );
      let mut hit = false;
      for (step, payload) in payload_rows.iter().enumerate() {
        self.ctx.tick(step)?;
        if self.residual.matches_in(payload, self.ctx)? {
          hit = true;
          break;
        }
      }
      hits[row_index] = hit;
    }
    Ok(())
  }
}

impl<B: KvClient> DecorrelatedExists<B> {
  /// Whether the prefix probe can drive this EXISTS plan.
  pub(super) fn prefix_active(&self) -> bool {
    self.prefix_probe.is_some()
  }

  /// Probes one outer batch by primary-key point lookups or prefix ranges.
  ///
  /// Uncached keys are split into bounded chunks so a large outer batch never
  /// falls back to a full inner-table scan that can exceed `work_mem`.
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
    let residual = residual.as_ref();
    let residual_mode = residual.is_some();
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
    } = &mut **probe;
    let point_key = *point_key;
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
        let idx = key_li.len();
        key_map.insert(key_bytes.clone(), idx);
        key_li.push(ProbeKey {
          bytes: key_bytes,
          handle: handle_opt,
        });
        idx
      };
      row_slot_li[row_index] = Some(idx);
    }
    let key_limit = if point_key {
      PREFIX_EXISTS_KEY_LIMIT
    } else {
      PREFIX_EXISTS_RANGE_KEY_LIMIT
    };
    let mut hits = vec![false; row_cnt];
    let mut key_hit_li = vec![false; key_li.len()];
    let mut group_li: Vec<SmallVec<[usize; 1]>> = Vec::new();
    if residual_mode {
      group_li = vec![SmallVec::new(); key_li.len()];
      for (row_index, slot) in row_slot_li.iter().enumerate() {
        if let Some(idx) = *slot {
          group_li[idx].push(row_index);
        }
      }
    }
    let mut uncached_idx_li = Vec::new();
    for (idx, key) in key_li.iter().enumerate() {
      if residual_mode {
        let Some(residual) = residual else {
          return Ok(None);
        };
        if let Some(payload_rows) = payload_cache.get(&key.bytes) {
          ProbeResidual {
            rows,
            residual,
            outer,
            parent_outer,
            ctx: &*ctx,
          }
          .apply(&group_li[idx], payload_rows, &mut hits)?;
        } else {
          uncached_idx_li.push(idx);
        }
      } else if let Some(&hit) = hit_cache.get(&key.bytes) {
        key_hit_li[idx] = hit;
      } else {
        uncached_idx_li.push(idx);
      }
    }
    if !uncached_idx_li.is_empty() {
      for chunk in uncached_idx_li.chunks(key_limit) {
        let mut fetched_li: Vec<(usize, Vec<DataRow>)> = Vec::with_capacity(chunk.len());
        {
          let mut txn = ctx.race(txn.lock()).await?;
          if point_key {
            let mut handle_li: Vec<Handle> = Vec::with_capacity(chunk.len());
            for &idx in chunk {
              let Some(handle) = key_li[idx].handle.as_ref() else {
                return Ok(None);
              };
              handle_li.push(handle.clone());
            }
            let raw_li = ctx
              .race(store.batch_get_projected_row_li(&mut txn, &handle_li, projection))
              .await?
              .map_err(Error::from)?;
            for (&idx, row_opt) in chunk.iter().zip(raw_li) {
              fetched_li.push((idx, row_opt.into_iter().collect()));
            }
          } else {
            let mut range_li = Vec::with_capacity(chunk.len());
            for &idx in chunk {
              let (begin, end) = PrefixRange::new(key_li[idx].bytes.as_slice()).into_bound();
              range_li.push((Some(begin), end));
            }
            let bound_li: Vec<_> = range_li
              .iter()
              .map(|(begin, end)| (begin.as_deref(), end.as_deref()))
              .collect();
            let row_li_li = ctx
              .race(store.scan_projected_row_range_li(
                &mut txn,
                &bound_li,
                u32::MAX,
                projection,
              ))
              .await?
              .map_err(Error::from)?;
            for (&idx, row_li) in chunk.iter().zip(row_li_li) {
              fetched_li.push((idx, row_li));
            }
          }
        }
        let cache_len = if residual_mode {
          payload_cache.len()
        } else {
          hit_cache.len()
        };
        if cache_len.saturating_add(chunk.len()) > key_limit {
          hit_cache.clear();
          payload_cache.clear();
        }
        for (key_idx, row_li) in fetched_li {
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
            let Some(residual) = residual else {
              return Ok(None);
            };
            let mut payload_rows: Vec<DataRow> = Vec::with_capacity(kept.len());
            for inner_row in kept {
              let mut payload = Vec::with_capacity(payload_li.len());
              for expr in payload_li {
                payload.push(eval_row_async(ctx, |ctx| expr.eval_in(&inner_row, ctx)).await?);
              }
              payload_rows.push(payload);
            }
            ProbeResidual {
              rows,
              residual,
              outer,
              parent_outer,
              ctx: &*ctx,
            }
            .apply(&group_li[key_idx], &payload_rows, &mut hits)?;
            payload_cache.insert(key_bytes, payload_rows);
          } else {
            let hit = !kept.is_empty();
            key_hit_li[key_idx] = hit;
            hit_cache.insert(key_bytes, hit);
          }
        }
      }
    }
    if !residual_mode {
      for (row_index, slot) in row_slot_li.into_iter().enumerate() {
        hits[row_index] = slot.is_some_and(|idx| key_hit_li[idx]);
      }
    }
    Ok(Some(hits))
  }
}
