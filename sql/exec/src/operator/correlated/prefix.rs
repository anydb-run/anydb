use anydb_catalog::TableMeta;

use super::*;
use crate::scan::encode_pk_prefix_ordered;
use super::exists::{TwoDistinctState, exists_ne_outer_col, init_decorrelated_exists};
use super::key::direct_col_slot;
use super::plan::*;

/// Inline encoded primary-key prefix (`l_orderkey` is 9 bytes, keeping the
/// common single-column key off the heap).
type PrefixKey = SmallVec<[u8; 16]>;

/// Upper bound on distinct outer keys for batched full-primary-key probes.
pub const PREFIX_EXISTS_KEY_LIMIT: usize = 1 << 16;
/// Upper bound on rows decoded from one prefix range page.
const PREFIX_EXISTS_PAGE_ROW_LIMIT: usize = 256;
/// Conservative minimum row size used to size the first range page.
const PREFIX_EXISTS_ROW_BYTE_FLOOR: usize = 64;
/// Initial row estimate before the first page reports the projected width.
///
/// Sized so tiny budgets (`4 KiB`) still start at 1 range / 1 row while larger
/// budgets scale fanout smoothly with `work_mem / row_byte`.
const PREFIX_EXISTS_ROW_BYTE_GUESS: usize = 16 << 10;

/// Computes the partial-key probe chunk limit from the active memory budget
/// and measured row width.
fn range_key_limit(budget: usize, max_row_byte: usize) -> usize {
  let row_byte = assumed_row_byte(max_row_byte);
  (budget / row_byte).clamp(1, PREFIX_EXISTS_PAGE_ROW_LIMIT)
}

/// Computes the dynamic adaptive switch threshold for non-point prefix probes.
///
/// Returns `None` when the active budget cannot comfortably hold a hash table
/// alongside probe buffers. Otherwise scales the break-even key count with the
/// number of estimated rows fitting in half of `budget` (leaving headroom for
/// probe buffers, bounded by one page floor and the global point-key cap).
fn adaptive_hash_switch_threshold(budget: usize) -> Option<usize> {
  let min_hash_budget = PREFIX_EXISTS_ROW_BYTE_FLOOR.saturating_mul(PREFIX_EXISTS_KEY_LIMIT);
  if budget < min_hash_budget {
    return None;
  }
  // Anchor the switch threshold on `PREFIX_EXISTS_ROW_BYTE_GUESS` rather than
  // tiny measured row widths so narrow tables switch promptly to `HashExists`
  // instead of inflating the threshold to `PREFIX_EXISTS_KEY_LIMIT`.
  let rows_in_budget = (budget / PREFIX_EXISTS_ROW_BYTE_GUESS).max(1);
  Some(rows_in_budget.clamp(PREFIX_EXISTS_PAGE_ROW_LIMIT, PREFIX_EXISTS_KEY_LIMIT))
}

/// Direct `payload[payload_col] <> outer[outer_col]` specification.
#[derive(Clone, Copy)]
struct TwoDistinctSpec {
  payload_col: usize,
  outer_col: usize,
}

fn two_distinct_spec(
  residual: Option<&Predicate>,
  payload_li: &[ScalarExpr],
) -> Option<TwoDistinctSpec> {
  if payload_li.len() != 1 {
    return None;
  }
  let payload_col = direct_col_slot(&payload_li[0])?;
  let outer_col = exists_ne_outer_col(residual?, 1)?;
  Some(TwoDistinctSpec {
    payload_col,
    outer_col,
  })
}

#[inline]
fn two_distinct_hit(
  state: Option<&TwoDistinctState>,
  outer_row: &[OwnedDatum],
  outer_col: usize,
) -> bool {
  let Some(outer_val) = outer_row.get(outer_col) else {
    return false;
  };
  if outer_val.is_null() {
    return false;
  }
  state.is_some_and(|item| item.matches_ne(outer_val))
}

#[inline]
fn apply_two_distinct_group(
  group: &[usize],
  rows: &[DataRow],
  state: Option<&TwoDistinctState>,
  outer_col: usize,
  hits: &mut [bool],
) {
  for &row_index in group {
    hits[row_index] = two_distinct_hit(state, &rows[row_index], outer_col);
  }
}

#[inline]
fn update_two_distinct_from_rows(
  state: &mut Option<TwoDistinctState>,
  rows: Vec<Vec<OwnedDatum>>,
  payload_col: usize,
) -> bool {
  for mut row in rows {
    if payload_col >= row.len() {
      continue;
    }
    let value = row.swap_remove(payload_col);
    if value.is_null() {
      continue;
    }
    match state {
      None => *state = Some(TwoDistinctState::One(value)),
      Some(existing) => {
        if existing.push_owned(value) {
          return true;
        }
      }
    }
  }
  matches!(state, Some(TwoDistinctState::Many))
}

#[inline]
fn cache_two_distinct(
  cache: &mut HashMap<PrefixKey, Option<TwoDistinctState>>,
  key: &PrefixKey,
  state: Option<TwoDistinctState>,
) {
  if cache.len() >= PREFIX_EXISTS_KEY_LIMIT && !cache.contains_key(key.as_slice()) {
    cache.clear();
  }
  cache.insert(key.clone(), state);
}

/// Outer-driven primary-key probe state for a decorrelated `EXISTS`.
pub(crate) struct PkExistsProbe<B: KvClient = TiKvClient> {
  store: TableStore,
  txn: Rc<Mutex<SqlTxn<B>>>,
  projection: Vec<ColId>,
  inner_scan_residual: Option<Predicate>,
  outer_key_li: Vec<OuterKeyExpr>,
  point_key: bool,
  max_row_byte: usize,
  hit_cache: HashMap<PrefixKey, bool>,
  two_distinct_cache: HashMap<PrefixKey, Option<TwoDistinctState>>,
  /// Distinct non-point outer keys seen across batches, capped at the dynamic
  /// adaptive threshold so cache eviction cannot reset the count.
  seen_key_set: HashSet<PrefixKey>,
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
      max_row_byte: 0,
      hit_cache: HashMap::default(),
      two_distinct_cache: HashMap::default(),
      seen_key_set: HashSet::default(),
    }
  }

  pub(super) fn reset(&mut self) {
    self.max_row_byte = 0;
    self.hit_cache.clear();
    self.two_distinct_cache.clear();
    self.seen_key_set.clear();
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
) -> Result<Option<(PrefixKey, Option<Handle>)>> {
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
    let bytes = PrefixKey::from_vec(handle.encode_handle());
    Ok(Some((bytes, Some(handle))))
  } else {
    let Some(prefix) = encode_pk_prefix_ordered(meta, &ref_li)? else {
      return Ok(None);
    };
    Ok(Some((PrefixKey::from_vec(prefix), None)))
  }
}

/// One distinct outer key gathered from a batch before probing.
struct ProbeKey {
  bytes: PrefixKey,
  handle: Option<Handle>,
}

/// One prefix range continuing from the next page cursor.
struct PendingRange {
  key_idx: usize,
  cursor: Vec<u8>,
  end: Option<Vec<u8>>,
  two_distinct: Option<TwoDistinctState>,
}

/// One fetched full-primary-key point probe result.
type PointFetch = (usize, Option<Vec<OwnedDatum>>);
/// One borrowed prefix continuation page bound.
type PageBound<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

/// Keeps only rows that pass the pushed-down local scan predicate.
fn filter_page_row_li<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  rows: Vec<Vec<OwnedDatum>>,
  local_pred: Option<&Predicate>,
  ctx: &ExecContext<D, P, B>,
) -> Result<Vec<Vec<OwnedDatum>>> {
  let Some(local_pred) = local_pred else {
    return Ok(rows);
  };
  let mut kept = Vec::with_capacity(rows.len());
  for (step, row) in rows.into_iter().enumerate() {
    ctx.tick(step)?;
    if local_pred.matches_in(&row, ctx)? {
      kept.push(row);
    }
  }
  Ok(kept)
}

/// Builds compact residual payload rows for one decoded page.
async fn build_payload_rows<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  payload_li: &[ScalarExpr],
  rows: &[Vec<OwnedDatum>],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Vec<Vec<OwnedDatum>>> {
  let mut payload_rows = Vec::with_capacity(rows.len());
  for (step, inner_row) in rows.iter().enumerate() {
    ctx.tick(step)?;
    let mut payload = Vec::with_capacity(payload_li.len());
    for expr in payload_li {
      payload.push(eval_row_async(ctx, |ctx| expr.eval_in(inner_row, ctx)).await?);
    }
    payload_rows.push(payload);
  }
  Ok(payload_rows)
}

fn assumed_row_byte(max_row_byte: usize) -> usize {
  if max_row_byte == 0 {
    PREFIX_EXISTS_ROW_BYTE_GUESS
  } else {
    max_row_byte.max(PREFIX_EXISTS_ROW_BYTE_FLOOR)
  }
}

/// Chooses how many active prefix ranges share one byte-bounded page.
fn page_range_limit(budget: usize, max_row_byte: usize, pending: usize) -> usize {
  range_key_limit(budget, max_row_byte).min(pending.max(1))
}

/// Chooses the row cap of each range page within its shared byte budget.
fn page_row_limit(budget: usize, max_row_byte: usize, range_cnt: usize) -> u32 {
  let row_byte = assumed_row_byte(max_row_byte);
  let range_cnt = range_cnt.max(1);
  let per_range_byte = (budget / range_cnt).max(1);
  let fit = (per_range_byte / row_byte).clamp(1, PREFIX_EXISTS_PAGE_ROW_LIMIT);
  u32::try_from(fit).unwrap_or(PREFIX_EXISTS_PAGE_ROW_LIMIT as u32)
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

  /// Whether a hash-decorrelated table is already initialized.
  pub(super) fn hash_ready(&self) -> bool {
    self.int_table.is_some() || self.set.is_some() || self.row_map.is_some()
  }

  /// Probes one outer batch by primary-key point lookups or prefix ranges.
  ///
  /// Non-point prefix probes track cumulative distinct outer keys across
  /// batches and switch to `HashExists` once past the budget-derived threshold,
  /// returning `Ok(None)` when the switch succeeds.
  pub(super) async fn probe_prefix_batch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    rows: &[DataRow],
    outer: Option<&OuterRowCell>,
    parent_outer: Option<&OuterRowCell>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<Vec<bool>>> {
    let row_cnt = rows.len();
    if self.prefix_probe.is_none() {
      return Ok(None);
    }
    if row_cnt == 0 {
      return Ok(Some(Vec::new()));
    }
    let budget = ctx.work_mem.min(ctx.spill_budget()).max(1);
    let residual_mode = self.residual.is_some();
    let td_spec = two_distinct_spec(self.residual.as_ref(), self.payload_li.as_slice());
    let has_inner = self.inner.is_some();
    let switch_threshold = if has_inner && !self.hash_fallback_disabled {
      adaptive_hash_switch_threshold(budget)
    } else {
      None
    };
    let mut row_slot_li: Vec<Option<usize>> = vec![None; row_cnt];
    let mut key_map: HashMap<PrefixKey, usize> = HashMap::with_capacity(row_cnt);
    let mut key_li: Vec<ProbeKey> = Vec::with_capacity(row_cnt);
    let mut should_switch;
    {
      let Some(probe) = self.prefix_probe.as_mut() else {
        return Ok(None);
      };
      let point_key = probe.point_key;
      let direct_outer = probe
        .outer_key_li
        .iter()
        .all(|key| matches!(key, OuterKeyExpr::Col(_)));
      let need_outer_stack = !direct_outer || (residual_mode && td_spec.is_none());
      let meta = probe.store.meta();
      let mut track_adaptive =
        !point_key && switch_threshold.is_some_and(|limit| self.seen_prefix_key_cnt <= limit);
      should_switch =
        !point_key && switch_threshold.is_some_and(|limit| self.seen_prefix_key_cnt > limit);
      for (row_index, row) in rows.iter().enumerate() {
        ctx.tick(row_index)?;
        if need_outer_stack {
          fill_outer_stack(outer, parent_outer, row);
        }
        let Some((key_bytes, handle_opt)) =
          encode_prefix_key(&probe.outer_key_li, row, direct_outer, point_key, meta, ctx).await?
        else {
          continue;
        };
        if track_adaptive && probe.seen_key_set.insert(key_bytes.clone()) {
          self.seen_prefix_key_cnt = self.seen_prefix_key_cnt.saturating_add(1);
          if switch_threshold.is_some_and(|limit| self.seen_prefix_key_cnt > limit) {
            track_adaptive = false;
            should_switch = true;
          }
        }
        let idx = if let Some(&idx) = key_map.get(key_bytes.as_slice()) {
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
      if should_switch {
        probe.seen_key_set = HashSet::default();
      }
    }
    if should_switch {
      match init_decorrelated_exists(self, ctx).await {
        Ok(()) => {
          self.prefix_probe = None;
          return Ok(None);
        }
        Err(Error::WorkMemExceeded) => {
          self.hash_fallback_disabled = true;
        }
        Err(err) => return Err(err),
      }
    }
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
    let payload_li = payload_li.as_slice();
    let PkExistsProbe {
      store,
      txn,
      projection,
      inner_scan_residual,
      point_key,
      max_row_byte,
      hit_cache,
      two_distinct_cache,
      ..
    } = &mut **probe;
    let point_key = *point_key;
    let key_limit = if point_key {
      PREFIX_EXISTS_KEY_LIMIT
    } else {
      range_key_limit(budget, *max_row_byte)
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
    let mut uncached_idx_li = Vec::with_capacity(key_li.len());
    for idx in 0..key_li.len() {
      if let Some(spec) = td_spec {
        if let Some(cached) = two_distinct_cache.get(key_li[idx].bytes.as_slice()) {
          apply_two_distinct_group(
            &group_li[idx],
            rows,
            cached.as_ref(),
            spec.outer_col,
            &mut hits,
          );
        } else {
          uncached_idx_li.push(idx);
        }
      } else if residual_mode {
        uncached_idx_li.push(idx);
      } else if let Some(&hit) = hit_cache.get(key_li[idx].bytes.as_slice()) {
        key_hit_li[idx] = hit;
      } else {
        uncached_idx_li.push(idx);
      }
    }
    for chunk in uncached_idx_li.chunks(key_limit) {
      if !residual_mode && hit_cache.len().saturating_add(chunk.len()) > key_limit {
        hit_cache.clear();
      }
      if point_key {
        let mut fetched_li: Vec<PointFetch> = Vec::with_capacity(chunk.len());
        {
          let mut txn = ctx.race(txn.lock()).await?;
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
            fetched_li.push((idx, row_opt));
          }
        }
        for (key_idx, row_opt) in fetched_li {
          let page_rows: Vec<Vec<OwnedDatum>> = row_opt.into_iter().collect();
          let kept = filter_page_row_li(page_rows, inner_scan_residual.as_ref(), ctx)?;
          if let Some(spec) = td_spec {
            let mut state = None;
            let _ = update_two_distinct_from_rows(&mut state, kept, spec.payload_col);
            apply_two_distinct_group(
              &group_li[key_idx],
              rows,
              state.as_ref(),
              spec.outer_col,
              &mut hits,
            );
            cache_two_distinct(two_distinct_cache, &key_li[key_idx].bytes, state);
          } else if residual_mode {
            let Some(residual) = residual else {
              return Ok(None);
            };
            let payload_rows = build_payload_rows(payload_li, &kept, ctx).await?;
            ProbeResidual {
              rows,
              residual,
              outer,
              parent_outer,
              ctx: &*ctx,
            }
            .apply(&group_li[key_idx], &payload_rows, &mut hits)?;
          } else {
            let hit = !kept.is_empty();
            key_hit_li[key_idx] = hit;
            hit_cache.insert(key_li[key_idx].bytes.clone(), hit);
          }
        }
        continue;
      }
      let mut active_li: Vec<PendingRange> = chunk
        .iter()
        .map(|&idx| {
          let (begin, end) = PrefixRange::new(key_li[idx].bytes.as_slice()).into_bound();
          PendingRange {
            key_idx: idx,
            cursor: begin,
            end,
            two_distinct: None,
          }
        })
        .collect();
      while !active_li.is_empty() {
        ctx.checkpoint().await?;
        let range_limit = page_range_limit(budget, *max_row_byte, active_li.len());
        let rest_li = active_li.split_off(range_limit);
        let row_limit = page_row_limit(budget, *max_row_byte, active_li.len());
        let bound_li: Vec<PageBound<'_>> = active_li
          .iter()
          .map(|state| (Some(state.cursor.as_slice()), state.end.as_deref()))
          .collect();
        let page_li = {
          let mut txn = ctx.race(txn.lock()).await?;
          ctx
            .race(store.scan_projected_row_range_page_li(
              &mut txn,
              &bound_li,
              row_limit,
              budget,
              projection,
            ))
            .await?
            .map_err(Error::from)?
        };
        let mut next_active_li = Vec::with_capacity(active_li.len());
        for (mut state, (page_rows, next_begin)) in active_li.into_iter().zip(page_li) {
          for row in &page_rows {
            *max_row_byte = (*max_row_byte).max(row_work_mem_byte(row));
          }
          let kept = filter_page_row_li(page_rows, inner_scan_residual.as_ref(), ctx)?;
          if let Some(spec) = td_spec {
            let reached_many =
              update_two_distinct_from_rows(&mut state.two_distinct, kept, spec.payload_col);
            let group = &group_li[state.key_idx];
            if reached_many {
              apply_two_distinct_group(
                group,
                rows,
                state.two_distinct.as_ref(),
                spec.outer_col,
                &mut hits,
              );
              cache_two_distinct(
                two_distinct_cache,
                &key_li[state.key_idx].bytes,
                Some(TwoDistinctState::Many),
              );
            } else if let Some(next) = next_begin {
              let all_decided = group.iter().all(|&row_index| {
                let outer_row = &rows[row_index];
                let outer_null = outer_row
                  .get(spec.outer_col)
                  .is_none_or(OwnedDatum::is_null);
                outer_null
                  || two_distinct_hit(state.two_distinct.as_ref(), outer_row, spec.outer_col)
              });
              if all_decided {
                apply_two_distinct_group(
                  group,
                  rows,
                  state.two_distinct.as_ref(),
                  spec.outer_col,
                  &mut hits,
                );
              } else {
                state.cursor = next;
                next_active_li.push(state);
              }
            } else {
              apply_two_distinct_group(
                group,
                rows,
                state.two_distinct.as_ref(),
                spec.outer_col,
                &mut hits,
              );
              cache_two_distinct(
                two_distinct_cache,
                &key_li[state.key_idx].bytes,
                state.two_distinct,
              );
            }
          } else if residual_mode {
            let Some(residual) = residual else {
              return Ok(None);
            };
            let group = &group_li[state.key_idx];
            let unresolved: SmallVec<[usize; 1]> = group
              .iter()
              .copied()
              .filter(|&row_index| !hits[row_index])
              .collect();
            if !unresolved.is_empty() && !kept.is_empty() {
              let payload_rows = build_payload_rows(payload_li, &kept, ctx).await?;
              ProbeResidual {
                rows,
                residual,
                outer,
                parent_outer,
                ctx: &*ctx,
              }
              .apply(&unresolved, &payload_rows, &mut hits)?;
            }
            let done = group.iter().all(|&row_index| hits[row_index]);
            if !done && let Some(next) = next_begin {
              state.cursor = next;
              next_active_li.push(state);
            }
          } else if !kept.is_empty() {
            key_hit_li[state.key_idx] = true;
            hit_cache.insert(key_li[state.key_idx].bytes.clone(), true);
          } else if let Some(next) = next_begin {
            state.cursor = next;
            next_active_li.push(state);
          } else {
            hit_cache.insert(key_li[state.key_idx].bytes.clone(), false);
          }
        }
        active_li = next_active_li;
        active_li.extend(rest_li);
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
