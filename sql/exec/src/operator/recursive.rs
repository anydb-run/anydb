use crate::scan::{encode_pk_prefix_ordered, pk_col_li};

/// Rows fetched per page while streaming one primary-key prefix range.
const PK_PREFIX_PAGE_ROW_CNT: usize = 256;

/// Charges one joined row against `work_mem` before appending it.
fn push_pk_join_row(
  out_row_li: &mut Vec<DataRow>,
  out_byte: &mut usize,
  row: DataRow,
  work_mem: usize,
) -> Result<()> {
  *out_byte = out_byte.saturating_add(row_work_mem_byte(&row));
  ensure_work_mem(*out_byte, work_mem)?;
  out_row_li.push(row);
  Ok(())
}

/// Work-table state shared by both recursive CTE operators.
///
/// The seed is emitted immediately; each iteration dedups the new rows against
/// the whole result and keeps only the fresh rows as the next delta.
struct RecursiveRun {
  union_all: bool,
  key_li: Vec<usize>,
  seen: HashSet<Vec<u8>>,
  output: Vec<DataRow>,
  delta: Vec<DataRow>,
  work_mem: usize,
  retained_byte: usize,
  delta_byte: usize,
}

impl RecursiveRun {
  fn new(out_col_cnt: usize, union_all: bool, work_mem: usize) -> Self {
    Self {
      union_all,
      key_li: (0..out_col_cnt).collect(),
      seen: HashSet::default(),
      output: Vec::new(),
      delta: Vec::new(),
      work_mem,
      retained_byte: 0,
      delta_byte: 0,
    }
  }

  /// Charges bytes against the budget before retaining any new state.
  fn charge(&mut self, byte: usize) -> Result<()> {
    self.retained_byte = self.retained_byte.saturating_add(byte);
    ensure_work_mem(self.retained_byte, self.work_mem)
  }

  /// Records one fresh row in `seen` and charges both retained copies.
  fn accept_row(&mut self, row: &DataRow) -> Result<bool> {
    if !self.union_all {
      let key = row_key(row, &self.key_li)?;
      if !self.seen.insert(key.clone()) {
        return Ok(false);
      }
      self.charge(key.len())?;
    }
    // The row lives in both the output and the next delta.
    self.charge(row_work_mem_byte(row).saturating_mul(2))?;
    Ok(true)
  }

  fn seed<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    row_li: Vec<DataRow>,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<()> {
    for (index, row) in row_li.into_iter().enumerate() {
      ctx.tick(index)?;
      if self.accept_row(&row)? {
        self.delta_byte = self.delta_byte.saturating_add(row_work_mem_byte(&row));
        self.output.push(row.clone());
        self.delta.push(row);
      }
    }
    Ok(())
  }

  /// Accepts one step result, records fresh rows and returns the new delta.
  fn accept<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    row_li: Vec<DataRow>,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<&[DataRow]> {
    self.retained_byte = self.retained_byte.saturating_sub(self.delta_byte);
    let mut fresh: Vec<DataRow> = Vec::new();
    for (index, row) in row_li.into_iter().enumerate() {
      ctx.tick(index)?;
      if self.accept_row(&row)? {
        fresh.push(row);
      }
    }
    self.delta_byte = fresh.iter().fold(0usize, |used, row| {
      used.saturating_add(row_work_mem_byte(row))
    });
    self.output.extend(fresh.iter().cloned());
    self.delta = fresh;
    Ok(&self.delta)
  }

  fn finish(self) -> Vec<DataRow> {
    self.output
  }
}

/// Source of one primary-key column value fed into [`PkLookupJoinExec`].
#[derive(Debug, Clone)]
pub enum PkKeySource {
  /// Read the key value from slot `usize` of the outer row.
  OuterCol(usize),
  /// Fixed constant or bound parameter value.
  Const(OwnedDatum),
}

/// Batched primary-key lookup join over an inner [`TableStore`].
///
/// A full primary-key key uses point probes, while a leading key prefix scans
/// every inner row sharing that prefix. Both batch the outer input.
pub struct PkLookupJoinExec<B: KvClient = TiKvClient> {
  outer: Box<PhysExec<B>>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  projection: Vec<ColId>,
  pk_source_li: Vec<PkKeySource>,
  inner_scan_residual: Option<Predicate>,
  inner_right_residual: Option<Predicate>,
  join_residual: Option<Predicate>,
  swap_output: bool,
  /// Effective join kind (`Inner`, `Left`, `Semi`, or `Anti`).
  join_kind: JoinKind,
  /// Width of the inner row appended to each output row.
  inner_width: usize,
  out_ty: Vec<SqlType>,
  batch_size: usize,
  outer_buf: VecDeque<DataRow>,
  outer_done: bool,
}

/// Static configuration for constructing [`PkLookupJoinExec`].
pub struct PkLookupJoinCfg {
  /// Projected columns of the inner table.
  pub projection: Vec<ColId>,
  /// Leading primary-key component sources ordered identically to
  /// `pk_col_li(store.meta())`. A shorter list encodes a prefix range.
  pub pk_source_li: Vec<PkKeySource>,
  /// Original scan-level residual predicate on inner rows.
  pub inner_scan_residual: Option<Predicate>,
  /// Pushed-down single-side predicate on inner rows.
  pub inner_right_residual: Option<Predicate>,
  /// Join predicate evaluated against assembled `(left || right)` rows.
  pub join_residual: Option<Predicate>,
  /// When `true`, inner columns precede outer columns in output rows (`left` was inner).
  pub swap_output: bool,
  /// When `true`, an outer row with no inner match is emitted with NULL inner
  /// columns, as `LEFT JOIN` requires.
  pub left_join: bool,
  /// Width of the inner row appended to each output row.
  pub inner_width: usize,
  /// Combined output column types.
  pub out_ty: Vec<SqlType>,
}

impl<B: KvClient> PkLookupJoinExec<B> {
  /// Creates a batched PK lookup join operator with the default 256-row batch size.
  pub fn new(
    outer: Box<PhysExec<B>>,
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    cfg: PkLookupJoinCfg,
  ) -> Self {
    Self {
      outer,
      store: Box::new(store),
      txn,
      projection: cfg.projection,
      pk_source_li: cfg.pk_source_li,
      inner_scan_residual: cfg.inner_scan_residual,
      inner_right_residual: cfg.inner_right_residual,
      join_residual: cfg.join_residual,
      swap_output: cfg.swap_output,
      join_kind: if cfg.left_join {
        JoinKind::Left
      } else {
        JoinKind::Inner
      },
      inner_width: cfg.inner_width,
      out_ty: cfg.out_ty,
      batch_size: 256,
      outer_buf: VecDeque::new(),
      outer_done: false,
    }
  }

  /// Overrides the join mode (`Inner`, `Left`, `Semi`, or `Anti`).
  pub const fn with_join_kind(mut self, kind: JoinKind) -> Self {
    self.join_kind = kind;
    self
  }

  async fn fill_outer_batch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Vec<DataRow>> {
    let target = self.batch_size.max(1);
    while self.outer_buf.len() < target && !self.outer_done {
      ctx.tick(self.outer_buf.len())?;
      match next_boxed(&mut self.outer, ctx).await? {
        Some(chunk) => self.outer_buf.extend(chunk.row_iter()),
        None => self.outer_done = true,
      }
    }
    let take_cnt = self.outer_buf.len().min(target);
    Ok(self.outer_buf.drain(..take_cnt).collect())
  }

  /// Restarts the outer input and clears the buffered lookup keys.
  pub fn reset(&mut self) -> Result<()> {
    self.outer.reset()?;
    self.outer_buf.clear();
    self.outer_done = false;
    Ok(())
  }

  /// Expands one unmatched outer row with NULL inner columns.
  fn null_extended(&self, outer_row: DataRow) -> DataRow {
    let mut out = Vec::with_capacity(outer_row.len() + self.inner_width);
    if self.swap_output {
      out.extend(repeat_n(OwnedDatum::Null, self.inner_width));
      out.extend(outer_row);
    } else {
      out.extend(outer_row);
      out.extend(repeat_n(OwnedDatum::Null, self.inner_width));
    }
    out
  }

  /// Assembles one joined row from an outer and an inner row.
  fn combine_row(&self, outer_row: &[OwnedDatum], inner_row: &[OwnedDatum]) -> DataRow {
    let mut combined = Vec::with_capacity(outer_row.len() + inner_row.len());
    if self.swap_output {
      combined.extend(inner_row.iter().cloned());
      combined.extend(outer_row.iter().cloned());
    } else {
      combined.extend(outer_row.iter().cloned());
      combined.extend(inner_row.iter().cloned());
    }
    combined
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      let outer_batch = self.fill_outer_batch(ctx).await?;
      if outer_batch.is_empty() {
        return Ok(None);
      }
      let meta = self.store.meta();
      let pk_len = pk_col_li(meta).map_or(0, <[ColId]>::len);
      let point_key = self.pk_source_li.len() >= pk_len;
      let mut unique_handle_li: Vec<Handle> = Vec::with_capacity(outer_batch.len());
      let mut unique_prefix_li: Vec<Vec<u8>> = Vec::with_capacity(outer_batch.len());
      let mut row_slot_li: Vec<Option<usize>> = Vec::with_capacity(outer_batch.len());
      {
        let mut key_map: HashMap<Vec<u8>, usize> = HashMap::with_capacity(outer_batch.len());
        let mut key_val_li: SmallVec<[&OwnedDatum; 8]> =
          SmallVec::with_capacity(self.pk_source_li.len());
        for (outer_index, outer_row) in outer_batch.iter().enumerate() {
          ctx.tick(outer_index)?;
          key_val_li.clear();
          let mut valid = true;
          for src in &self.pk_source_li {
            let val = match src {
              PkKeySource::OuterCol(col) => match outer_row.get(*col) {
                Some(v) => v,
                None => {
                  valid = false;
                  break;
                }
              },
              PkKeySource::Const(v) => v,
            };
            if val.is_null() {
              valid = false;
              break;
            }
            key_val_li.push(val);
          }
          if !valid {
            row_slot_li.push(None);
            continue;
          }
          let key_idx = if point_key {
            let Some(handle) = encode_pk_handle_ordered(meta, &key_val_li)? else {
              row_slot_li.push(None);
              continue;
            };
            let enc = handle.encode_handle();
            if let Some(&idx) = key_map.get(&enc) {
              Some(idx)
            } else {
              let idx = unique_handle_li.len();
              unique_handle_li.push(handle);
              key_map.insert(enc, idx);
              Some(idx)
            }
          } else {
            let Some(prefix) = encode_pk_prefix_ordered(meta, &key_val_li)? else {
              row_slot_li.push(None);
              continue;
            };
            if let Some(&idx) = key_map.get(&prefix) {
              Some(idx)
            } else {
              let idx = unique_prefix_li.len();
              key_map.insert(prefix.clone(), idx);
              unique_prefix_li.push(prefix);
              Some(idx)
            }
          };
          row_slot_li.push(key_idx);
        }
      }
      let is_semi_like = matches!(self.join_kind, JoinKind::Semi | JoinKind::Anti);
      if unique_handle_li.is_empty() && unique_prefix_li.is_empty() {
        // Every outer key is `NULL`, so no lookup can match; `LEFT JOIN` emits
        // NULL-extended rows and `ANTI` emits the unmatched outer rows as-is.
        let mut out_row_li: Vec<DataRow> = Vec::new();
        let mut out_byte = 0usize;
        match self.join_kind {
          JoinKind::Left => {
            for (index, outer_row) in outer_batch.into_iter().enumerate() {
              ctx.tick(index)?;
              let row = self.null_extended(outer_row);
              push_pk_join_row(&mut out_row_li, &mut out_byte, row, ctx.work_mem)?;
            }
          }
          JoinKind::Anti => {
            for (index, outer_row) in outer_batch.into_iter().enumerate() {
              ctx.tick(index)?;
              push_pk_join_row(&mut out_row_li, &mut out_byte, outer_row, ctx.work_mem)?;
            }
          }
          _ => {}
        }
        if !out_row_li.is_empty() {
          return Ok(Some(DataChunk::from_row_iter(
            self.out_ty.clone(),
            out_row_li,
          )?));
        }
        continue;
      }
      if !point_key {
        let mut slot_outer_li: Vec<Vec<usize>> = vec![Vec::new(); unique_prefix_li.len()];
        for (outer_index, slot_opt) in row_slot_li.iter().enumerate() {
          if let Some(slot) = *slot_opt
            && let Some(group) = slot_outer_li.get_mut(slot)
          {
            group.push(outer_index);
          }
        }
        struct ActivePrefix {
          slot: usize,
          cursor: Vec<u8>,
          end: Option<Vec<u8>>,
        }
        let mut active_li: Vec<ActivePrefix> = Vec::with_capacity(unique_prefix_li.len());
        for (prefix_index, prefix) in unique_prefix_li.iter().enumerate() {
          if slot_outer_li.get(prefix_index).is_some_and(Vec::is_empty) {
            continue;
          }
          let (begin, end) = PrefixRange::new(prefix.as_slice()).into_bound();
          active_li.push(ActivePrefix {
            slot: prefix_index,
            cursor: begin,
            end,
          });
        }
        let mut matched_li: Vec<bool> = if is_semi_like {
          vec![false; outer_batch.len()]
        } else {
          Vec::new()
        };
        let mut out_bucket_li: Vec<Vec<DataRow>> = if is_semi_like {
          Vec::new()
        } else {
          (0..outer_batch.len()).map(|_| Vec::new()).collect()
        };
        let mut out_byte = 0usize;
        let page_limit = u32::try_from(PK_PREFIX_PAGE_ROW_CNT).unwrap_or(u32::MAX);
        while !active_li.is_empty() {
          ctx.checkpoint().await?;
          let page_li = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            let bound_li: Vec<_> = active_li
              .iter()
              .map(|state| (Some(state.cursor.as_slice()), state.end.as_deref()))
              .collect();
            ctx
              .race(self.store.scan_projected_row_range_page_li(
                &mut txn,
                &bound_li,
                page_limit,
                ctx.work_mem,
                &self.projection,
              ))
              .await?
              .map_err(Error::from)?
          };
          let mut next_active_li: Vec<ActivePrefix> = Vec::with_capacity(active_li.len());
          for (mut state, (page_rows, next_begin)) in active_li.into_iter().zip(page_li) {
            let Some(outer_index_li) = slot_outer_li.get(state.slot) else {
              continue;
            };
            for (page_index, inner_row) in page_rows.into_iter().enumerate() {
              ctx.tick(page_index)?;
              if let Some(pred) = &self.inner_scan_residual
                && !pred.matches_in(&inner_row, ctx)?
              {
                continue;
              }
              if let Some(pred) = &self.inner_right_residual
                && !pred.matches_in(&inner_row, ctx)?
              {
                continue;
              }
              let mut all_decided = is_semi_like;
              for &outer_index in outer_index_li {
                if is_semi_like && matched_li.get(outer_index).copied().unwrap_or(false) {
                  continue;
                }
                let Some(outer_row) = outer_batch.get(outer_index) else {
                  continue;
                };
                if let Some(pred) = &self.join_residual {
                  let combined = self.combine_row(outer_row, &inner_row);
                  if !pred.matches_in(&combined, ctx)? {
                    all_decided = false;
                    continue;
                  }
                  if is_semi_like {
                    if let Some(flag) = matched_li.get_mut(outer_index) {
                      *flag = true;
                    }
                  } else {
                    out_byte = out_byte.saturating_add(row_work_mem_byte(&combined));
                    ensure_work_mem(out_byte, ctx.work_mem)?;
                    if let Some(bucket) = out_bucket_li.get_mut(outer_index) {
                      bucket.push(combined);
                    }
                  }
                } else if is_semi_like {
                  if let Some(flag) = matched_li.get_mut(outer_index) {
                    *flag = true;
                  }
                } else {
                  let combined = self.combine_row(outer_row, &inner_row);
                  out_byte = out_byte.saturating_add(row_work_mem_byte(&combined));
                  ensure_work_mem(out_byte, ctx.work_mem)?;
                  if let Some(bucket) = out_bucket_li.get_mut(outer_index) {
                    bucket.push(combined);
                  }
                }
              }
              if all_decided {
                break;
              }
            }
            if let Some(next) = next_begin
              && next > state.cursor
              && (!is_semi_like
                || outer_index_li
                  .iter()
                  .any(|&idx| !matched_li.get(idx).copied().unwrap_or(false)))
            {
              state.cursor = next;
              next_active_li.push(state);
            }
          }
          active_li = next_active_li;
        }
        let mut out_row_li = Vec::new();
        for (outer_index, outer_row) in outer_batch.into_iter().enumerate() {
          ctx.tick(outer_index)?;
          if is_semi_like {
            let matched = matched_li.get(outer_index).copied().unwrap_or(false);
            let keep = if self.join_kind == JoinKind::Semi {
              matched
            } else {
              !matched
            };
            if keep {
              out_row_li.push(outer_row);
            }
            continue;
          }
          let mut bucket = out_bucket_li
            .get_mut(outer_index)
            .map(take)
            .unwrap_or_default();
          if bucket.is_empty() {
            if self.join_kind == JoinKind::Left {
              let row = self.null_extended(outer_row);
              push_pk_join_row(&mut out_row_li, &mut out_byte, row, ctx.work_mem)?;
            }
            continue;
          }
          out_row_li.append(&mut bucket);
        }
        if !out_row_li.is_empty() {
          return Ok(Some(DataChunk::from_row_iter(
            self.out_ty.clone(),
            out_row_li,
          )?));
        }
        continue;
      }
      let fetched_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(self.store.batch_get_projected_row_li(
            &mut txn,
            &unique_handle_li,
            &self.projection,
          ))
          .await?
          .map_err(Error::from)?
      };
      let mut resolved_li: Vec<Vec<DataRow>> = Vec::with_capacity(fetched_li.len());
      for (index, row_opt) in fetched_li.into_iter().enumerate() {
        ctx.tick(index)?;
        let row_li: Vec<DataRow> = row_opt.into_iter().collect();
        let mut kept_li = Vec::with_capacity(row_li.len());
        for inner_row in row_li {
          if let Some(pred) = &self.inner_scan_residual
            && !pred.matches_in(&inner_row, ctx)?
          {
            continue;
          }
          if let Some(pred) = &self.inner_right_residual
            && !pred.matches_in(&inner_row, ctx)?
          {
            continue;
          }
          kept_li.push(inner_row);
        }
        resolved_li.push(kept_li);
      }
      let mut out_row_li = Vec::with_capacity(outer_batch.len());
      let mut out_byte = 0usize;
      for (output_index, (outer_row, slot_opt)) in
        outer_batch.into_iter().zip(row_slot_li).enumerate()
      {
        ctx.tick(output_index)?;
        let inner_row_li = slot_opt
          .and_then(|slot_idx| resolved_li.get(slot_idx))
          .map_or(&[][..], Vec::as_slice);
        if inner_row_li.is_empty() {
          match self.join_kind {
            JoinKind::Left => {
              let row = self.null_extended(outer_row);
              push_pk_join_row(&mut out_row_li, &mut out_byte, row, ctx.work_mem)?;
            }
            JoinKind::Anti => {
              push_pk_join_row(&mut out_row_li, &mut out_byte, outer_row, ctx.work_mem)?;
            }
            _ => {}
          }
          continue;
        }
        let mut matched = false;
        for inner_row in inner_row_li {
          if let Some(pred) = &self.join_residual {
            let combined = self.combine_row(&outer_row, inner_row);
            if !pred.matches_in(&combined, ctx)? {
              continue;
            }
            matched = true;
            if is_semi_like {
              break;
            }
            push_pk_join_row(&mut out_row_li, &mut out_byte, combined, ctx.work_mem)?;
          } else {
            matched = true;
            if is_semi_like {
              break;
            }
            let combined = self.combine_row(&outer_row, inner_row);
            push_pk_join_row(&mut out_row_li, &mut out_byte, combined, ctx.work_mem)?;
          }
        }
        match self.join_kind {
          JoinKind::Semi if matched => {
            push_pk_join_row(&mut out_row_li, &mut out_byte, outer_row, ctx.work_mem)?;
          }
          JoinKind::Anti if !matched => {
            push_pk_join_row(&mut out_row_li, &mut out_byte, outer_row, ctx.work_mem)?;
          }
          JoinKind::Left if !matched => {
            let row = self.null_extended(outer_row);
            push_pk_join_row(&mut out_row_li, &mut out_byte, row, ctx.work_mem)?;
          }
          _ => {}
        }
      }
      if !out_row_li.is_empty() {
        return Ok(Some(DataChunk::from_row_iter(
          self.out_ty.clone(),
          out_row_li,
        )?));
      }
    }
  }
}

impl<B: KvClient> ExecutorMeta for PkLookupJoinExec<B> {
  fn name(&self) -> &'static str {
    "PkLookupJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

#[cfg(test)]
mod work_mem_boundary_test {
  use super::*;

  #[test]
  fn recursive_state_rejects_budget_overflow_at_exact_boundary() {
    let row = vec![OwnedDatum::Int8(7)];
    let row_byte = row_work_mem_byte(&row);
    let two_row_byte = row_byte.saturating_mul(2);
    let mut exact = RecursiveRun::new(1, true, two_row_byte);
    assert!(exact.accept_row(&row).is_ok());
    assert_eq!(exact.retained_byte, two_row_byte);
    let mut over = RecursiveRun::new(1, true, two_row_byte.saturating_sub(1));
    assert!(matches!(over.accept_row(&row), Err(Error::WorkMemExceeded)));
  }

  #[test]
  fn recursive_union_dedup_does_not_charge_duplicate_rows() {
    let row = vec![OwnedDatum::Int8(7)];
    let mut run = RecursiveRun::new(1, false, usize::MAX);
    assert!(run.accept_row(&row).is_ok());
    let used = run.retained_byte;
    assert!(matches!(run.accept_row(&row), Ok(false)));
    assert_eq!(run.retained_byte, used);
  }
}
