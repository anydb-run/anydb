// Push bounded runtime filters from completed HashJoin build keys into the
// probe-side `TiKvDagExec` `Selection`.

use core::iter;

use anydb_plan::opt::splitter::supports_probe_runtime_filter;
use anydb_tuple::encode_date_wire;

use crate::{
  runtime_filter::{FilterBuildCfg, NumericHash},
  scan::{
    ProbeFilterFamily, ProbeFilterPred, ProbeFilterValue, RUNTIME_FILTER_MAX_BYTE,
    probe_filter_encoded_byte, probe_filter_family, runtime_filter_range_admitted,
  },
};

/// Maximum build rows eligible for probe-side runtime filter extraction.
const RUNTIME_FILTER_MAX_BUILD_ROW: usize = 64 * 1024;
/// Maximum distinct build keys emitted as an exact balanced `OR` membership set.
const RUNTIME_FILTER_MAX_IN_CARD: usize = 256;
/// Inline `SmallVec` capacity for exact build-key lists; larger lists spill to
/// the heap while still bounded by [`RUNTIME_FILTER_MAX_IN_CARD`].
const RUNTIME_FILTER_INLINE_CARD: usize = 64;

/// Tracks min/max bounds and a small exact distinct set for one key column.
enum KeyBoundAcc {
  Signed {
    min: i64,
    max: i64,
    in_li: Option<SmallVec<[i64; RUNTIME_FILTER_INLINE_CARD]>>,
  },
  Unsigned {
    min: u64,
    max: u64,
    in_li: Option<SmallVec<[u64; RUNTIME_FILTER_INLINE_CARD]>>,
  },
}

impl KeyBoundAcc {
  fn new(value: ProbeFilterValue) -> Self {
    match value {
      ProbeFilterValue::Int(val) => {
        let mut in_li = SmallVec::new();
        in_li.push(val);
        Self::Signed {
          min: val,
          max: val,
          in_li: Some(in_li),
        }
      }
      ProbeFilterValue::Uint(val) => {
        let mut in_li = SmallVec::new();
        in_li.push(val);
        Self::Unsigned {
          min: val,
          max: val,
          in_li: Some(in_li),
        }
      }
    }
  }

  fn push(&mut self, value: ProbeFilterValue) {
    match (self, value) {
      (Self::Signed { min, max, in_li }, ProbeFilterValue::Int(val)) => {
        if val < *min {
          *min = val;
        }
        if val > *max {
          *max = val;
        }
        if let Some(list) = in_li.as_mut()
          && !list.contains(&val)
        {
          if list.len() < RUNTIME_FILTER_MAX_IN_CARD {
            list.push(val);
          } else {
            *in_li = None;
          }
        }
      }
      (Self::Unsigned { min, max, in_li }, ProbeFilterValue::Uint(val)) => {
        if val < *min {
          *min = val;
        }
        if val > *max {
          *max = val;
        }
        if let Some(list) = in_li.as_mut()
          && !list.contains(&val)
        {
          if list.len() < RUNTIME_FILTER_MAX_IN_CARD {
            list.push(val);
          } else {
            *in_li = None;
          }
        }
      }
      _ => {}
    }
  }

  fn finish(
    self,
    probe_col: usize,
    sql_ty: SqlType,
    remaining_byte: &mut usize,
  ) -> Option<ProbeFilterPred> {
    match self {
      Self::Signed { min, max, in_li } => {
        if min == max {
          let pred = ProbeFilterPred::Eq {
            probe_col,
            sql_ty,
            value: ProbeFilterValue::Int(min),
          };
          return take_budgeted(pred, remaining_byte);
        }
        if let Some(mut list) = in_li {
          list.sort_unstable();
          let pred = ProbeFilterPred::InSet {
            probe_col,
            sql_ty,
            value_li: list.into_iter().map(ProbeFilterValue::Int).collect(),
          };
          if let Some(pred) = take_budgeted(pred, remaining_byte) {
            return Some(pred);
          }
        }
        // Date wire values are bit-packed and non-contiguous, so skip Range.
        if !runtime_filter_range_admitted(sql_ty, max.abs_diff(min)) {
          return None;
        }
        let pred = ProbeFilterPred::Range {
          probe_col,
          sql_ty,
          min: ProbeFilterValue::Int(min),
          max: ProbeFilterValue::Int(max),
        };
        take_budgeted(pred, remaining_byte)
      }
      Self::Unsigned { min, max, in_li } => {
        if min == max {
          let pred = ProbeFilterPred::Eq {
            probe_col,
            sql_ty,
            value: ProbeFilterValue::Uint(min),
          };
          return take_budgeted(pred, remaining_byte);
        }
        if let Some(mut list) = in_li {
          list.sort_unstable();
          let pred = ProbeFilterPred::InSet {
            probe_col,
            sql_ty,
            value_li: list.into_iter().map(ProbeFilterValue::Uint).collect(),
          };
          if let Some(pred) = take_budgeted(pred, remaining_byte) {
            return Some(pred);
          }
        }
        if !runtime_filter_range_admitted(sql_ty, max.abs_diff(min)) {
          return None;
        }
        let pred = ProbeFilterPred::Range {
          probe_col,
          sql_ty,
          min: ProbeFilterValue::Uint(min),
          max: ProbeFilterValue::Uint(max),
        };
        take_budgeted(pred, remaining_byte)
      }
    }
  }
}

/// Consumes one predicate from the shared byte budget when it fits.
fn take_budgeted(pred: ProbeFilterPred, remaining_byte: &mut usize) -> Option<ProbeFilterPred> {
  let cost = probe_filter_encoded_byte(&pred);
  if cost > *remaining_byte {
    return None;
  }
  *remaining_byte = remaining_byte.saturating_sub(cost);
  Some(pred)
}

fn extract_probe_filter_value(
  datum: Datum<'_>,
  family: ProbeFilterFamily,
) -> Option<ProbeFilterValue> {
  match (family, datum) {
    (ProbeFilterFamily::SignedInt, Datum::Int1(v)) => Some(ProbeFilterValue::Int(i64::from(v))),
    (ProbeFilterFamily::SignedInt, Datum::Int2(v)) => Some(ProbeFilterValue::Int(i64::from(v))),
    (ProbeFilterFamily::SignedInt, Datum::Int4(v)) => Some(ProbeFilterValue::Int(i64::from(v))),
    (ProbeFilterFamily::SignedInt, Datum::Int8(v)) => Some(ProbeFilterValue::Int(v)),
    (ProbeFilterFamily::UnsignedInt, Datum::Uint1(v)) => Some(ProbeFilterValue::Uint(u64::from(v))),
    (ProbeFilterFamily::UnsignedInt, Datum::Uint2(v)) => Some(ProbeFilterValue::Uint(u64::from(v))),
    (ProbeFilterFamily::UnsignedInt, Datum::Uint4(v)) => Some(ProbeFilterValue::Uint(u64::from(v))),
    (ProbeFilterFamily::UnsignedInt, Datum::Uint8(v)) => Some(ProbeFilterValue::Uint(v)),
    (ProbeFilterFamily::UnsignedInt, Datum::Oid(v)) => Some(ProbeFilterValue::Uint(u64::from(v))),
    (ProbeFilterFamily::Date, Datum::Date(days)) => {
      Some(ProbeFilterValue::Int(encode_date_wire(days)))
    }
    (ProbeFilterFamily::Time, Datum::Time(micro)) => Some(ProbeFilterValue::Int(micro)),
    (ProbeFilterFamily::Timestamp, Datum::Timestamp(ts)) => {
      Some(ProbeFilterValue::Int(ts.as_microsecond()))
    }
    _ => None,
  }
}

fn has_probe_dag<B: KvClient>(exec: &PhysExec<B>) -> bool {
  match exec {
    PhysExec::Scan(scan) => matches!(scan.as_ref(), ScanExec::Dag(_)),
    PhysExec::Filter(filter) => has_probe_dag(&filter.input),
    PhysExec::Project(project) => !project.has_unnest && has_probe_dag(&project.input),
    PhysExec::Aggregate(agg) => agg.probe_rf_passthrough() && has_probe_dag(agg.input()),
    _ => false,
  }
}

fn inject_into_probe_dag<B: KvClient>(exec: &mut PhysExec<B>, pred_li: &[ProbeFilterPred]) -> bool {
  match exec {
    PhysExec::Scan(scan) => match scan.as_mut() {
      ScanExec::Dag(dag) => dag.inject_runtime_filter(pred_li),
      _ => false,
    },
    PhysExec::Filter(filter) => inject_into_probe_dag(&mut filter.input, pred_li),
    PhysExec::Project(project) => {
      if project.has_unnest {
        return false;
      }
      let mut mapped_li = Vec::with_capacity(pred_li.len());
      for pred in pred_li {
        let mapped = match pred {
          ProbeFilterPred::AlwaysFalse => ProbeFilterPred::AlwaysFalse,
          ProbeFilterPred::Eq {
            probe_col,
            sql_ty,
            value,
          } => match project.item_li.get(*probe_col) {
            Some(ScalarExpr::Col(inner)) => ProbeFilterPred::Eq {
              probe_col: *inner,
              sql_ty: *sql_ty,
              value: *value,
            },
            _ => continue,
          },
          ProbeFilterPred::Range {
            probe_col,
            sql_ty,
            min,
            max,
          } => match project.item_li.get(*probe_col) {
            Some(ScalarExpr::Col(inner)) => ProbeFilterPred::Range {
              probe_col: *inner,
              sql_ty: *sql_ty,
              min: *min,
              max: *max,
            },
            _ => continue,
          },
          ProbeFilterPred::InSet {
            probe_col,
            sql_ty,
            value_li,
          } => match project.item_li.get(*probe_col) {
            Some(ScalarExpr::Col(inner)) => ProbeFilterPred::InSet {
              probe_col: *inner,
              sql_ty: *sql_ty,
              value_li: value_li.clone(),
            },
            _ => continue,
          },
        };
        mapped_li.push(mapped);
      }
      if mapped_li.is_empty() {
        return false;
      }
      inject_into_probe_dag(&mut project.input, &mapped_li)
    }
    PhysExec::Aggregate(agg) => {
      let mapped_li = {
        let mut mapped_li = Vec::with_capacity(pred_li.len());
        for pred in pred_li {
          let mapped = match pred {
            ProbeFilterPred::AlwaysFalse => ProbeFilterPred::AlwaysFalse,
            ProbeFilterPred::Eq {
              probe_col,
              sql_ty,
              value,
            } => match agg.probe_rf_group_input_col(*probe_col) {
              Some(inner) => ProbeFilterPred::Eq {
                probe_col: inner,
                sql_ty: *sql_ty,
                value: *value,
              },
              None => continue,
            },
            ProbeFilterPred::Range {
              probe_col,
              sql_ty,
              min,
              max,
            } => match agg.probe_rf_group_input_col(*probe_col) {
              Some(inner) => ProbeFilterPred::Range {
                probe_col: inner,
                sql_ty: *sql_ty,
                min: *min,
                max: *max,
              },
              None => continue,
            },
            ProbeFilterPred::InSet {
              probe_col,
              sql_ty,
              value_li,
            } => match agg.probe_rf_group_input_col(*probe_col) {
              Some(inner) => ProbeFilterPred::InSet {
                probe_col: inner,
                sql_ty: *sql_ty,
                value_li: value_li.clone(),
              },
              None => continue,
            },
          };
          mapped_li.push(mapped);
        }
        mapped_li
      };
      if mapped_li.is_empty() {
        return false;
      }
      inject_into_probe_dag(agg.input_mut(), &mapped_li)
    }
    _ => false,
  }
}

impl<B: KvClient> HashJoinExec<B> {
  /// Builds and injects bounded equi-join runtime filters into a probe-side
  /// `TiKvDagExec` `Selection` when skipping non-matching probe rows preserves
  /// join semantics (`INNER`, `SEMI`, `RIGHT`, `RIGHT SEMI`, `RIGHT ANTI`).
  fn push_probe_runtime_filter(&mut self) {
    let mut build_row = 0usize;
    for chunk in &self.build_chunk_li {
      build_row = build_row.saturating_add(chunk.row_len());
      if build_row > RUNTIME_FILTER_MAX_BUILD_ROW {
        return;
      }
    }
    if !matches!(
      self.kind,
      JoinKind::Inner
        | JoinKind::Semi
        | JoinKind::Right
        | JoinKind::RightSemi
        | JoinKind::RightAnti
    ) {
      return;
    }
    if self.build_key_li.is_empty() || self.build_key_li.len() != self.probe_key_li.len() {
      return;
    }
    if !self.probe.as_deref().is_some_and(has_probe_dag) {
      return;
    }
    let probe_schema = self.probe_ty_li();
    let mut pred_li = Vec::new();
    let mut remaining_byte = RUNTIME_FILTER_MAX_BYTE;
    let mut any_non_null = false;
    let mut saw_eligible_key = false;
    for ((build_key, probe_key), build_ty) in self
      .build_key_li
      .iter()
      .zip(&self.probe_key_li)
      .zip(&self.key_ty_li)
    {
      let (ScalarExpr::Col(build_col), ScalarExpr::Col(probe_col)) = (build_key, probe_key) else {
        continue;
      };
      let Some(probe_ty) = probe_schema.get(*probe_col).copied() else {
        continue;
      };
      if !supports_probe_runtime_filter(*build_ty) || !supports_probe_runtime_filter(probe_ty) {
        continue;
      }
      let Some(build_family) = probe_filter_family(*build_ty) else {
        continue;
      };
      if probe_filter_family(probe_ty) != Some(build_family) {
        continue;
      }
      saw_eligible_key = true;
      let mut acc: Option<KeyBoundAcc> = None;
      let mut saw_bad_value = false;
      'scan: for chunk in &self.build_chunk_li {
        for row in 0..chunk.row_len() {
          let Some(value) = chunk.datum(row, *build_col) else {
            saw_bad_value = true;
            break 'scan;
          };
          if value.is_null() {
            continue;
          }
          let Some(wire_val) = extract_probe_filter_value(value, build_family) else {
            saw_bad_value = true;
            break 'scan;
          };
          match acc.as_mut() {
            Some(existing) => existing.push(wire_val),
            None => acc = Some(KeyBoundAcc::new(wire_val)),
          }
        }
      }
      if saw_bad_value {
        continue;
      }
      match acc {
        Some(bound) => {
          any_non_null = true;
          if let Some(pred) = bound.finish(*probe_col, probe_ty, &mut remaining_byte) {
            pred_li.push(pred);
          }
        }
        None => {
          // Every build row is NULL (or build is empty) on this equi-join key,
          // so no probe row can match any build row.
          let _ = self.probe_inject(&[ProbeFilterPred::AlwaysFalse]);
          return;
        }
      }
    }
    if saw_eligible_key && any_non_null && !pred_li.is_empty() {
      let _ = self.probe_inject(&pred_li);
    }
  }
}

impl<B: KvClient> HashJoinExec<B> {
  /// Builds the build-side runtime filter within the remaining memory budget.
  ///
  /// Expression keys bound their owning value buffer and hash storage; column
  /// keys stream hashes directly into the Bloom builder. Exceeding the budget
  /// disables the filter optimization instead of failing the query.
  async fn build_runtime_filter<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    work_mem: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<Box<RuntimeFilter>>> {
    let key_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    let filter_budget = work_mem.saturating_sub(self.resident_build_byte()).max(1);
    // Single-column exact integer joins hash directly without byte encoding
    // and probe the flat open-addressing table without a redundant Bloom.
    let skip_bloom =
      self.exact_int_hash && self.build_key_li.len() == 1 && self.probe_key_li.len() == 1;
    // A plain column key streams straight from its lane into the filter; only
    // an expression key needs an owning value to evaluate per build row.
    let filter = if skip_bloom {
      None
    } else {
      Some(match self.build_key_li.first() {
        Some(ScalarExpr::Col(col)) => RuntimeFilter::build_from_col_chunks(
          &self.build_chunk_li,
          *col,
          FilterBuildCfg {
            ty: key_ty,
            collation_is_binary: self.collation_is_binary,
            exact_int_hash: self.exact_int_hash,
            build_has_null: self.build_has_null,
            budget_byte: filter_budget,
          },
        )?,
        Some(key) => {
          let mut key_li: Vec<OwnedDatum> = Vec::new();
          let mut heap_byte = 0usize;
          let mut temp_over = false;
          let mut row_buf = DataRow::new();
          for (index, handle) in self.build_handle_li.iter().enumerate() {
            ctx.tick(index)?;
            let chunk = self
              .build_chunk_li
              .get(handle.chunk as usize)
              .ok_or(Error::RowWidth)?;
            chunk.fill_row(handle.row as usize, &mut row_buf);
            let value = eval_row_async(ctx, |ctx| key.eval_in(&row_buf, ctx)).await?;
            if value.is_null() {
              continue;
            }
            let value_byte = row_work_mem_byte(slice::from_ref(&value));
            let next_cap = if key_li.len() == key_li.capacity() {
              key_li
                .capacity()
                .saturating_mul(2)
                .max(16)
                .min(filter_budget / size_of::<OwnedDatum>().max(1))
            } else {
              key_li.capacity()
            };
            let next_byte = next_cap
              .saturating_mul(size_of::<OwnedDatum>())
              .saturating_add(heap_byte)
              .saturating_add(value_byte);
            if next_byte > filter_budget {
              temp_over = true;
              break;
            }
            if key_li.len() == key_li.capacity() {
              if next_cap <= key_li.capacity() {
                temp_over = true;
                break;
              }
              key_li.reserve_exact(next_cap - key_li.len());
            }
            heap_byte = heap_byte.saturating_add(value_byte);
            key_li.push(value);
          }
          if temp_over {
            if self.exact_int_hash {
              RuntimeFilter::build_with_null_datum_exact(
                iter::empty(),
                key_ty,
                self.build_has_null,
              )?
            } else {
              RuntimeFilter::build_with_null(
                &[],
                key_ty,
                self.collation_is_binary,
                self.build_has_null,
              )?
            }
          } else {
            let used_byte = key_li
              .capacity()
              .saturating_mul(size_of::<OwnedDatum>())
              .saturating_add(heap_byte);
            let remaining = filter_budget.saturating_sub(used_byte);
            if self.exact_int_hash {
              RuntimeFilter::build_mode_budget(
                key_li.iter().map(OwnedDatum::as_datum),
                key_ty,
                self.build_has_null,
                NumericHash::ExactInt,
                remaining,
              )?
            } else {
              RuntimeFilter::build_mode_budget(
                key_li.iter().map(OwnedDatum::as_datum),
                key_ty,
                self.build_has_null,
                NumericHash::Unified,
                remaining,
              )?
            }
          }
        }
        None => RuntimeFilter::build_with_null(
          &[],
          key_ty,
          self.collation_is_binary,
          self.build_has_null,
        )?,
      })
    };
    Ok(filter.map(Box::new))
  }
}
