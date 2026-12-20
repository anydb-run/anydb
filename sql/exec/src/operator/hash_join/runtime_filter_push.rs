// Push bounded runtime filters from completed HashJoin build keys into the
// probe-side `TiKvDagExec` `Selection`.

use anydb_plan::opt::splitter::supports_probe_runtime_filter;
use anydb_tuple::encode_date_wire;

use crate::scan::{
  ProbeFilterFamily, ProbeFilterPred, ProbeFilterValue, RUNTIME_FILTER_MAX_BYTE,
  probe_filter_family,
};

/// Maximum build rows eligible for probe-side runtime filter extraction.
const RUNTIME_FILTER_MAX_BUILD_ROW: usize = 4096;
/// Maximum distinct build keys emitted as an exact balanced `OR` membership set.
const RUNTIME_FILTER_MAX_IN_CARD: usize = 32;
/// Maximum integer value span emitted as a `Geint`/`Leint` range filter.
const RUNTIME_FILTER_MAX_RANGE_SPAN: u64 = 1024;

/// Approximate encoded wire size of one `Eqint(col, lit)` leaf plus its `OR`
/// parent node; exact byte caps are re-checked with `prost::Message::encoded_len`
/// inside `TiKvDagExec::inject_runtime_filter`.
const EST_IN_ENTRY_BYTE: usize = 48;
/// Approximate encoded wire size of one `Geint`/`Leint` range pair.
const EST_RANGE_BYTE: usize = 96;

/// Tracks min/max bounds and a small exact distinct set for one key column.
enum KeyBoundAcc {
  Signed {
    min: i64,
    max: i64,
    in_li: Option<SmallVec<[i64; RUNTIME_FILTER_MAX_IN_CARD]>>,
  },
  Unsigned {
    min: u64,
    max: u64,
    in_li: Option<SmallVec<[u64; RUNTIME_FILTER_MAX_IN_CARD]>>,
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

  fn finish(self, probe_col: usize, sql_ty: SqlType, remaining_byte: &mut usize) -> Option<ProbeFilterPred> {
    match self {
      Self::Signed { min, max, in_li } => {
        if min == max {
          let cost = EST_IN_ENTRY_BYTE;
          if cost > *remaining_byte {
            return None;
          }
          *remaining_byte = remaining_byte.saturating_sub(cost);
          return Some(ProbeFilterPred::Eq {
            probe_col,
            sql_ty,
            value: ProbeFilterValue::Int(min),
          });
        }
        if let Some(mut list) = in_li {
          let est_byte = list.len().saturating_mul(EST_IN_ENTRY_BYTE);
          if est_byte <= *remaining_byte {
            list.sort_unstable();
            *remaining_byte = remaining_byte.saturating_sub(est_byte);
            return Some(ProbeFilterPred::InSet {
              probe_col,
              sql_ty,
              value_li: list.into_iter().map(ProbeFilterValue::Int).collect(),
            });
          }
        }
        // Date wire values are bit-packed and non-contiguous, so skip Range.
        if sql_ty == SqlType::Date || max.abs_diff(min) > RUNTIME_FILTER_MAX_RANGE_SPAN {
          return None;
        }
        if EST_RANGE_BYTE > *remaining_byte {
          return None;
        }
        *remaining_byte = remaining_byte.saturating_sub(EST_RANGE_BYTE);
        Some(ProbeFilterPred::Range {
          probe_col,
          sql_ty,
          min: ProbeFilterValue::Int(min),
          max: ProbeFilterValue::Int(max),
        })
      }
      Self::Unsigned { min, max, in_li } => {
        if min == max {
          let cost = EST_IN_ENTRY_BYTE;
          if cost > *remaining_byte {
            return None;
          }
          *remaining_byte = remaining_byte.saturating_sub(cost);
          return Some(ProbeFilterPred::Eq {
            probe_col,
            sql_ty,
            value: ProbeFilterValue::Uint(min),
          });
        }
        if let Some(mut list) = in_li {
          let est_byte = list.len().saturating_mul(EST_IN_ENTRY_BYTE);
          if est_byte <= *remaining_byte {
            list.sort_unstable();
            *remaining_byte = remaining_byte.saturating_sub(est_byte);
            return Some(ProbeFilterPred::InSet {
              probe_col,
              sql_ty,
              value_li: list.into_iter().map(ProbeFilterValue::Uint).collect(),
            });
          }
        }
        if sql_ty == SqlType::Date || max.abs_diff(min) > RUNTIME_FILTER_MAX_RANGE_SPAN {
          return None;
        }
        if EST_RANGE_BYTE > *remaining_byte {
          return None;
        }
        *remaining_byte = remaining_byte.saturating_sub(EST_RANGE_BYTE);
        Some(ProbeFilterPred::Range {
          probe_col,
          sql_ty,
          min: ProbeFilterValue::Uint(min),
          max: ProbeFilterValue::Uint(max),
        })
      }
    }
  }
}

fn extract_probe_filter_value(datum: Datum<'_>, family: ProbeFilterFamily) -> Option<ProbeFilterValue> {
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
    (ProbeFilterFamily::Date, Datum::Date(days)) => Some(ProbeFilterValue::Int(encode_date_wire(days))),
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
    _ => false,
  }
}

impl<B: KvClient> HashJoinExec<B> {
  /// Builds and injects bounded equi-join runtime filters into a probe-side
  /// `TiKvDagExec` `Selection` when join semantics preserve no unmatched probe
  /// rows (`INNER`, `SEMI`, `RIGHT`).
  fn push_probe_runtime_filter(&mut self) {
    let mut build_row = 0usize;
    for chunk in &self.build_chunk_li {
      build_row = build_row.saturating_add(chunk.row_len());
      if build_row > RUNTIME_FILTER_MAX_BUILD_ROW {
        return;
      }
    }
    if !matches!(self.kind, JoinKind::Inner | JoinKind::Semi | JoinKind::Right) {
      return;
    }
    if self.build_key_li.is_empty() || self.build_key_li.len() != self.probe_key_li.len() {
      return;
    }
    if !has_probe_dag(&self.probe) {
      return;
    }
    let probe_schema = self.probe.schema();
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
          let _ = inject_into_probe_dag(&mut self.probe, &[ProbeFilterPred::AlwaysFalse]);
          return;
        }
      }
    }
    if saw_eligible_key && any_non_null && !pred_li.is_empty() {
      let _ = inject_into_probe_dag(&mut self.probe, &pred_li);
    }
  }
}
