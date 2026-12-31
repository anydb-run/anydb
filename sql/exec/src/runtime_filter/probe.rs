//! Probe-side runtime filters pushed into local table scans.

use anydb_base::OwnedDatum;
use anydb_spi_type::SqlType;

/// Wire comparison domain shared by probe-side runtime filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeFilterFamily {
  /// Signed 8/16/32/64-bit integer.
  SignedInt,
  /// Unsigned 8/16/32/64-bit integer or `oid`.
  UnsignedInt,
  /// Calendar date encoded via `encode_date_wire`.
  Date,
  /// Microseconds since midnight.
  Time,
  /// Microseconds since Unix epoch.
  Timestamp,
}

/// Maps a SQL type onto its binary-order-preserving runtime filter domain.
pub(crate) const fn probe_filter_family(ty: SqlType) -> Option<ProbeFilterFamily> {
  match ty {
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => {
      Some(ProbeFilterFamily::SignedInt)
    }
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid => {
      Some(ProbeFilterFamily::UnsignedInt)
    }
    SqlType::Date => Some(ProbeFilterFamily::Date),
    SqlType::Time => Some(ProbeFilterFamily::Time),
    SqlType::Timestamp | SqlType::TimestampTz => Some(ProbeFilterFamily::Timestamp),
    _ => None,
  }
}

/// One typed constant encoded into a probe-side runtime filter predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ProbeFilterValue {
  /// Signed 64-bit value (integers, `date`, `time`, `timestamp`).
  Int(i64),
  /// Unsigned 64-bit value (`uint*`, `oid`).
  Uint(u64),
}

/// One conjunctive runtime filter predicate pushed to a probe-side scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProbeFilterPred {
  /// Constant false (`0 = 1`) when the build side has zero non-null keys.
  AlwaysFalse,
  /// Single exact equality (`col = value`).
  Eq {
    probe_col: usize,
    sql_ty: SqlType,
    value: ProbeFilterValue,
  },
  /// Inclusive bounds (`col >= min AND col <= max`).
  Range {
    probe_col: usize,
    sql_ty: SqlType,
    min: ProbeFilterValue,
    max: ProbeFilterValue,
  },
  /// Small exact membership set (`col = v1 OR col = v2 OR ...`).
  InSet {
    probe_col: usize,
    sql_ty: SqlType,
    value_li: Vec<ProbeFilterValue>,
  },
}

impl ProbeFilterPred {
  pub(crate) const fn probe_col(&self) -> Option<usize> {
    match self {
      Self::AlwaysFalse => None,
      Self::Eq { probe_col, .. }
      | Self::Range { probe_col, .. }
      | Self::InSet { probe_col, .. } => Some(*probe_col),
    }
  }
}

/// Maximum estimated byte budget allowed for all pushed probe filter predicates.
pub(crate) const RUNTIME_FILTER_MAX_BYTE: usize = 16 * 1024;
/// Maximum fraction of a value domain a pushed range filter may cover.
const RANGE_COVERAGE_DENOMINATOR: u64 = 2;

/// Whether a range filter covers a small enough part of its SQL type domain.
pub(crate) fn runtime_filter_range_admitted(sql_ty: SqlType, span: u64) -> bool {
  if sql_ty == SqlType::Date {
    return false;
  }
  let Some(domain_span) = runtime_filter_domain_span(sql_ty) else {
    return true;
  };
  span <= domain_span / RANGE_COVERAGE_DENOMINATOR
}

fn runtime_filter_domain_span(sql_ty: SqlType) -> Option<u64> {
  match sql_ty {
    SqlType::Int1 | SqlType::Uint1 => Some(u64::from(u8::MAX)),
    SqlType::Int2 | SqlType::Uint2 => Some(u64::from(u16::MAX)),
    SqlType::Int4 | SqlType::Uint4 | SqlType::Oid => Some(u64::from(u32::MAX)),
    SqlType::Int8 | SqlType::Uint8 | SqlType::Timestamp | SqlType::TimestampTz => Some(u64::MAX),
    SqlType::Time => Some(24 * 60 * 60 * 1_000_000),
    _ => None,
  }
}

/// Estimated encoded size of one probe runtime filter predicate for budget checks.
pub(crate) fn probe_filter_encoded_byte(pred: &ProbeFilterPred) -> usize {
  match pred {
    ProbeFilterPred::AlwaysFalse => 24,
    ProbeFilterPred::Eq { .. } => 32,
    ProbeFilterPred::Range { .. } => 64,
    ProbeFilterPred::InSet { value_li, .. } => value_li.len().saturating_mul(32).max(32),
  }
}

fn datum_filter_value(datum: &OwnedDatum, sql_ty: SqlType) -> Option<ProbeFilterValue> {
  let family = probe_filter_family(sql_ty)?;
  match (family, datum) {
    (ProbeFilterFamily::SignedInt, OwnedDatum::Int1(v)) => {
      Some(ProbeFilterValue::Int(i64::from(*v)))
    }
    (ProbeFilterFamily::SignedInt, OwnedDatum::Int2(v)) => {
      Some(ProbeFilterValue::Int(i64::from(*v)))
    }
    (ProbeFilterFamily::SignedInt, OwnedDatum::Int4(v)) => {
      Some(ProbeFilterValue::Int(i64::from(*v)))
    }
    (ProbeFilterFamily::SignedInt, OwnedDatum::Int8(v)) => Some(ProbeFilterValue::Int(*v)),
    (ProbeFilterFamily::UnsignedInt, OwnedDatum::Uint1(v)) => {
      Some(ProbeFilterValue::Uint(u64::from(*v)))
    }
    (ProbeFilterFamily::UnsignedInt, OwnedDatum::Uint2(v)) => {
      Some(ProbeFilterValue::Uint(u64::from(*v)))
    }
    (ProbeFilterFamily::UnsignedInt, OwnedDatum::Uint4(v)) => {
      Some(ProbeFilterValue::Uint(u64::from(*v)))
    }
    (ProbeFilterFamily::UnsignedInt, OwnedDatum::Uint8(v)) => Some(ProbeFilterValue::Uint(*v)),
    (ProbeFilterFamily::UnsignedInt, OwnedDatum::Oid(v)) => {
      Some(ProbeFilterValue::Uint(u64::from(*v)))
    }
    (ProbeFilterFamily::Date, OwnedDatum::Date(days)) => {
      Some(ProbeFilterValue::Int(anydb_tuple::encode_date_wire(*days)))
    }
    (ProbeFilterFamily::Time, OwnedDatum::Time(micro)) => Some(ProbeFilterValue::Int(*micro)),
    (ProbeFilterFamily::Timestamp, OwnedDatum::Timestamp(ts)) => {
      Some(ProbeFilterValue::Int(ts.as_microsecond()))
    }
    _ => None,
  }
}

/// O(1) slot membership tracker backed by a compact bit set.
pub(crate) struct SlotSeen {
  word_li: Vec<u64>,
}

impl SlotSeen {
  pub(crate) fn from_slots(slots: &[usize]) -> Self {
    let mut seen = Self {
      word_li: Vec::new(),
    };
    for &col in slots {
      seen.insert(col);
    }
    seen
  }

  pub(crate) fn insert(&mut self, col: usize) -> bool {
    let word_idx = col / u64::BITS as usize;
    if self.word_li.len() <= word_idx {
      self.word_li.resize(word_idx.saturating_add(1), 0);
    }
    let bit = 1_u64 << (col % u64::BITS as usize);
    let Some(word) = self.word_li.get_mut(word_idx) else {
      return false;
    };
    if *word & bit != 0 {
      return false;
    }
    *word |= bit;
    true
  }
}

/// Normalizes pushed predicates before accounting and evaluation.
fn normalize_probe_pred(pred: ProbeFilterPred) -> ProbeFilterPred {
  match pred {
    ProbeFilterPred::InSet {
      probe_col,
      sql_ty,
      mut value_li,
    } => {
      value_li.sort_unstable();
      value_li.dedup();
      match value_li.len() {
        0 => ProbeFilterPred::AlwaysFalse,
        1 => ProbeFilterPred::Eq {
          probe_col,
          sql_ty,
          value: value_li[0],
        },
        _ => ProbeFilterPred::InSet {
          probe_col,
          sql_ty,
          value_li,
        },
      }
    }
    other => other,
  }
}

/// Prepares budgeted probe runtime filter predicates for a `TableScanExec` and
/// ensures any referenced column slots are decoded.
pub(crate) fn prepare_scan_runtime_filters(
  pred_li: &[ProbeFilterPred],
  decode_slot_li: &mut Option<Vec<usize>>,
  filter_slot_li: &mut Vec<usize>,
) -> Vec<ProbeFilterPred> {
  let mut out = Vec::with_capacity(pred_li.len());
  let mut used_byte = 0usize;
  let mut decode_seen = decode_slot_li.as_deref().map(SlotSeen::from_slots);
  let mut filter_seen = (!filter_slot_li.is_empty()).then(|| SlotSeen::from_slots(filter_slot_li));
  for raw_pred in pred_li {
    let pred = normalize_probe_pred(raw_pred.clone());
    let pred_byte = probe_filter_encoded_byte(&pred);
    let chosen = if used_byte.saturating_add(pred_byte) > RUNTIME_FILTER_MAX_BYTE {
      let Some(fallback) = runtime_filter_range_fallback(&pred) else {
        continue;
      };
      let fb_byte = probe_filter_encoded_byte(&fallback);
      if used_byte.saturating_add(fb_byte) > RUNTIME_FILTER_MAX_BYTE {
        continue;
      }
      used_byte = used_byte.saturating_add(fb_byte);
      fallback
    } else {
      used_byte = used_byte.saturating_add(pred_byte);
      pred
    };
    if let Some(col) = chosen.probe_col() {
      if let (Some(slots), Some(seen)) = (decode_slot_li.as_mut(), decode_seen.as_mut())
        && seen.insert(col)
      {
        slots.push(col);
      }
      if let Some(seen) = filter_seen.as_mut()
        && seen.insert(col)
      {
        filter_slot_li.push(col);
      }
    }
    out.push(chosen);
  }
  out
}

/// Evaluates pushed runtime filters against one decoded probe row.
pub(crate) fn probe_filter_matches_row(pred_li: &[ProbeFilterPred], row: &[OwnedDatum]) -> bool {
  for pred in pred_li {
    let matched = match pred {
      ProbeFilterPred::AlwaysFalse => false,
      ProbeFilterPred::Eq {
        probe_col,
        sql_ty,
        value,
      } => row
        .get(*probe_col)
        .and_then(|datum| datum_filter_value(datum, *sql_ty))
        .is_some_and(|got| got == *value),
      ProbeFilterPred::Range {
        probe_col,
        sql_ty,
        min,
        max,
      } => row
        .get(*probe_col)
        .and_then(|datum| datum_filter_value(datum, *sql_ty))
        .is_some_and(|got| match (got, *min, *max) {
          (ProbeFilterValue::Int(v), ProbeFilterValue::Int(lo), ProbeFilterValue::Int(hi)) => {
            v >= lo && v <= hi
          }
          (ProbeFilterValue::Uint(v), ProbeFilterValue::Uint(lo), ProbeFilterValue::Uint(hi)) => {
            v >= lo && v <= hi
          }
          _ => false,
        }),
      ProbeFilterPred::InSet {
        probe_col,
        sql_ty,
        value_li,
      } => row
        .get(*probe_col)
        .and_then(|datum| datum_filter_value(datum, *sql_ty))
        .is_some_and(|got| value_li.binary_search(&got).is_ok()),
    };
    if !matched {
      return false;
    }
  }
  true
}

/// Downgrades an `InSet` runtime filter into an inclusive `Range` when it exceeds budget.
pub(crate) fn runtime_filter_range_fallback(pred: &ProbeFilterPred) -> Option<ProbeFilterPred> {
  let ProbeFilterPred::InSet {
    probe_col,
    sql_ty,
    value_li,
  } = pred
  else {
    return None;
  };
  let mut iter = value_li.iter();
  let first = *iter.next()?;
  match first {
    ProbeFilterValue::Int(mut min) => {
      let mut max = min;
      for val in iter {
        let ProbeFilterValue::Int(v) = *val else {
          return None;
        };
        min = min.min(v);
        max = max.max(v);
      }
      Some(ProbeFilterPred::Range {
        probe_col: *probe_col,
        sql_ty: *sql_ty,
        min: ProbeFilterValue::Int(min),
        max: ProbeFilterValue::Int(max),
      })
    }
    ProbeFilterValue::Uint(mut min) => {
      let mut max = min;
      for val in iter {
        let ProbeFilterValue::Uint(v) = *val else {
          return None;
        };
        min = min.min(v);
        max = max.max(v);
      }
      Some(ProbeFilterPred::Range {
        probe_col: *probe_col,
        sql_ty: *sql_ty,
        min: ProbeFilterValue::Uint(min),
        max: ProbeFilterValue::Uint(max),
      })
    }
  }
}
