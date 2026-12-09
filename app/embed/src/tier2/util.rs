//! Shared Tier-2 helpers.

use super::*;

/// Evaluates generated columns on `row` through `host`.
pub(crate) fn recompute_generated_with_host(
  meta: &TableMeta,
  row: &mut RowImage,
  host: &mut EmbedRoutineHost,
) -> Result<(), Tier2Error> {
  for (idx, col) in meta.column_li.iter().enumerate() {
    if col.dropped || col.attgenerated == GeneratedKind::None {
      continue;
    }
    let Some(OwnedDatum::Text(expr_sql)) = &col.default_val else {
      continue;
    };
    let val = host
      .eval_row_expr(meta, expr_sql.as_str(), None, Some(row))
      .map_err(Tier2Error::from_pl)?;
    // The expression result must match the declared column type before the
    // row is encoded; otherwise a wider literal produces an undecodable cell.
    let val =
      coerce_for_column(col, val).map_err(|err| Tier2Error::message(err.message.to_string()))?;
    if let Some(slot) = row.val_li.get_mut(idx) {
      *slot = val;
    }
  }
  Ok(())
}

/// Converts a scalar datum into a partition routing key value when supported.
pub fn datum_to_part_value(datum: &OwnedDatum) -> Option<PartValue> {
  match datum {
    OwnedDatum::Int2(v) => Some(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int4(v) => Some(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int8(v) => Some(PartValue::Int(*v)),
    OwnedDatum::Text(s) => Some(PartValue::Text(s.clone())),
    OwnedDatum::Bool(b) => Some(PartValue::Int(i64::from(*b))),
    _ => None,
  }
}
