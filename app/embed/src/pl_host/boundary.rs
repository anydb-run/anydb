//! Constraint, aggregate and literal helpers for host evaluation.

use anydb_catalog::ColumnMeta;

use super::*;

/// Slot and statement timestamp shared by aggregate evaluation.
#[derive(Clone, Copy)]
pub(crate) struct AggEvalCtx<'a> {
  pub(crate) slot: &'a SlotValue,
  pub(crate) now_micro: Option<i64>,
}

/// Checks whether `candidate` violates an active PK/unique constraint or plain unique index.
pub(crate) fn has_unique_conflict(
  meta: &TableMeta,
  row_li: &[DataRow],
  candidate: &[OwnedDatum],
  skip: Option<usize>,
) -> bool {
  find_unique_conflict_idx(meta, row_li, candidate, None, skip).is_some()
}

/// Finds the first conflicting row index for either the named arbiter columns (`Some`)
/// or any unique constraint/index (`None`).
pub(crate) fn find_unique_conflict_idx(
  meta: &TableMeta,
  row_li: &[DataRow],
  candidate: &[OwnedDatum],
  arbiter_col_li: Option<&[ColId]>,
  skip: Option<usize>,
) -> Option<usize> {
  let target = arbiter_col_li.filter(|col_li| !col_li.is_empty());
  for constraint in &meta.constraint_li {
    if !constraint.conenforced
      || !matches!(
        constraint.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique
      )
    {
      continue;
    }
    if target.is_some_and(|arb| !same_col_set(&constraint.col_li, arb)) {
      continue;
    }
    if let Some(idx_li) = resolve_col_idx_li(meta, &constraint.col_li)
      && let Some(pos) = tuple_conflict_idx(&idx_li, false, row_li, candidate, skip)
    {
      return Some(pos);
    }
  }
  for index in &meta.index_li {
    if !index.unique
      || !index.state.is_public()
      || index.key_col_li.is_empty()
      || index.expr_raw.is_some()
      || index.pred_raw.is_some()
    {
      continue;
    }
    if target.is_some_and(|arb| !same_col_set(&index.key_col_li, arb)) {
      continue;
    }
    if let Some(idx_li) = resolve_col_idx_li(meta, &index.key_col_li)
      && let Some(pos) =
        tuple_conflict_idx(&idx_li, index.nulls_not_distinct, row_li, candidate, skip)
    {
      return Some(pos);
    }
  }
  None
}

fn same_col_set(left: &[ColId], right: &[ColId]) -> bool {
  left.len() == right.len()
    && left.iter().all(|c| right.contains(c))
    && right.iter().all(|c| left.contains(c))
}

pub(crate) fn resolve_col_idx_li(meta: &TableMeta, col_li: &[ColId]) -> Option<Vec<usize>> {
  let mut idx_li = Vec::with_capacity(col_li.len());
  for cid in col_li {
    let idx = meta
      .column_li
      .iter()
      .position(|c| !c.dropped && c.col_id == *cid)?;
    idx_li.push(idx);
  }
  (!idx_li.is_empty()).then_some(idx_li)
}

pub(crate) fn tuple_conflict_idx(
  idx_li: &[usize],
  nulls_not_distinct: bool,
  row_li: &[DataRow],
  candidate: &[OwnedDatum],
  skip: Option<usize>,
) -> Option<usize> {
  if !nulls_not_distinct
    && idx_li
      .iter()
      .any(|&idx| candidate.get(idx).is_none_or(OwnedDatum::is_null))
  {
    return None;
  }
  row_li.iter().enumerate().find_map(|(pos, existing)| {
    (Some(pos) != skip
      && idx_li.iter().all(|&idx| {
        existing.get(idx) == candidate.get(idx)
          && (nulls_not_distinct || candidate.get(idx).is_some_and(|d| !d.is_null()))
      }))
    .then_some(pos)
  })
}

pub(crate) fn slot_with_agg(
  slot: &SlotValue,
  group_cnt: usize,
  ref_li: &[u32],
  row: &[OwnedDatum],
) -> SlotValue {
  let mut row_slot = slot.clone();
  for (offset, &agg_idx) in ref_li.iter().enumerate() {
    let idx = agg_idx as usize;
    if row_slot.agg_li.len() <= idx {
      row_slot.agg_li.resize(idx + 1, OwnedDatum::Null);
    }
    row_slot.agg_li[idx] = row
      .get(group_cnt.saturating_add(offset))
      .cloned()
      .unwrap_or(OwnedDatum::Null);
  }
  row_slot
}

pub(crate) fn agg_having_ok(
  plan: &PlanRef<'_>,
  having: Option<ExprId>,
  ref_li: &[u32],
  group_cnt: usize,
  row: &[OwnedDatum],
  eval: AggEvalCtx<'_>,
) -> PlResult<bool> {
  let Some(pred) = having else {
    return Ok(true);
  };
  let row_slot = slot_with_agg(eval.slot, group_cnt, ref_li, row);
  predicate_holds_at(plan, pred, row, &row_slot, eval.now_micro).map_err(pl_host_error)
}

pub(crate) fn group_key_eq(left: &[OwnedDatum], right: &[OwnedDatum]) -> bool {
  left.len() == right.len()
    && left
      .iter()
      .zip(right)
      .all(|(l, r)| cmp_datum(l, r) == Ordering::Equal)
}

pub(crate) fn eval_agg_item_li(
  plan: &PlanRef<'_>,
  ref_slice: &[u32],
  row_li: &[DataRow],
  eval: AggEvalCtx<'_>,
) -> PlResult<Vec<OwnedDatum>> {
  let mut out_row = Vec::with_capacity(ref_slice.len());
  for &agg_idx in ref_slice {
    let item = plan
      .agg_item_li
      .get(agg_idx as usize)
      .ok_or_else(|| PlError::raise("XX000", "aggregate item invalid"))?;
    let val = match item.func {
      AggFunc::Count => {
        let cnt = match item.arg {
          None => row_li.len() as i64,
          Some(expr) => row_li
            .iter()
            .filter(|r| {
              eval_expr_at(plan, expr, r, eval.slot, eval.now_micro)
                .ok()
                .is_some_and(|d| !d.is_null())
            })
            .count() as i64,
        };
        OwnedDatum::Int8(cnt)
      }
      AggFunc::Sum => {
        let mut sum = 0_i64;
        let mut any = false;
        if let Some(expr) = item.arg {
          for r in row_li {
            if let Ok(d) = eval_expr_at(plan, expr, r, eval.slot, eval.now_micro)
              && let Some(n) = datum_to_i64(&d)
            {
              sum = sum.saturating_add(n);
              any = true;
            }
          }
        }
        if any {
          OwnedDatum::Int8(sum)
        } else {
          OwnedDatum::Null
        }
      }
      AggFunc::Min | AggFunc::Max => {
        let mut best: Option<OwnedDatum> = None;
        if let Some(expr) = item.arg {
          for r in row_li {
            if let Ok(d) = eval_expr_at(plan, expr, r, eval.slot, eval.now_micro)
              && !d.is_null()
            {
              best = match best {
                None => Some(d),
                Some(cur) => {
                  let ord = cmp_datum(&d, &cur);
                  let better = if item.func == AggFunc::Min {
                    ord == Ordering::Less
                  } else {
                    ord == Ordering::Greater
                  };
                  Some(if better { d } else { cur })
                }
              };
            }
          }
        }
        best.unwrap_or(OwnedDatum::Null)
      }
      _ => OwnedDatum::Null,
    };
    out_row.push(val);
  }
  Ok(out_row)
}

pub(crate) fn datum_to_i64(datum: &OwnedDatum) -> Option<i64> {
  match datum {
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

/// Whether `text` contains `word` as a whole identifier, case-insensitively.
pub(crate) fn word_in_text(text: &str, word: &str) -> bool {
  if word.is_empty() {
    return false;
  }
  let text = text.to_ascii_lowercase();
  let bytes = text.as_bytes();
  let mut start = 0;
  while let Some(pos) = text.get(start..).and_then(|tail| tail.find(word)) {
    let idx = start + pos;
    let end = idx + word.len();
    let ident = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    let before = idx == 0 || !ident(bytes.get(idx - 1).copied().unwrap_or(b' '));
    let after = end == bytes.len() || !ident(bytes.get(end).copied().unwrap_or(b' '));
    if before && after {
      return true;
    }
    start = idx + 1;
  }
  false
}

/// Renders a row image as a single typed `SELECT ...` projection (`WITH new AS (...)`).
pub(crate) fn select_row_sql(meta: &TableMeta, img: &RowImage) -> String {
  let mut part_li = Vec::new();
  for (idx, col) in meta.column_li.iter().enumerate() {
    if col.dropped {
      continue;
    }
    let val = img.val_li.get(idx).unwrap_or(&OwnedDatum::Null);
    let lit = datum_sql_literal(val, col);
    part_li.push(format!("{lit} AS \"{}\"", col.name.replace('"', "\"\"")));
  }
  if part_li.is_empty() {
    String::from("SELECT 1")
  } else {
    format!("SELECT {}", part_li.join(", "))
  }
}

/// Formats an [`OwnedDatum`] into a SQL literal with an explicit type annotation.
pub(crate) fn datum_sql_literal(datum: &OwnedDatum, col: &ColumnMeta) -> String {
  let ty_name = sql_type_name(col);
  match datum {
    OwnedDatum::Null => format!("NULL::{ty_name}"),
    OwnedDatum::Bool(true) => String::from("TRUE"),
    OwnedDatum::Bool(false) => String::from("FALSE"),
    OwnedDatum::Int2(v) => v.to_string(),
    OwnedDatum::Int4(v) => v.to_string(),
    OwnedDatum::Int8(v) => v.to_string(),
    OwnedDatum::Float4(v) => format!("{v}::float4"),
    OwnedDatum::Float8(v) => format!("{v}::float8"),
    // A bit string is stored as `'0'`/`'1'` text, so the literal must carry the
    // declared width or the binder truncates it to a single bit. An untyped
    // `bit` column has no width to render, and `B'...'` keeps the exact count.
    OwnedDatum::Text(v) if matches!(col.pg_type, SqlType::Bit | SqlType::VarBit) => {
      if col.pg_type == SqlType::Bit
        && col.typmod <= 0
        && !v.is_empty()
        && v.bytes().all(|byte| matches!(byte, b'0' | b'1'))
      {
        format!("B'{v}'")
      } else {
        format!("'{}'::{ty_name}", v.replace('\'', "''"))
      }
    }
    OwnedDatum::Text(v) => format!("'{}'", v.replace('\'', "''")),
    OwnedDatum::Numeric(n) => n.to_string(),
    other => format!("'{}'::{ty_name}", format!("{other:?}").replace('\'', "''")),
  }
}

/// SQL type spelling carrying the column's modifier when it has one.
fn sql_type_name(col: &ColumnMeta) -> String {
  match col.pg_type {
    SqlType::Bit if col.typmod > 0 => format!("bit({})", col.typmod),
    SqlType::VarBit if col.typmod > 0 => format!("varbit({})", col.typmod),
    other => String::from(sql_type_keyword(other)),
  }
}

const fn sql_type_keyword(ty: SqlType) -> &'static str {
  match ty {
    SqlType::Bool => "bool",
    SqlType::Int2 => "int2",
    SqlType::Int4 => "int4",
    SqlType::Int8 => "int8",
    SqlType::Float4 => "float4",
    SqlType::Float8 => "float8",
    SqlType::Numeric => "numeric",
    SqlType::Bit => "bit",
    SqlType::VarBit => "varbit",
    _ => "text",
  }
}
