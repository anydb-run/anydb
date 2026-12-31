//! Vectorized `EXTRACT(YEAR/MONTH/DAY FROM date)` and `DATE_PART(...)`.

use anydb_base::{ColumnView, Datum};
use pg_temporal_wire::civil_from_day;

use super::{
  tree::eval_node,
  tree_buf::{BatchCol, BatchScratch, EvalVal, copy_null_words, is_bit_set},
};
use crate::{
  error::Result,
  eval::EvalPolicy,
  func::FuncId,
  ir::{ExprId, ExprIr, ExprNode},
};

/// Bundle of extract call arguments to keep parameter lists compact.
pub(super) struct ExtractReq {
  pub(super) id: FuncId,
  pub(super) field_id: ExprId,
  pub(super) source_id: ExprId,
}

#[derive(Debug, Clone, Copy)]
enum DateField {
  Year,
  Month,
  Day,
}

fn parse_date_field(field: &str) -> Option<DateField> {
  let s = field.strip_suffix('s').unwrap_or(field);
  if s.eq_ignore_ascii_case("year") {
    Some(DateField::Year)
  } else if s.eq_ignore_ascii_case("month") {
    Some(DateField::Month)
  } else if s.eq_ignore_ascii_case("day") {
    Some(DateField::Day)
  } else {
    None
  }
}

/// Vectorized `EXTRACT(YEAR/MONTH/DAY FROM date)` and `DATE_PART(...)`.
pub(super) fn eval_extract<'a, V: ColumnView>(
  req: ExtractReq,
  ir: &ExprIr<'_>,
  view: &'a V,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<EvalVal<'a>>> {
  let field_text = match ir.node(req.field_id) {
    Some(ExprNode::Text(t)) => *t,
    Some(ExprNode::Param(slot)) => match param_li.get(*slot as usize) {
      Some(Datum::Text(t)) => *t,
      _ => return Ok(None),
    },
    _ => return Ok(None),
  };
  let Some(field) = parse_date_field(field_text) else {
    return Ok(None);
  };
  let Some(src) = eval_node(ir, req.source_id, view, param_li, policy, scratch)? else {
    return Ok(None);
  };
  let row_len = view.row_len();
  let (slice, owned_vals, null_li) = match src {
    EvalVal::DateRef(s, null) => (&s[..row_len], None, copy_null_words(null, row_len, scratch)),
    EvalVal::Owned(BatchCol::Date { val_li, null_li }) => (&[][..], Some(val_li), null_li),
    other => {
      other.recycle(scratch);
      return Ok(None);
    }
  };
  let days = owned_vals.as_deref().unwrap_or(slice);
  let as_float = matches!(req.id, FuncId::DatePart | FuncId::DatePartTs);
  if as_float {
    let mut out = scratch.take_f64(row_len);
    for (row, &d) in days.iter().enumerate() {
      if is_bit_set(&null_li, row) {
        out.push(0.0);
        continue;
      }
      let Some((y, m, day)) =
        civil_from_day(i64::from(d)).filter(|(y, ..)| (-9999..=9999).contains(y))
      else {
        scratch.put_f64(out);
        scratch.put_u64(null_li);
        if let Some(v) = owned_vals {
          scratch.put_i32(v);
        }
        return Ok(None);
      };
      let y = y as i32;
      let v = match field {
        DateField::Year => f64::from(y),
        DateField::Month => f64::from(m),
        DateField::Day => f64::from(day),
      };
      out.push(v);
    }
    if let Some(v) = owned_vals {
      scratch.put_i32(v);
    }
    Ok(Some(EvalVal::Owned(BatchCol::Float8 {
      val_li: out,
      null_li,
    })))
  } else {
    let mut out = scratch.take_i64(row_len);
    for (row, &d) in days.iter().enumerate() {
      if is_bit_set(&null_li, row) {
        out.push(0);
        continue;
      }
      let Some((y, m, day)) =
        civil_from_day(i64::from(d)).filter(|(y, ..)| (-9999..=9999).contains(y))
      else {
        scratch.put_i64(out);
        scratch.put_u64(null_li);
        if let Some(v) = owned_vals {
          scratch.put_i32(v);
        }
        return Ok(None);
      };
      let y = y as i32;
      let v = match field {
        DateField::Year => i64::from(y),
        DateField::Month => i64::from(m),
        DateField::Day => i64::from(day),
      };
      out.push(v);
    }
    if let Some(v) = owned_vals {
      scratch.put_i32(v);
    }
    Ok(Some(EvalVal::Owned(BatchCol::Dec64 {
      val_li: out,
      scale: 0,
      null_li,
    })))
  }
}
