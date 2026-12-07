//! `LIKE` and `WHERE` filtering of rendered `SHOW` rows.

use anydb_sql_ir::{BinaryOp, IrExpr, UnaryOp};

/// Case-insensitive `LIKE` matcher with `%` and `_` wildcards.
pub(super) fn like_match(pattern: &str, value: &str) -> bool {
  let pat: Vec<char> = pattern.to_lowercase().chars().collect();
  let text: Vec<char> = value.to_lowercase().chars().collect();
  let (mut pi, mut ti) = (0_usize, 0_usize);
  let mut star = None;
  let mut mark = 0_usize;
  while ti < text.len() {
    if pi < pat.len() && (pat[pi] == '_' || pat[pi] == text[ti]) {
      pi += 1;
      ti += 1;
    } else if pi < pat.len() && pat[pi] == '%' {
      star = Some(pi);
      mark = ti;
      pi += 1;
    } else if let Some(position) = star {
      pi = position + 1;
      mark += 1;
      ti = mark;
    } else {
      return false;
    }
  }
  while pi < pat.len() && pat[pi] == '%' {
    pi += 1;
  }
  pi == pat.len()
}

/// Evaluates one `SHOW ... WHERE` predicate over a rendered row.
pub(super) fn eval_where(expr: &IrExpr, col_li: &[String], row: &[Option<String>]) -> bool {
  expr_bool(expr, col_li, row).unwrap_or_default()
}

/// Evaluates one predicate expression.
pub(super) fn expr_bool(expr: &IrExpr, col_li: &[String], row: &[Option<String>]) -> Option<bool> {
  match expr {
    IrExpr::Bool(flag) => Some(*flag),
    IrExpr::Unary {
      op: UnaryOp::Not,
      expr,
    } => expr_bool(expr, col_li, row).map(|value| !value),
    IrExpr::Binary { op, left, right } => match op {
      BinaryOp::And => Some(
        expr_bool(left, col_li, row).unwrap_or(false)
          && expr_bool(right, col_li, row).unwrap_or(false),
      ),
      BinaryOp::Or => Some(
        expr_bool(left, col_li, row).unwrap_or(false)
          || expr_bool(right, col_li, row).unwrap_or(false),
      ),
      _ => compare(op, left, right, col_li, row),
    },
    IrExpr::Like {
      expr,
      pattern,
      negated,
      ..
    } => {
      let value = expr_value(expr, col_li, row)?;
      let pattern = expr_value(pattern, col_li, row)?;
      Some(like_match(&pattern, &value) != *negated)
    }
    IrExpr::IsNull { expr, negated } => {
      let is_null = expr_value(expr, col_li, row).is_none();
      Some(is_null != *negated)
    }
    IrExpr::InList {
      expr,
      item_li,
      negated,
    } => {
      let value = expr_value(expr, col_li, row)?;
      let found = item_li
        .iter()
        .any(|item| expr_value(item, col_li, row).is_some_and(|item| item == value));
      Some(found != *negated)
    }
    IrExpr::Between {
      expr,
      low,
      high,
      negated,
      ..
    } => {
      let value = expr_value(expr, col_li, row)?;
      let low = expr_value(low, col_li, row)?;
      let high = expr_value(high, col_li, row)?;
      let inside = value >= low && value <= high;
      Some(inside != *negated)
    }
    _ => expr_value(expr, col_li, row).map(|value| !value.is_empty() && value != "0"),
  }
}

/// Evaluates one comparison operator.
pub(super) fn compare(
  op: &BinaryOp,
  left: &IrExpr,
  right: &IrExpr,
  col_li: &[String],
  row: &[Option<String>],
) -> Option<bool> {
  let left = expr_value(left, col_li, row)?;
  let right = expr_value(right, col_li, row)?;
  let (left_num, right_num) = (left.parse::<f64>().ok(), right.parse::<f64>().ok());
  let ordering = match (left_num, right_num) {
    (Some(left), Some(right)) => left.partial_cmp(&right)?,
    _ => left.cmp(&right),
  };
  Some(match op {
    BinaryOp::Eq => ordering.is_eq(),
    BinaryOp::NotEq => !ordering.is_eq(),
    BinaryOp::Lt => ordering.is_lt(),
    BinaryOp::LtEq => ordering.is_le(),
    BinaryOp::Gt => ordering.is_gt(),
    BinaryOp::GtEq => ordering.is_ge(),
    _ => false,
  })
}

/// Evaluates one scalar expression to its text form.
pub(super) fn expr_value(
  expr: &IrExpr,
  col_li: &[String],
  row: &[Option<String>],
) -> Option<String> {
  match expr {
    IrExpr::Null => None,
    IrExpr::Bool(flag) => Some(u8::from(*flag).to_string()),
    IrExpr::Int(value) => Some(value.to_string()),
    IrExpr::Uint(value) => Some(value.to_string()),
    IrExpr::Float(value) => Some(value.to_string()),
    IrExpr::Numeric(value) => Some(value.to_string()),
    IrExpr::Text(value) => Some(value.to_string()),
    IrExpr::Column { name, .. } => col_li
      .iter()
      .position(|column| column.eq_ignore_ascii_case(name.as_str()))
      .and_then(|index| row.get(index).cloned().flatten()),
    IrExpr::Cast { expr, .. } => expr_value(expr, col_li, row),
    _ => None,
  }
}
