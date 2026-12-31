//! Shared `ColumnView` and `ColumnSink` helpers for `batch_parity_test`.

use anydb_base::{ColumnView, Datum, OwnedDatum, VIEW_WORD_BIT};
use anydb_expr::{
  BinaryOp, ColumnSink, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, eval_batch_project_into,
  eval_row,
};
use anydb_spi_type::SqlType;

/// One typed dense column used by the parity tests.
#[derive(Clone)]
pub(super) enum ColData {
  Int4(Vec<i32>),
  Int8(Vec<i64>),
  Float4(Vec<f32>),
  Float8(Vec<f64>),
}

impl ColData {
  fn kind(&self) -> SqlType {
    match self {
      Self::Int4(_) => SqlType::Int4,
      Self::Int8(_) => SqlType::Int8,
      Self::Float4(_) => SqlType::Float4,
      Self::Float8(_) => SqlType::Float8,
    }
  }

  fn datum(&self, row: usize) -> Datum<'static> {
    match self {
      Self::Int4(v) => Datum::Int4(v[row]),
      Self::Int8(v) => Datum::Int8(v[row]),
      Self::Float4(v) => Datum::Float4(v[row]),
      Self::Float8(v) => Datum::Float8(v[row]),
    }
  }

  fn len(&self) -> usize {
    match self {
      Self::Int4(v) => v.len(),
      Self::Int8(v) => v.len(),
      Self::Float4(v) => v.len(),
      Self::Float8(v) => v.len(),
    }
  }
}

/// Test column store implementing [`ColumnView`] with optional sparse selection.
#[derive(Clone)]
pub(super) struct ColView {
  col_li: Vec<(ColData, Vec<u64>)>,
  sel_li: Option<Vec<usize>>,
}

impl ColView {
  pub(super) fn new(col_li: Vec<(ColData, Vec<u64>)>) -> Self {
    Self {
      col_li,
      sel_li: None,
    }
  }

  pub(super) fn with_selection(mut self, sel_li: Vec<usize>) -> Self {
    self.sel_li = Some(sel_li);
    self
  }

  pub(super) fn get(&self, logical_row: usize, col: usize) -> Datum<'static> {
    let phys = self.physical_row(logical_row).expect("physical row");
    if self.is_null(col, logical_row) {
      Datum::Null
    } else {
      self.col_li[col].0.datum(phys)
    }
  }
}

impl ColumnView for ColView {
  fn row_len(&self) -> usize {
    match &self.sel_li {
      Some(sel_li) => sel_li.len(),
      None => self.col_li.first().map_or(0, |(data, _)| data.len()),
    }
  }

  fn col_len(&self) -> usize {
    self.col_li.len()
  }

  fn col_ty(&self, col: usize) -> Option<SqlType> {
    self.col_li.get(col).map(|(data, _)| data.kind())
  }

  fn is_null(&self, col: usize, row: usize) -> bool {
    let Some(phys) = self.physical_row(row) else {
      return true;
    };
    let Some((_, null_word_li)) = self.col_li.get(col) else {
      return true;
    };
    let word = phys / VIEW_WORD_BIT;
    let bit = phys % VIEW_WORD_BIT;
    null_word_li
      .get(word)
      .is_some_and(|w| ((w >> bit) & 1) != 0)
  }

  fn physical_row(&self, row: usize) -> Option<usize> {
    match &self.sel_li {
      Some(sel_li) => sel_li.get(row).copied(),
      None => (row < self.row_len()).then_some(row),
    }
  }

  fn is_dense(&self) -> bool {
    self.sel_li.is_none()
  }

  fn i32_lane(&self, col: usize) -> Option<&[i32]> {
    match &self.col_li.get(col)?.0 {
      ColData::Int4(v) => Some(v.as_slice()),
      _ => None,
    }
  }

  fn i64_lane(&self, col: usize) -> Option<&[i64]> {
    match &self.col_li.get(col)?.0 {
      ColData::Int8(v) => Some(v.as_slice()),
      _ => None,
    }
  }

  fn f32_lane(&self, col: usize) -> Option<&[f32]> {
    match &self.col_li.get(col)?.0 {
      ColData::Float4(v) => Some(v.as_slice()),
      _ => None,
    }
  }

  fn f64_lane(&self, col: usize) -> Option<&[f64]> {
    match &self.col_li.get(col)?.0 {
      ColData::Float8(v) => Some(v.as_slice()),
      _ => None,
    }
  }

  fn null_word_li(&self, col: usize) -> Option<&[u64]> {
    let words = &self.col_li.get(col)?.1;
    (!words.is_empty()).then_some(words.as_slice())
  }
}

/// Sink collecting projected values into owning datums.
#[derive(Default)]
pub(super) struct OwnedSink {
  pub(super) value_li: Vec<OwnedDatum>,
}

impl ColumnSink for OwnedSink {
  fn push_null(&mut self) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Null);
    Ok(())
  }

  fn push_i32(&mut self, value: i32) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Int4(value));
    Ok(())
  }

  fn push_i64(&mut self, value: i64) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Int8(value));
    Ok(())
  }

  fn push_f32(&mut self, value: f32) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Float4(value));
    Ok(())
  }

  fn push_f64(&mut self, value: f64) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Float8(value));
    Ok(())
  }

  fn push_i32_slice(&mut self, value_li: &[i32]) -> anydb_expr::Result<()> {
    self
      .value_li
      .extend(value_li.iter().map(|&v| OwnedDatum::Int4(v)));
    Ok(())
  }

  fn push_f32_slice(&mut self, value_li: &[f32]) -> anydb_expr::Result<()> {
    self
      .value_li
      .extend(value_li.iter().map(|&v| OwnedDatum::Float4(v)));
    Ok(())
  }

  fn push_f64_slice(&mut self, value_li: &[f64]) -> anydb_expr::Result<()> {
    self
      .value_li
      .extend(value_li.iter().map(|&v| OwnedDatum::Float8(v)));
    Ok(())
  }
}

/// A view whose only column has no contiguous lane, like an owning batch cell.
pub(super) struct OwningView {
  pub(super) row_len: usize,
}

impl ColumnView for OwningView {
  fn row_len(&self) -> usize {
    self.row_len
  }

  fn col_len(&self) -> usize {
    1
  }

  fn col_ty(&self, _col: usize) -> Option<SqlType> {
    Some(SqlType::Int4)
  }

  fn is_null(&self, _col: usize, _row: usize) -> bool {
    false
  }
}

/// Sink used to verify a declined projection writes nothing.
#[derive(Default)]
pub(super) struct CountSink {
  pub(super) pushed: usize,
}

impl ColumnSink for CountSink {
  fn push_null(&mut self) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }

  fn push_i32(&mut self, _value: i32) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }

  fn push_i64(&mut self, _value: i64) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }

  fn push_f32(&mut self, _value: f32) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }

  fn push_f64(&mut self, _value: f64) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }
}

pub(super) fn null_words<T>(row_li: &[Option<T>]) -> Vec<u64> {
  let mut words = vec![0_u64; row_li.len().div_ceil(VIEW_WORD_BIT)];
  for (row, value) in row_li.iter().enumerate() {
    if value.is_none() {
      words[row / VIEW_WORD_BIT] |= 1_u64 << (row % VIEW_WORD_BIT);
    }
  }
  words
}

pub(super) fn build_i32(row_li: &[Option<i32>]) -> ColView {
  let value_li: Vec<i32> = row_li.iter().map(|v| v.unwrap_or(0)).collect();
  ColView::new(vec![(ColData::Int4(value_li), null_words(row_li))])
}

pub(super) fn build_i64_pair(left: &[Option<i64>], right: &[Option<i64>]) -> ColView {
  let len = left.len().min(right.len());
  let left = &left[..len];
  let right = &right[..len];
  let left_vals: Vec<i64> = left.iter().map(|v| v.unwrap_or(0)).collect();
  let right_vals: Vec<i64> = right.iter().map(|v| v.unwrap_or(0)).collect();
  ColView::new(vec![
    (ColData::Int8(left_vals), null_words(left)),
    (ColData::Int8(right_vals), null_words(right)),
  ])
}

pub(super) fn build_float4(value_li: &[Option<f32>]) -> ColView {
  let vals: Vec<f32> = value_li.iter().map(|v| v.unwrap_or(0.0)).collect();
  ColView::new(vec![(ColData::Float4(vals), null_words(value_li))])
}

pub(super) fn build_float8(value_li: &[Option<f64>]) -> ColView {
  let vals: Vec<f64> = value_li.iter().map(|v| v.unwrap_or(0.0)).collect();
  ColView::new(vec![(ColData::Float8(vals), null_words(value_li))])
}

pub(super) fn mask_to_rows(mask: &[u64], row_len: usize) -> Vec<usize> {
  (0..row_len)
    .filter(|row| {
      mask
        .get(row / VIEW_WORD_BIT)
        .is_some_and(|w| ((w >> (row % VIEW_WORD_BIT)) & 1) != 0)
    })
    .collect()
}

pub(super) fn eval_project_checked(
  ir: &ExprIr<'_>,
  root: ExprId,
  view: &ColView,
) -> anydb_expr::Result<Vec<OwnedDatum>> {
  let mut sink = OwnedSink::default();
  let handled = eval_batch_project_into(ir, root, view, &[], EvalPolicy::PG, &mut sink)?;
  assert!(handled, "expected SIMD projection path to handle shape");
  Ok(sink.value_li)
}

pub(super) fn operator(index: u8) -> BinaryOp {
  match index % 6 {
    0 => BinaryOp::Eq,
    1 => BinaryOp::Ne,
    2 => BinaryOp::Lt,
    3 => BinaryOp::Le,
    4 => BinaryOp::Gt,
    _ => BinaryOp::Ge,
  }
}

pub(super) fn scalar_selection(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  view: &ColView,
) -> Vec<usize> {
  let ir = ExprIr::new(node_li, arg_li);
  let mut out = Vec::new();
  let mut col_li = Vec::new();
  for row in 0..view.row_len() {
    col_li.clear();
    for col in 0..view.col_len() {
      col_li.push(view.get(row, col));
    }
    let ctx = EvalCtx::new(&col_li, &[]);
    if matches!(
      eval_row(&ir, root, &ctx).expect("scalar eval"),
      Datum::Bool(true)
    ) {
      out.push(row);
    }
  }
  out
}

pub(super) fn eval_rows(ir: &ExprIr<'_>, root: ExprId, view: &ColView) -> Vec<OwnedDatum> {
  let mut out = Vec::new();
  for row in 0..view.row_len() {
    let col_li = [view.get(row, 0)];
    let ctx = EvalCtx::new(&col_li, &[]);
    out.push(eval_row(ir, root, &ctx).expect("scalar eval").into_owned());
  }
  out
}
