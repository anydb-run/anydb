//! Parity and edge-case tests for the general columnar expression tree evaluator.

use core::cmp::Ordering;

use anydb_base::{ColumnView, Datum, OwnedDatum, SqlDecimal, TextLane, VIEW_WORD_BIT};
use anydb_expr::{
  BatchCol, BatchScratch, BinaryOp, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, UnaryOp,
  eval_batch_mask, eval_batch_mask_with_policy, eval_batch_tree, eval_row,
};
use anydb_spi_type::SqlType;

#[derive(Clone)]
enum TestCol {
  Bool(Vec<bool>, Vec<u64>),
  Int4(Vec<i32>, Vec<u64>),
  Int8(Vec<i64>, Vec<u64>),
  Float4(Vec<f32>, Vec<u64>),
  Float8(Vec<f64>, Vec<u64>),
  Dec64(Vec<i64>, i16, Vec<u64>),
  Dec128(Vec<i128>, i16, Vec<u64>),
  Date(Vec<i32>, Vec<u64>),
  Text(Vec<String>, Vec<u8>, Vec<u32>, Vec<u64>),
}

impl TestCol {
  fn text(items: Vec<Option<&str>>) -> Self {
    let mut buf = Vec::new();
    let mut off = Vec::with_capacity(items.len() + 1);
    off.push(0);
    let mut null = vec![0_u64; items.len().div_ceil(VIEW_WORD_BIT)];
    let mut owned = Vec::with_capacity(items.len());
    for (row, item) in items.into_iter().enumerate() {
      match item {
        Some(s) => {
          buf.extend_from_slice(s.as_bytes());
          owned.push(s.to_owned());
        }
        None => {
          null[row / VIEW_WORD_BIT] |= 1_u64 << (row % VIEW_WORD_BIT);
          owned.push(String::new());
        }
      }
      off.push(buf.len() as u32);
    }
    Self::Text(owned, buf, off, null)
  }

  fn ty(&self) -> SqlType {
    match self {
      Self::Bool(..) => SqlType::Bool,
      Self::Int4(..) => SqlType::Int4,
      Self::Int8(..) => SqlType::Int8,
      Self::Float4(..) => SqlType::Float4,
      Self::Float8(..) => SqlType::Float8,
      Self::Dec64(..) | Self::Dec128(..) => SqlType::Numeric,
      Self::Date(..) => SqlType::Date,
      Self::Text(..) => SqlType::Text,
    }
  }

  fn len(&self) -> usize {
    match self {
      Self::Bool(v, _) => v.len(),
      Self::Int4(v, _) => v.len(),
      Self::Int8(v, _) => v.len(),
      Self::Float4(v, _) => v.len(),
      Self::Float8(v, _) => v.len(),
      Self::Dec64(v, ..) => v.len(),
      Self::Dec128(v, ..) => v.len(),
      Self::Date(v, _) => v.len(),
      Self::Text(v, ..) => v.len(),
    }
  }

  fn null_words(&self) -> &[u64] {
    match self {
      Self::Bool(_, n)
      | Self::Int4(_, n)
      | Self::Int8(_, n)
      | Self::Float4(_, n)
      | Self::Float8(_, n)
      | Self::Dec64(_, _, n)
      | Self::Dec128(_, _, n)
      | Self::Date(_, n)
      | Self::Text(_, _, _, n) => n.as_slice(),
    }
  }

  fn owned_datum(&self, phys: usize) -> OwnedDatum {
    match self {
      Self::Bool(v, _) => OwnedDatum::Bool(v[phys]),
      Self::Int4(v, _) => OwnedDatum::Int4(v[phys]),
      Self::Int8(v, _) => OwnedDatum::Int8(v[phys]),
      Self::Float4(v, _) => OwnedDatum::Float4(v[phys]),
      Self::Float8(v, _) => OwnedDatum::Float8(v[phys]),
      Self::Dec64(v, sc, _) => OwnedDatum::Numeric(SqlDecimal::small(i128::from(v[phys]), *sc)),
      Self::Dec128(v, sc, _) => OwnedDatum::Numeric(SqlDecimal::small(v[phys], *sc)),
      Self::Date(v, _) => OwnedDatum::Date(v[phys]),
      Self::Text(v, ..) => OwnedDatum::Text(v[phys].as_str().into()),
    }
  }
}

struct TestView {
  col_li: Vec<TestCol>,
  sel_li: Option<Vec<usize>>,
}

impl TestView {
  fn dense(col_li: Vec<TestCol>) -> Self {
    Self {
      col_li,
      sel_li: None,
    }
  }

  fn sparse(col_li: Vec<TestCol>, sel_li: Vec<usize>) -> Self {
    Self {
      col_li,
      sel_li: Some(sel_li),
    }
  }

  fn row_owned_li(&self, logical_row: usize) -> Vec<OwnedDatum> {
    let phys = self.physical_row(logical_row).expect("phys");
    self
      .col_li
      .iter()
      .enumerate()
      .map(|(col, c)| {
        if self.is_null(col, logical_row) {
          OwnedDatum::Null
        } else {
          c.owned_datum(phys)
        }
      })
      .collect()
  }
}

impl ColumnView for TestView {
  fn row_len(&self) -> usize {
    match &self.sel_li {
      Some(s) => s.len(),
      None => self.col_li.first().map_or(0, TestCol::len),
    }
  }

  fn col_len(&self) -> usize {
    self.col_li.len()
  }

  fn col_ty(&self, col: usize) -> Option<SqlType> {
    self.col_li.get(col).map(TestCol::ty)
  }

  fn is_null(&self, col: usize, row: usize) -> bool {
    let Some(phys) = self.physical_row(row) else {
      return true;
    };
    let Some(c) = self.col_li.get(col) else {
      return true;
    };
    c.null_words()
      .get(phys / VIEW_WORD_BIT)
      .is_some_and(|w| w & (1_u64 << (phys % VIEW_WORD_BIT)) != 0)
  }

  fn physical_row(&self, row: usize) -> Option<usize> {
    match &self.sel_li {
      Some(s) => s.get(row).copied(),
      None => (row < self.row_len()).then_some(row),
    }
  }

  fn is_dense(&self) -> bool {
    self.sel_li.is_none()
  }

  fn i32_lane(&self, col: usize) -> Option<&[i32]> {
    match self.col_li.get(col)? {
      TestCol::Int4(v, _) => Some(v.as_slice()),
      _ => None,
    }
  }

  fn i64_lane(&self, col: usize) -> Option<&[i64]> {
    match self.col_li.get(col)? {
      TestCol::Int8(v, _) => Some(v.as_slice()),
      _ => None,
    }
  }

  fn f32_lane(&self, col: usize) -> Option<&[f32]> {
    match self.col_li.get(col)? {
      TestCol::Float4(v, _) => Some(v.as_slice()),
      _ => None,
    }
  }

  fn f64_lane(&self, col: usize) -> Option<&[f64]> {
    match self.col_li.get(col)? {
      TestCol::Float8(v, _) => Some(v.as_slice()),
      _ => None,
    }
  }

  fn decimal64_lane(&self, col: usize) -> Option<(&[i64], i16)> {
    match self.col_li.get(col)? {
      TestCol::Dec64(v, sc, _) => Some((v.as_slice(), *sc)),
      _ => None,
    }
  }

  fn decimal128_lane(&self, col: usize) -> Option<(&[i128], i16)> {
    match self.col_li.get(col)? {
      TestCol::Dec128(v, sc, _) => Some((v.as_slice(), *sc)),
      _ => None,
    }
  }

  fn date_lane(&self, col: usize) -> Option<&[i32]> {
    match self.col_li.get(col)? {
      TestCol::Date(v, _) => Some(v.as_slice()),
      _ => None,
    }
  }

  fn bool_at(&self, col: usize, row: usize) -> Option<bool> {
    match self.col_li.get(col)? {
      TestCol::Bool(v, _) => v.get(row).copied(),
      _ => None,
    }
  }

  fn text_lane(&self, col: usize) -> Option<TextLane<'_>> {
    match self.col_li.get(col)? {
      TestCol::Text(_, buf, off, _) => Some((buf.as_slice(), off.as_slice())),
      _ => None,
    }
  }

  fn null_word_li(&self, col: usize) -> Option<&[u64]> {
    let words = self.col_li.get(col)?.null_words();
    (!words.is_empty() && words.iter().any(|&w| w != 0)).then_some(words)
  }
}

fn null_at(null_li: &[u64], row: usize) -> bool {
  null_li
    .get(row / 64)
    .is_some_and(|w| w & (1_u64 << (row % 64)) != 0)
}

fn batch_row_owned(col: &BatchCol, row: usize) -> OwnedDatum {
  match col {
    BatchCol::Int4 { val_li, null_li } => {
      if null_at(null_li, row) {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int4(val_li[row])
      }
    }
    BatchCol::Int8 { val_li, null_li } => {
      if null_at(null_li, row) {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int8(val_li[row])
      }
    }
    BatchCol::Float4 { val_li, null_li } => {
      if null_at(null_li, row) {
        OwnedDatum::Null
      } else {
        OwnedDatum::Float4(val_li[row])
      }
    }
    BatchCol::Float8 { val_li, null_li } => {
      if null_at(null_li, row) {
        OwnedDatum::Null
      } else {
        OwnedDatum::Float8(val_li[row])
      }
    }
    BatchCol::Dec64 {
      val_li,
      scale,
      null_li,
    } => {
      if null_at(null_li, row) {
        OwnedDatum::Null
      } else {
        OwnedDatum::Numeric(SqlDecimal::small(i128::from(val_li[row]), *scale))
      }
    }
    BatchCol::Dec128 {
      val_li,
      scale,
      null_li,
    } => {
      if null_at(null_li, row) {
        OwnedDatum::Null
      } else {
        OwnedDatum::Numeric(SqlDecimal::small(val_li[row], *scale))
      }
    }
    BatchCol::Date { val_li, null_li } => {
      if null_at(null_li, row) {
        OwnedDatum::Null
      } else {
        OwnedDatum::Date(val_li[row])
      }
    }
    BatchCol::Bool {
      bit_li, null_li, ..
    } => {
      if null_at(null_li, row) {
        OwnedDatum::Null
      } else {
        OwnedDatum::Bool(null_at(bit_li, row))
      }
    }
  }
}

fn scalar_eval(
  ir: &ExprIr<'_>,
  root: ExprId,
  view: &TestView,
  param_li: &[Datum<'_>],
  policy: EvalPolicy,
) -> Vec<OwnedDatum> {
  let mut out = Vec::with_capacity(view.row_len());
  for row in 0..view.row_len() {
    let owned = view.row_owned_li(row);
    let cols: Vec<Datum<'_>> = owned.iter().map(OwnedDatum::as_datum).collect();
    let ctx = EvalCtx::new(&cols, param_li).with_policy(policy);
    let val = eval_row(ir, root, &ctx).expect("eval_row");
    out.push(val.into_owned());
  }
  out
}

#[test]
fn q9_nested_decimal_arithmetic_dense_and_sparse() {
  // l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity
  let nodes = [
    ExprNode::Column(0), // l_extendedprice
    ExprNode::Int4(1),
    ExprNode::Column(1), // l_discount
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: ExprId(1),
      right: ExprId(2),
    },
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(0),
      right: ExprId(3),
    },
    ExprNode::Column(2), // ps_supplycost
    ExprNode::Column(3), // l_quantity
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(5),
      right: ExprId(6),
    },
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: ExprId(4),
      right: ExprId(7),
    },
  ];
  let ir = ExprIr::from_node_li(&nodes);
  let root = ExprId(8);
  let cols = vec![
    TestCol::Dec64(vec![123456, 50000, 0, 999999, 42000], 2, vec![1_u64 << 2]),
    TestCol::Dec64(vec![5, 10, 0, 2, 0], 2, vec![1_u64 << 4]),
    TestCol::Dec64(vec![3000, 1000, 0, 4500, 500], 2, vec![0]),
    TestCol::Dec64(vec![200, 300, 0, 150, 100], 2, vec![0]),
  ];
  let mut scratch = BatchScratch::new();
  for view in [
    TestView::dense(cols.clone()),
    TestView::sparse(cols, vec![4, 1, 2, 0]),
  ] {
    let expected = scalar_eval(&ir, root, &view, &[], EvalPolicy::default());
    let batch = eval_batch_tree(&ir, root, &view, &[], EvalPolicy::default(), &mut scratch)
      .expect("tree ok")
      .expect("vectorized");
    for (row, exp) in expected.iter().enumerate() {
      assert_eq!(batch_row_owned(&batch, row), *exp, "row {row}");
    }
    batch.recycle(&mut scratch);
  }
}

#[test]
fn q17_mixed_scale_decimal_filter_and_date_text_filters() {
  // l_quantity < 0.2 * avg_qty (scale 2 vs scale 17)
  let nodes = [
    ExprNode::Column(0),
    ExprNode::Param(0), // 0.2
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(1),
      right: ExprId(2),
    },
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(3),
    },
  ];
  let ir = ExprIr::from_node_li(&nodes);
  let root = ExprId(4);
  let p0_dec = SqlDecimal::small(2, 1);
  let p0 = Datum::Numeric(&p0_dec);
  let params = [p0];
  let cols = vec![
    TestCol::Dec64(vec![100, 500, 200, 999, 0], 2, vec![1_u64 << 4]),
    TestCol::Dec128(
      vec![
        100_000_000_000_000_000, // 1.0 (0.2 * 100 = 20 -> wait 10^16 is 1.0)
        100_000_000_000_000_000,
        100_000_000_000_000_000,
        500_000_000_000_000_000,
        10_000_000_000_000_000,
      ],
      16,
      vec![0],
    ),
  ];
  let view = TestView::sparse(cols, vec![3, 2, 1, 0, 4]);
  let expected = scalar_eval(&ir, root, &view, &params, EvalPolicy::default());
  let mask = eval_batch_mask(&ir, root, &view, &params)
    .expect("mask ok")
    .expect("vectorized");
  for (row, exp) in expected.iter().enumerate() {
    let want = matches!(exp, OwnedDatum::Bool(true));
    assert_eq!(null_at(&mask, row), want, "q17 row {row}");
  }

  // Date & Text compound filter
  let dt_nodes = [
    ExprNode::Column(0),
    ExprNode::Param(0),
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: ExprId(0),
      right: ExprId(1),
    },
    ExprNode::Column(1),
    ExprNode::Text("MAIL"),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(3),
      right: ExprId(4),
    },
    ExprNode::And(ExprId(2), ExprId(5)),
  ];
  let dt_ir = ExprIr::from_node_li(&dt_nodes);
  let dt_view = TestView::dense(vec![
    TestCol::Date(vec![9000, 10000, 10500, 0], vec![1_u64 << 3]),
    TestCol::text(vec![Some("MAIL"), Some("MAIL"), Some("SHIP"), Some("MAIL")]),
  ]);
  let dt_params = [Datum::Date(10000)];
  let dt_expected = scalar_eval(
    &dt_ir,
    ExprId(6),
    &dt_view,
    &dt_params,
    EvalPolicy::default(),
  );
  let mut scratch = BatchScratch::new();
  let dt_mask = eval_batch_mask_with_policy(
    &dt_ir,
    ExprId(6),
    &dt_view,
    &dt_params,
    EvalPolicy::default(),
    &mut scratch,
  )
  .expect("dt mask")
  .expect("dt vectorized");
  for (row, exp) in dt_expected.iter().enumerate() {
    assert_eq!(
      null_at(&dt_mask, row),
      matches!(exp, OwnedDatum::Bool(true))
    );
  }
}

#[test]
fn extract_cast_neg_and_div_by_zero_null_parity() {
  // EXTRACT(YEAR FROM date) across pre-1970, leap, modern, and NULL dates
  let nodes = [
    ExprNode::Text("year"),
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::Extract,
      arg_li: 0..2,
    },
  ];
  let args = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&nodes, &args);
  let view = TestView::dense(vec![TestCol::Date(
    vec![-7305, 0, 9131, 10957, 19782, 0], // 1950, 1970, 1995, 2000, 2024, NULL
    vec![1_u64 << 5],
  )]);
  let expected = scalar_eval(&ir, ExprId(2), &view, &[], EvalPolicy::default());
  let mut scratch = BatchScratch::new();
  let batch = eval_batch_tree(
    &ir,
    ExprId(2),
    &view,
    &[],
    EvalPolicy::default(),
    &mut scratch,
  )
  .expect("extract ok")
  .expect("extract vectorized");
  for (row, exp) in expected.iter().enumerate() {
    assert_eq!(batch_row_owned(&batch, row), *exp, "extract row {row}");
  }

  // CAST(int4 AS float8) + div_by_zero_null + unary Neg skipping NULL rows with 0
  let div_nodes = [
    ExprNode::Column(0),
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg: ExprId(0),
    },
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Div,
      left: ExprId(1),
      right: ExprId(2),
    },
  ];
  let div_ir = ExprIr::from_node_li(&div_nodes);
  let div_view = TestView::dense(vec![
    TestCol::Int8(vec![10, 20, i64::MIN, 40], vec![1_u64 << 2]),
    TestCol::Int8(vec![2, 0, 0, 4], vec![1_u64 << 2]),
  ]);
  let policy = EvalPolicy {
    div_by_zero_null: true,
    ..EvalPolicy::default()
  };
  let exp_div = scalar_eval(&div_ir, ExprId(3), &div_view, &[], policy);
  let got_div = eval_batch_tree(&div_ir, ExprId(3), &div_view, &[], policy, &mut scratch)
    .expect("div ok")
    .expect("div vec");
  for (row, exp) in exp_div.iter().enumerate() {
    assert_eq!(batch_row_owned(&got_div, row), *exp, "div row {row}");
  }

  // Strict div_by_zero still succeeds when zero sits in a NULL row
  let safe_view = TestView::dense(vec![
    TestCol::Int4(vec![10, 20], vec![0]),
    TestCol::Int4(vec![2, 0], vec![1_u64 << 1]),
  ]);
  let got_safe = eval_batch_tree(
    &div_ir,
    ExprId(3),
    &safe_view,
    &[],
    EvalPolicy::default(),
    &mut scratch,
  )
  .expect("null zero must not error")
  .expect("vec");
  assert_eq!(batch_row_owned(&got_safe, 0), OwnedDatum::Int4(-5));
  assert_eq!(batch_row_owned(&got_safe, 1), OwnedDatum::Null);

  // CAST(int4 AS float8)
  let cast_nodes = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Float8,
      type_mod: -1,
    },
  ];
  let cast_ir = ExprIr::from_node_li(&cast_nodes);
  let cast_view = TestView::dense(vec![TestCol::Int4(vec![1, -42, 0], vec![1_u64 << 2])]);
  let cast_exp = scalar_eval(&cast_ir, ExprId(1), &cast_view, &[], EvalPolicy::default());
  let cast_got = eval_batch_tree(
    &cast_ir,
    ExprId(1),
    &cast_view,
    &[],
    EvalPolicy::default(),
    &mut scratch,
  )
  .expect("cast ok")
  .expect("cast vec");
  for (row, exp) in cast_exp.iter().enumerate() {
    assert_eq!(batch_row_owned(&cast_got, row), *exp, "cast row {row}");
  }

  // Float4 + Float8 arithmetic parity (including NULL)
  let flt_nodes = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let flt_ir = ExprIr::from_node_li(&flt_nodes);
  let flt_view = TestView::dense(vec![
    TestCol::Float4(vec![1.5, 2.0, 0.0], vec![1_u64 << 2]),
    TestCol::Float8(vec![2.25, -0.5, 1.0], vec![0]),
  ]);
  let flt_exp = scalar_eval(&flt_ir, ExprId(2), &flt_view, &[], EvalPolicy::default());
  let flt_got = eval_batch_tree(
    &flt_ir,
    ExprId(2),
    &flt_view,
    &[],
    EvalPolicy::default(),
    &mut scratch,
  )
  .expect("flt ok")
  .expect("flt vec");
  for (row, exp) in flt_exp.iter().enumerate() {
    assert_eq!(batch_row_owned(&flt_got, row), *exp, "flt row {row}");
  }
}

#[test]
fn gv6_99_sparse_bool_column_view_uses_physical_row() {
  // Physical values `[false, false, true, false]` with `sel = [2, 0, 3]` must read `[true, false, false]`.
  let view = TestView::sparse(
    vec![TestCol::Bool(vec![false, false, true, false], vec![0])],
    vec![2, 0, 3],
  );
  let ir = ExprIr::from_node_li(&[ExprNode::Column(0)]);
  let mut scratch = BatchScratch::default();
  let got = eval_batch_tree(
    &ir,
    ExprId(0),
    &view,
    &[],
    EvalPolicy::default(),
    &mut scratch,
  )
  .expect("eval ok")
  .expect("batch col");
  assert_eq!(batch_row_owned(&got, 0), OwnedDatum::Bool(true));
  assert_eq!(batch_row_owned(&got, 1), OwnedDatum::Bool(false));
  assert_eq!(batch_row_owned(&got, 2), OwnedDatum::Bool(false));

  // Also verify sparse bool with NULLs on unselected physical rows.
  let view_null = TestView::sparse(
    vec![TestCol::Bool(
      vec![true, false, false, true],
      vec![1_u64 << 1],
    )],
    vec![3, 1, 0],
  );
  let got_null = eval_batch_tree(
    &ir,
    ExprId(0),
    &view_null,
    &[],
    EvalPolicy::default(),
    &mut scratch,
  )
  .expect("eval ok")
  .expect("batch col");
  assert_eq!(batch_row_owned(&got_null, 0), OwnedDatum::Bool(true));
  assert_eq!(batch_row_owned(&got_null, 1), OwnedDatum::Null);
  assert_eq!(batch_row_owned(&got_null, 2), OwnedDatum::Bool(true));
}

mod compare_mirror;
