//! Index specification, expression, pushdown and admin-check tests.

use std::error;

use anydb_base::{ColId, IndexId, JsonbDoc, OrgId, OwnedDatum, SqlArray, SqlDecimal, SqlType};
use anydb_catalog::{IndexKeyAttr, IndexMeta, IndexState};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{
  Error as IndexError, Handle, IndexSpec, Maintainer, Row, ScalarValue, compile_expr, encode_expr,
  is_tikv_index_wire, supports_tikv_index_pushdown_type_li,
};

mod support;

#[path = "support/admin.rs"]
mod admin;

use admin::admin_check;
use support::{row, unique_spec};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn null_distinct_allow_repeat_null_while_not_distinct_conflict() -> TestResult {
  let distinct = unique_spec(false);
  let first_row = Row::new().with_field(ColId::new(1), OwnedDatum::Null);
  let second_row = Row::new().with_field(ColId::new(1), OwnedDatum::Null);
  let first = distinct
    .entry(&first_row, &Handle::Int(1))?
    .ok_or("missing entry")?;
  let second = distinct
    .entry(&second_row, &Handle::Int(2))?
    .ok_or("missing entry")?;
  assert_ne!(first.key, second.key);
  assert_eq!(first.value, vec![0x01]);
  assert_eq!(distinct.decode(&first)?.handle, Handle::Int(1));
  assert_eq!(distinct.decode(&second)?.handle, Handle::Int(2));

  let not_distinct = unique_spec(true);
  let first = not_distinct
    .entry(&first_row, &Handle::Int(1))?
    .ok_or("missing entry")?;
  let second = not_distinct
    .entry(&second_row, &Handle::Int(2))?
    .ok_or("missing entry")?;
  assert_eq!(first.key, second.key);
  assert_eq!(not_distinct.decode(&first)?.handle, Handle::Int(1));
  assert_eq!(not_distinct.decode(&second)?.handle, Handle::Int(2));
  Ok(())
}

#[test]
fn unique_null_distinct_with_include_preserves_payload() -> TestResult {
  let spec = unique_spec(false).with_include(vec![ColId::new(2)]);
  let first_row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Null)
    .with_field(ColId::new(2), OwnedDatum::Text("left".into()));
  let second_row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Null)
    .with_field(ColId::new(2), OwnedDatum::Text("right".into()));
  let first = spec
    .entry(&first_row, &Handle::Int(1))?
    .ok_or("missing entry")?;
  let second = spec
    .entry(&second_row, &Handle::Int(2))?
    .ok_or("missing entry")?;
  assert_ne!(first.key, second.key);
  assert_eq!(first.value.first(), Some(&0x02));
  let decoded = spec.decode(&first)?;
  assert_eq!(decoded.include_li, vec![ScalarValue::Raw(b"left".to_vec())]);
  assert_eq!(decoded.handle, Handle::Int(1));
  Ok(())
}

#[test]
fn include_col_decode_without_table_lookup() -> TestResult {
  let spec = IndexSpec::new(OrgId::new(1), 5120, IndexId::new(3), vec![ColId::new(1)])
    .with_include(vec![ColId::new(2)]);
  let base = row(b"pk", 5, "abc");
  let entry = spec.entry(&base, &Handle::Int(5))?.ok_or("missing entry")?;
  assert_eq!(entry.value.first(), Some(&0x02));
  let decoded = spec.decode(&entry)?;
  assert_eq!(decoded.key_li, vec![ScalarValue::Int(5)]);
  assert_eq!(decoded.include_li, vec![ScalarValue::Raw(b"abc".to_vec())]);
  assert_eq!(decoded.handle, Handle::Int(5));

  let mut meta = IndexMeta::new(IndexId::new(3), "cover", 16_384, vec![ColId::new(1)]);
  meta.include_col_li = vec![ColId::new(2)];
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.include_col_li.clear();
  assert!(supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  Ok(())
}

#[test]
fn partial_and_expression_index_handle_update_transition() -> TestResult {
  let predicate_node = [
    ExprNode::Column(1),
    ExprNode::Int8(10),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let predicate = compile_expr(
    &encode_expr(&predicate_node, &[], ExprId(2))?,
    vec![ColId::new(1)],
  )?;
  let spec = IndexSpec::new(OrgId::new(1), 5120, IndexId::new(4), vec![ColId::new(1)])
    .with_state(IndexState::WriteOnly)
    .with_predicate(predicate);
  let maintainer = Maintainer::new(&spec);

  let small = row(b"a", 5, "x");
  let large = row(b"b", 11, "y");
  let become_visible = maintainer.on_update(&small, &Handle::Int(5), &large, &Handle::Int(11))?;
  assert_eq!(become_visible.len(), 1);
  assert_eq!(
    become_visible[0].value,
    spec.entry(&large, &Handle::Int(11))?.map(|e| e.value)
  );
  let become_hidden = maintainer.on_update(&large, &Handle::Int(11), &small, &Handle::Int(5))?;
  assert_eq!(become_hidden.len(), 1);
  assert!(become_hidden[0].value.is_none());

  let expr_node = [
    ExprNode::Column(1),
    ExprNode::Int8(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let expr = compile_expr(
    &encode_expr(&expr_node, &[], ExprId(2))?,
    vec![ColId::new(1)],
  )?;
  let expr_spec = IndexSpec::new(OrgId::new(1), 5120, IndexId::new(5), Vec::new())
    .with_unique(true)
    .with_expression(expr);
  let entry = expr_spec
    .entry(&small, &Handle::Int(5))?
    .ok_or("missing expression entry")?;
  assert_eq!(expr_spec.decode(&entry)?.key_li, vec![ScalarValue::Int(6)]);
  Ok(())
}

#[test]
fn expression_text_literal_roundtrip_via_param_arena() -> TestResult {
  let node_li = [
    ExprNode::Column(2),
    ExprNode::Text("ACTIVE"),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let plan = compile_expr(&encode_expr(&node_li, &[], ExprId(2))?, vec![ColId::new(2)])?;
  let base = row(b"pk", 1, "ACTIVE");
  assert!(plan.matches(&base)?);
  let other = row(b"pk", 1, "inactive");
  assert!(!plan.matches(&other)?);
  Ok(())
}

#[test]
fn every_binary_and_unary_operator_roundtrips_through_the_stable_wire_code() -> TestResult {
  use anydb_expr::UnaryOp;

  let binary_li = [
    BinaryOp::Add,
    BinaryOp::Sub,
    BinaryOp::Mul,
    BinaryOp::Div,
    BinaryOp::Mod,
    BinaryOp::BitAnd,
    BinaryOp::BitOr,
    BinaryOp::BitXor,
    BinaryOp::Shl,
    BinaryOp::Shr,
    BinaryOp::Concat,
    BinaryOp::Eq,
    BinaryOp::Ne,
    BinaryOp::Lt,
    BinaryOp::Le,
    BinaryOp::Gt,
    BinaryOp::Ge,
    BinaryOp::Like,
    BinaryOp::LikeInsensitive,
    BinaryOp::SimilarTo,
    BinaryOp::RegexMatch,
    BinaryOp::RegexMatchInsensitive,
  ];
  for op in binary_li {
    let node_li = [
      ExprNode::Int8(1),
      ExprNode::Int8(2),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let plan = compile_expr(&encode_expr(&node_li, &[], ExprId(2))?, Vec::new())?;
    match &plan.node_li()[2] {
      ExprNode::Binary { op: decoded, .. } => assert_eq!(*decoded, op),
      other => return Err(format!("unexpected node {other:?}").into()),
    }
  }
  let unary_li = [
    UnaryOp::Neg,
    UnaryOp::Not,
    UnaryOp::BitNot,
    UnaryOp::Abs,
    UnaryOp::IsNull,
    UnaryOp::IsNotNull,
    UnaryOp::IsTrue,
    UnaryOp::IsFalse,
    UnaryOp::IsUnknown,
  ];
  for op in unary_li {
    let node_li = [ExprNode::Int8(1), ExprNode::Unary { op, arg: ExprId(0) }];
    let plan = compile_expr(&encode_expr(&node_li, &[], ExprId(1))?, Vec::new())?;
    match &plan.node_li()[1] {
      ExprNode::Unary { op: decoded, .. } => assert_eq!(*decoded, op),
      other => return Err(format!("unexpected node {other:?}").into()),
    }
  }
  Ok(())
}

#[test]
fn case_with_odd_branch_count_is_rejected() -> TestResult {
  let node_li = [
    ExprNode::Bool(true),
    ExprNode::Int8(1),
    ExprNode::Case {
      when_li: 0..1,
      default: ExprId(1),
    },
  ];
  assert!(matches!(
    compile_expr(&encode_expr(&node_li, &[ExprId(0)], ExprId(2))?, Vec::new()),
    Err(IndexError::InvalidSpec("CASE branch count is odd"))
  ));
  Ok(())
}

#[test]
fn index_pushdown_rejects_non_wire_key_types_and_index_shapes() -> TestResult {
  let mut meta = IndexMeta::new(IndexId::new(3), "cover", 16_384, vec![ColId::new(1)]);
  assert!(supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8, SqlType::Text]
  ));
  assert!(is_tikv_index_wire(SqlType::Uuid));
  // Temporal, decimal, network, unknown and container encodings stay on the local path.
  for kind in [
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::Numeric,
    SqlType::Jsonb,
    SqlType::Inet,
    SqlType::Int128,
    SqlType::Int4Array,
    SqlType::Unknown,
  ] {
    assert!(!is_tikv_index_wire(kind), "{kind:?}");
    assert!(!supports_tikv_index_pushdown_type_li(&meta, &[kind]));
  }

  meta.state = IndexState::WriteOnly;
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.state = IndexState::Public;
  meta.key_attr_li.push(IndexKeyAttr::new("c", ""));
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.key_attr_li.clear();
  meta.expr_raw = Some(vec![0x58, 0x45]);
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.expr_raw = None;
  meta.include_col_li.push(ColId::new(2));
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.include_col_li.clear();
  assert!(!supports_tikv_index_pushdown_type_li(&meta, &[]));
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8, SqlType::Text]
  ));

  let meta_empty = IndexMeta::new(IndexId::new(4), "empty", 16_384, Vec::new());
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta_empty,
    &[SqlType::Int8]
  ));
  assert!(!supports_tikv_index_pushdown_type_li(&meta_empty, &[]));
  Ok(())
}

#[test]
fn index_spec_preserves_and_validates_key_attributes() -> TestResult {
  let mut meta = IndexMeta::new(IndexId::new(3), "attr", 16_384, vec![ColId::new(1)]);
  meta.key_attr_li = vec![IndexKeyAttr::new("c", "")];
  let spec = IndexSpec::from_meta(OrgId::new(1), 4096, &meta, None, None)?;
  assert_eq!(spec.key_attr_li.len(), 1);
  assert_eq!(spec.key_attr_li[0].collation.as_str(), "c");

  meta.key_attr_li = vec![IndexKeyAttr::new("c", ""), IndexKeyAttr::new("d", "")];
  assert!(
    matches!(
      IndexSpec::from_meta(OrgId::new(1), 4096, &meta, None, None),
      Err(IndexError::InvalidSpec(_))
    ),
    "misaligned key attributes were accepted"
  );

  let mut expr_meta = IndexMeta::new(IndexId::new(4), "expr", 16_384, Vec::new());
  expr_meta.expr_raw = Some(vec![0x58, 0x45]);
  expr_meta.key_attr_li = vec![IndexKeyAttr::new("c", "")];
  let expr_node = [
    ExprNode::Column(1),
    ExprNode::Int8(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let expr = compile_expr(
    &encode_expr(&expr_node, &[], ExprId(2))?,
    vec![ColId::new(1)],
  )?;
  assert!(
    matches!(
      IndexSpec::from_meta(OrgId::new(1), 4096, &expr_meta, None, Some(expr)),
      Err(IndexError::InvalidSpec(_))
    ),
    "expression index accepted key attributes"
  );
  Ok(())
}

#[test]
fn admin_check_flag_duplicate_unique() -> TestResult {
  let spec = unique_spec(false);
  let first_row = row(b"a", 7, "x");
  let second_row = row(b"b", 7, "y");
  let second = spec
    .entry(&second_row, &Handle::Int(2))?
    .ok_or("missing entry")?;
  let entry_li = vec![(second.key, second.value)];
  let row_li = vec![(first_row, Handle::Int(1)), (second_row, Handle::Int(2))];
  let report = admin_check(&spec, &row_li, &entry_li)?;
  assert_eq!(report.mismatch_n, 1);
  assert!(!report.is_clean());
  Ok(())
}

#[test]
fn admin_check_flags_duplicate_stored_entries() -> TestResult {
  let spec = unique_spec(false);
  let base = row(b"a", 7, "x");
  let entry = spec.entry(&base, &Handle::Int(1))?.ok_or("missing entry")?;
  let entry_li = vec![
    (entry.key.clone(), entry.value.clone()),
    (entry.key, entry.value),
  ];
  let row_li = vec![(base, Handle::Int(1))];
  let report = admin_check(&spec, &row_li, &entry_li)?;
  assert_eq!(report.mismatch_n, 1);
  assert!(!report.is_clean());
  Ok(())
}

#[test]
fn untouched_check_ignores_non_indexed_columns_only() -> TestResult {
  let spec = unique_spec(false);
  let old = row(b"pk", 7, "alpha");
  let changed_unindexed = row(b"pk", 8, "beta");
  assert!(!spec.is_untouched(&old, &changed_unindexed));
  let same = row(b"pk", 7, "alpha");
  assert!(spec.is_untouched(&old, &same));

  let covering = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(8), vec![ColId::new(1)])
    .with_include(vec![ColId::new(2)]);
  assert!(!covering.is_untouched(&old, &changed_unindexed));
  Ok(())
}

#[test]
fn r14k1_is_untouched_distinguishes_representation_differences() -> TestResult {
  let plain = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(9), vec![ColId::new(1)])
    .with_include(vec![ColId::new(2)]);
  let unique = plain.clone().with_unique(true);

  let num_one_dp: SqlDecimal = "1.0".parse()?;
  let num_two_dp: SqlDecimal = "1.00".parse()?;
  let num_big_one_dp: SqlDecimal = format!("1{}.0", "0".repeat(45)).parse()?;
  let num_big_two_dp: SqlDecimal = format!("1{}.00", "0".repeat(45)).parse()?;
  let jb_int = JsonbDoc::from_json_str("1")?;
  let jb_flt = JsonbDoc::from_json_str("1.0")?;
  let arr_pos = SqlArray::from_f64_slice(&[0.0])?;
  let arr_neg = SqlArray::from_f64_slice(&[-0.0])?;

  let pair_li = [
    (OwnedDatum::Float4(0.0), OwnedDatum::Float4(-0.0)),
    (OwnedDatum::Float8(0.0), OwnedDatum::Float8(-0.0)),
    (
      OwnedDatum::Float4(f32::from_bits(0x7fc0_0001)),
      OwnedDatum::Float4(f32::from_bits(0x7fc0_0002)),
    ),
    (
      OwnedDatum::Vector(vec![0.0, 1.0]),
      OwnedDatum::Vector(vec![-0.0, 1.0]),
    ),
    (
      OwnedDatum::Numeric(num_one_dp.clone()),
      OwnedDatum::Numeric(num_two_dp),
    ),
    (
      OwnedDatum::Numeric(num_big_one_dp),
      OwnedDatum::Numeric(num_big_two_dp),
    ),
    (OwnedDatum::Jsonb(jb_int.clone()), OwnedDatum::Jsonb(jb_flt)),
    (
      OwnedDatum::Array(arr_pos.clone()),
      OwnedDatum::Array(arr_neg),
    ),
  ];

  for spec in [&plain, &unique] {
    for (lhs, rhs) in &pair_li {
      let row_a = Row::new()
        .with_field(ColId::new(1), OwnedDatum::Int8(1))
        .with_field(ColId::new(2), lhs.clone());
      let row_b = Row::new()
        .with_field(ColId::new(1), OwnedDatum::Int8(1))
        .with_field(ColId::new(2), rhs.clone());
      assert!(
        !spec.is_untouched(&row_a, &row_b),
        "lhs={lhs:?} rhs={rhs:?}"
      );
      assert!(
        !spec.is_untouched(&row_b, &row_a),
        "rhs={rhs:?} lhs={lhs:?}"
      );
      assert!(spec.is_untouched(&row_a, &row_a), "same lhs={lhs:?}");
      assert!(spec.is_untouched(&row_b, &row_b), "same rhs={rhs:?}");
    }

    // Identical NaN bit patterns are considered untouched.
    let nan_val = OwnedDatum::Float8(f64::from_bits(0x7ff8_0000_0000_0001));
    let nan_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(1))
      .with_field(ColId::new(2), nan_val);
    assert!(spec.is_untouched(&nan_row, &nan_row));

    // Unreferenced column change stays untouched.
    let base = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(1))
      .with_field(ColId::new(2), OwnedDatum::Numeric(num_one_dp.clone()))
      .with_field(ColId::new(3), OwnedDatum::Int8(10));
    let other_changed = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(1))
      .with_field(ColId::new(2), OwnedDatum::Numeric(num_one_dp.clone()))
      .with_field(ColId::new(3), OwnedDatum::Int8(20));
    assert!(spec.is_untouched(&base, &other_changed));

    // Missing vs present column and distinct variants are never untouched.
    let missing = Row::new().with_field(ColId::new(1), OwnedDatum::Int8(1));
    assert!(!spec.is_untouched(&missing, &base));
    let diff_variant = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(1))
      .with_field(ColId::new(2), OwnedDatum::Jsonb(jb_int.clone()));
    assert!(!spec.is_untouched(&base, &diff_variant));
  }
  assert!(
    plain.is_untouched(
      &Row::new()
        .with_field(ColId::new(1), OwnedDatum::Int8(1))
        .with_field(ColId::new(2), OwnedDatum::Array(arr_pos.clone())),
      &Row::new()
        .with_field(ColId::new(1), OwnedDatum::Int8(1))
        .with_field(ColId::new(2), OwnedDatum::Array(arr_pos)),
    )
  );
  Ok(())
}
