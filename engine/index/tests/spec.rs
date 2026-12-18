//! Index specification, expression, pushdown and admin-check tests.

use std::error;

use anydb_base::{ColId, IndexId, OrgId, OwnedDatum, SqlType};
use anydb_catalog::{IndexKeyAttr, IndexMeta, IndexState};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{
  Error, GLOBAL_INDEX_VALUE_FRAME_LEN, Handle, IndexEntry, IndexSpec, LOCAL_INCLUDE_TAG,
  LOCAL_UNIQUE_INCLUDE_TAG, Maintainer, Row, ScalarValue, compile_expr, decode_global_index_value,
  encode_expr, is_tikv_index_wire, rebind_global_index_value, supports_tikv_index_pushdown_type_li,
};
use anydb_tuple::NON_UNIQUE_INDEX_VALUE;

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
  let spec = IndexSpec::new(
    OrgId::new(1),
    2048,
    None,
    IndexId::new(3),
    vec![ColId::new(1)],
  )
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
    ExprNode::Column(0),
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
  let spec = IndexSpec::new(
    OrgId::new(1),
    2048,
    None,
    IndexId::new(4),
    vec![ColId::new(1)],
  )
  .with_state(IndexState::WriteOnly)
  .with_predicate(predicate);
  let maintainer = Maintainer::new(&spec);

  let small = row(b"a", 5, "x");
  let large = row(b"b", 11, "y");
  let become_visible = maintainer.on_update(&small, &Handle::Int(5), &large, &Handle::Int(11))?;
  assert_eq!(become_visible.len(), 1);
  assert!(become_visible[0].value.is_some());
  let become_hidden = maintainer.on_update(&large, &Handle::Int(11), &small, &Handle::Int(5))?;
  assert_eq!(become_hidden.len(), 1);
  assert!(become_hidden[0].value.is_none());

  let expr_node = [
    ExprNode::Column(0),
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
  let expr_spec = IndexSpec::new(OrgId::new(1), 2048, None, IndexId::new(5), Vec::new())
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
    ExprNode::Column(0),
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
  let err = compile_expr(&encode_expr(&node_li, &[ExprId(0)], ExprId(2))?, Vec::new()).err();
  assert!(err.is_some());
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
  // Temporal, decimal, network and container encodings stay on the local path.
  for kind in [
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::Numeric,
    SqlType::Jsonb,
    SqlType::Inet,
    SqlType::Int128,
    SqlType::Int4Array,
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
  let spec = IndexSpec::from_meta(OrgId::new(1), 1024, None, &meta, None, None)?;
  assert_eq!(spec.key_attr_li.len(), 1);
  assert_eq!(spec.key_attr_li[0].collation.as_str(), "c");

  meta.key_attr_li = vec![IndexKeyAttr::new("c", ""), IndexKeyAttr::new("d", "")];
  assert!(
    IndexSpec::from_meta(OrgId::new(1), 1024, None, &meta, None, None).is_err(),
    "misaligned key attributes were accepted"
  );

  let mut expr_meta = IndexMeta::new(IndexId::new(4), "expr", 16_384, Vec::new());
  expr_meta.expr_raw = Some(vec![0x58, 0x45]);
  expr_meta.key_attr_li = vec![IndexKeyAttr::new("c", "")];
  let expr_node = [
    ExprNode::Column(0),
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
    IndexSpec::from_meta(OrgId::new(1), 1024, None, &expr_meta, None, Some(expr)).is_err(),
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

  let covering = IndexSpec::new(
    OrgId::new(1),
    1024,
    None,
    IndexId::new(8),
    vec![ColId::new(1)],
  )
  .with_include(vec![ColId::new(2)]);
  assert!(!covering.is_untouched(&old, &changed_unindexed));
  Ok(())
}

#[test]
fn global_partition_frame_round_trip_is_strict() -> TestResult {
  let base = IndexSpec::new(
    OrgId::new(1),
    2048,
    None,
    IndexId::new(4),
    vec![ColId::new(1)],
  )
  .with_include(vec![ColId::new(2)]);
  let local = base.clone();
  let global = base.with_global_partition(true);
  let row = row(b"pk", 5, "abc");

  // A global index never writes an unroutable value.
  let err = global
    .entry(&row, &Handle::Int(5))
    .expect_err("a global index entry needs its target partition");
  assert!(matches!(err, Error::InvalidSpec(_)));
  assert!(
    global
      .entry_for_partition(&row, &Handle::Int(5), 0)
      .is_err()
  );

  let entry = global
    .entry_for_partition(&row, &Handle::Int(5), 4096)?
    .ok_or("missing global entry")?;
  let frame = decode_global_index_value(&entry.value)?;
  assert_eq!(frame.part_phys_table_id, 4096);
  assert_eq!(frame.payload.first(), Some(&LOCAL_INCLUDE_TAG));
  assert_eq!(&entry.value[..2], &[1_u8, 126]);
  assert_eq!(
    entry.value.len(),
    GLOBAL_INDEX_VALUE_FRAME_LEN + frame.payload.len()
  );

  let decoded = global.decode(&entry)?;
  assert_eq!(decoded.partition_phys_table_id, Some(4096));
  assert_eq!(decoded.key_li, vec![ScalarValue::Int(5)]);
  assert_eq!(decoded.include_li, vec![ScalarValue::Raw(b"abc".to_vec())]);
  assert_eq!(decoded.handle, Handle::Int(5));

  // Rebinding rewrites the frame and keeps every trailing column.
  let rebound = IndexEntry {
    key: entry.key.clone(),
    value: rebind_global_index_value(&entry.value, 8192)?,
  };
  let decoded = global.decode(&rebound)?;
  assert_eq!(decoded.partition_phys_table_id, Some(8192));
  assert_eq!(decoded.include_li, vec![ScalarValue::Raw(b"abc".to_vec())]);

  // The two layouts never decode as each other.
  let local_entry = local.entry(&row, &Handle::Int(5))?.ok_or("missing entry")?;
  assert!(matches!(local.decode(&entry), Err(Error::CorruptEntry(_))));
  assert!(matches!(
    global.decode(&local_entry),
    Err(Error::CorruptEntry(_))
  ));
  assert!(matches!(
    local.decode(&local_entry),
    Ok(ref value) if value.partition_phys_table_id.is_none()
  ));
  Ok(())
}

#[test]
fn global_partition_unique_frame_round_trips_every_layout() -> TestResult {
  let base = IndexSpec::new(
    OrgId::new(1),
    2048,
    None,
    IndexId::new(6),
    vec![ColId::new(1)],
  );
  let row = row(b"pk", 5, "abc");

  // A strict unique entry stores the bare handle behind the frame.
  let unique = base.clone().with_unique(true).with_global_partition(true);
  let entry = unique
    .entry_for_partition(&row, &Handle::Int(5), 1102)?
    .ok_or("missing unique entry")?;
  let frame = decode_global_index_value(&entry.value)?;
  assert_eq!(frame.part_phys_table_id, 1102);
  assert_eq!(frame.payload.len(), 8);
  let decoded = unique.decode(&entry)?;
  assert_eq!(decoded.partition_phys_table_id, Some(1102));
  assert_eq!(decoded.key_li, vec![ScalarValue::Int(5)]);
  assert_eq!(decoded.handle, Handle::Int(5));

  // A covered unique entry keeps the unique include header behind the frame.
  let unique_include = base
    .clone()
    .with_unique(true)
    .with_include(vec![ColId::new(2)])
    .with_global_partition(true);
  let entry = unique_include
    .entry_for_partition(&row, &Handle::Int(5), 1102)?
    .ok_or("missing covered unique entry")?;
  let frame = decode_global_index_value(&entry.value)?;
  assert_eq!(frame.payload.first(), Some(&LOCAL_UNIQUE_INCLUDE_TAG));
  let decoded = unique_include.decode(&entry)?;
  assert_eq!(decoded.include_li, vec![ScalarValue::Raw(b"abc".to_vec())]);
  assert_eq!(decoded.handle, Handle::Int(5));

  // `NULLS DISTINCT` demotion keeps the handle in the key and the non-unique
  // marker behind the frame, so the entry carries no uniqueness assertion.
  let distinct = base.clone().with_unique(true).with_global_partition(true);
  let null_row = Row::new().with_field(ColId::new(1), OwnedDatum::Null);
  let entry = distinct
    .entry_for_partition(&null_row, &Handle::Int(9), 1102)?
    .ok_or("missing demoted entry")?;
  let frame = decode_global_index_value(&entry.value)?;
  assert_eq!(frame.payload, NON_UNIQUE_INDEX_VALUE.as_slice());
  let decoded = distinct.decode(&entry)?;
  assert_eq!(decoded.partition_phys_table_id, Some(1102));
  assert_eq!(decoded.key_li, vec![ScalarValue::Null]);
  assert_eq!(decoded.handle, Handle::Int(9));

  // The demoted covered layout frames the non-unique include payload.
  let distinct_include = base
    .with_unique(true)
    .with_include(vec![ColId::new(2)])
    .with_global_partition(true);
  let null_row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Null)
    .with_field(ColId::new(2), OwnedDatum::Text("abc".into()));
  let entry = distinct_include
    .entry_for_partition(&null_row, &Handle::Int(9), 1102)?
    .ok_or("missing demoted covered entry")?;
  let frame = decode_global_index_value(&entry.value)?;
  assert_eq!(frame.payload.first(), Some(&LOCAL_INCLUDE_TAG));
  let decoded = distinct_include.decode(&entry)?;
  assert_eq!(decoded.include_li, vec![ScalarValue::Raw(b"abc".to_vec())]);
  assert_eq!(decoded.handle, Handle::Int(9));
  Ok(())
}

#[test]
fn malformed_global_frame_maps_to_corrupt_entry() {
  for value in [b"".as_slice(), &[1], &[1, 125], &[1, 126, 0], &[2, 126]] {
    assert!(matches!(
      decode_global_index_value(value),
      Err(Error::CorruptEntry(_))
    ));
    assert!(matches!(
      rebind_global_index_value(value, 1),
      Err(Error::CorruptEntry(_))
    ));
  }
}
