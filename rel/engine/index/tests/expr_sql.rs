//! Row-comparison deparsing for expression and partial indexes.
#![cfg(feature = "expr-index")]

use std::error;

use anydb_base::{ColId, OwnedDatum};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_index::{
  Error, ExprPlan, Row, compile_expr, deparse_expr, encode_expr, remap_expr_slots,
};
use anydb_spi_type::SqlType;

fn row_cmp_plan(op: FuncId) -> Result<ExprPlan, Box<dyn error::Error>> {
  let node_li = [
    ExprNode::Column(1),
    ExprNode::Int4(10),
    ExprNode::Column(2),
    ExprNode::Int4(20),
    ExprNode::FuncCall {
      id: op,
      arg_li: 0..4,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2), ExprId(3)];
  Ok(compile_expr(
    &encode_expr(&node_li, &arg_li, ExprId(4))?,
    vec![ColId::new(1), ColId::new(2)],
  )?)
}

fn col_name(col_id: ColId) -> Option<String> {
  match col_id.get() {
    1 => Some(String::from("a")),
    2 => Some(String::from("b")),
    _ => None,
  }
}

#[test]
fn row_comparison_deparses_to_standard_sql_syntax() -> Result<(), Box<dyn error::Error>> {
  for (op, want) in [
    (FuncId::RowLt, "((\"a\", \"b\") < (10, 20))"),
    (FuncId::RowLe, "((\"a\", \"b\") <= (10, 20))"),
    (FuncId::RowGt, "((\"a\", \"b\") > (10, 20))"),
    (FuncId::RowGe, "((\"a\", \"b\") >= (10, 20))"),
  ] {
    let plan = row_cmp_plan(op)?;
    assert_eq!(deparse_expr(&plan, col_name)?, want);
  }
  Ok(())
}

#[test]
fn row_comparison_deparse_rejects_odd_arity() -> Result<(), Box<dyn error::Error>> {
  let node_li = [
    ExprNode::Int4(1),
    ExprNode::FuncCall {
      id: FuncId::RowLt,
      arg_li: 0..1,
    },
  ];
  let arg_li = [ExprId(0)];
  let plan = compile_expr(&encode_expr(&node_li, &arg_li, ExprId(1))?, Vec::new())?;
  assert!(matches!(
    deparse_expr(&plan, |_| None),
    Err(Error::InvalidSpec(_))
  ));
  Ok(())
}

#[test]
fn reserved_keyword_column_is_quoted_for_reparse() -> Result<(), Box<dyn error::Error>> {
  let raw = encode_expr(&[ExprNode::Column(1)], &[], ExprId(0))?;
  let plan = compile_expr(&raw, vec![ColId::new(1)])?;
  assert_eq!(
    deparse_expr(&plan, |_| Some(String::from("order")))?,
    "\"order\""
  );
  Ok(())
}

#[test]
fn cast_type_mod_survives_the_wire_roundtrip() -> Result<(), Box<dyn error::Error>> {
  let node_li = [
    ExprNode::Column(3),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int4,
      type_mod: 42,
    },
  ];
  let plan = compile_expr(&encode_expr(&node_li, &[], ExprId(1))?, vec![ColId::new(3)])?;
  assert!(
    matches!(
      plan.node_li().last(),
      Some(ExprNode::Cast {
        type_mod: 42,
        to: SqlType::Int4,
        ..
      })
    ),
    "Cast::type_mod was dropped by the codec"
  );
  Ok(())
}

#[test]
fn cyclic_expression_graph_is_rejected() -> Result<(), Box<dyn error::Error>> {
  let node_li = [ExprNode::Not(ExprId(0))];
  let err = compile_expr(&encode_expr(&node_li, &[], ExprId(0))?, Vec::new())
    .err()
    .map(|err| matches!(err, Error::InvalidSpec(_)));
  assert_eq!(err, Some(true), "a self-referencing node must be rejected");
  Ok(())
}

#[test]
fn over_deep_expression_chain_is_rejected() -> Result<(), Box<dyn error::Error>> {
  const DEPTH: usize = 300;
  let mut node_li: Vec<ExprNode> = (1..DEPTH)
    .map(|next| ExprNode::Not(ExprId(next as u32)))
    .collect();
  node_li.push(ExprNode::Int4(0));
  let err = compile_expr(&encode_expr(&node_li, &[], ExprId(0))?, Vec::new())
    .err()
    .map(|err| matches!(err, Error::InvalidSpec(_)));
  assert_eq!(err, Some(true), "an over-deep chain must be rejected");
  Ok(())
}

#[test]
fn persisted_column_id_survives_dropped_prefix_columns() -> Result<(), Box<dyn error::Error>> {
  let node_li = [
    ExprNode::Column(3),
    ExprNode::Int8(1),
    ExprNode::Binary {
      op: anydb_expr::BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let raw = encode_expr(&node_li, &[], ExprId(2))?;
  let active_col_li = vec![ColId::new(1), ColId::new(3), ColId::new(4)];
  let plan = compile_expr(&raw, active_col_li.clone())?;
  assert_eq!(plan.referenced_col_li(), &[ColId::new(3)]);
  let row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(9))
    .with_field(ColId::new(3), OwnedDatum::Int8(41))
    .with_field(ColId::new(4), OwnedDatum::Int8(100));
  assert_eq!(plan.eval(&row)?, OwnedDatum::Int8(42));

  let dropped = encode_expr(&[ExprNode::Column(2)], &[], ExprId(0))?;
  assert!(matches!(
    compile_expr(&dropped, active_col_li),
    Err(Error::InvalidSpec(_))
  ));
  Ok(())
}

#[test]
fn legacy_expression_and_corrupt_bytes_are_rejected() -> Result<(), Box<dyn error::Error>> {
  let legacy_magic_v3 = [0x58_u8, 0x45, 3, 1, 0, 0, 0, 0, 0, 0, 0, 17, 1, 0, 0, 0];
  assert!(!anydb_index::is_binary_expr(&legacy_magic_v3));
  assert!(!anydb_index::is_binary_expr(b"id > 0"));
  assert!(matches!(
    compile_expr(&legacy_magic_v3, vec![ColId::new(1)]),
    Err(Error::BadExprRaw)
  ));
  let legacy_zero_tag = [0x00_u8, 0xFF, 0xFF];
  assert!(!anydb_index::is_binary_expr(&legacy_zero_tag));
  assert!(matches!(
    compile_expr(&legacy_zero_tag, Vec::new()),
    Err(Error::BadExprRaw)
  ));
  let tagged_corrupt = [b'I', b'D', b'X', b'E', 1, 0, 0, 0, 0xFF, 0, 0, 0, 0];
  assert!(anydb_index::is_binary_expr(&tagged_corrupt));
  assert!(matches!(
    compile_expr(&tagged_corrupt, Vec::new()),
    Err(Error::BadExprRaw)
  ));
  let mut raw = encode_expr(&[ExprNode::Int8(1)], &[], ExprId(0))?;
  assert!(anydb_index::is_binary_expr(&raw));

  // Any CRC bitflip, version bump, or non-zero incompat_flags must be rejected.
  let mut flipped = raw.clone();
  flipped[8] ^= 0x01;
  assert!(matches!(
    compile_expr(&flipped, Vec::new()),
    Err(Error::BadExprRaw)
  ));
  let mut bad_ver = raw.clone();
  bad_ver[4] = 2;
  assert!(matches!(
    compile_expr(&bad_ver, Vec::new()),
    Err(Error::BadExprRaw)
  ));
  let mut bad_incompat = raw.clone();
  bad_incompat[6] = 1;
  assert!(matches!(
    compile_expr(&bad_incompat, Vec::new()),
    Err(Error::BadExprRaw)
  ));

  raw.pop();
  assert!(matches!(
    compile_expr(&raw, Vec::new()),
    Err(Error::BadExprRaw)
  ));
  Ok(())
}

#[test]
fn icode_expr_round_trips_literals_cast_and_func_calls() -> Result<(), Box<dyn error::Error>> {
  let node_li = [
    ExprNode::Column(3),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Text,
      type_mod: -1,
    },
    ExprNode::Param(0),
    ExprNode::FuncCall {
      id: anydb_expr::FuncId::Concat,
      arg_li: 0..2,
    },
  ];
  let raw = anydb_index::encode_expr_with_params(
    &node_li,
    &[ExprId(1), ExprId(2)],
    ExprId(3),
    &[OwnedDatum::Text("ok".into())],
  )?;
  let plan = compile_expr(&raw, vec![ColId::new(3)])?;
  let row = Row::new().with_field(ColId::new(3), OwnedDatum::Int8(7));
  assert_eq!(plan.eval(&row)?, OwnedDatum::Text("7ok".into()));
  Ok(())
}

#[test]
fn remap_expr_slots_rewrites_permanent_column_ids() -> Result<(), Box<dyn error::Error>> {
  let raw = encode_expr(&[ExprNode::Column(3)], &[], ExprId(0))?;
  let remapped = remap_expr_slots(
    &raw,
    &[ColId::new(1), ColId::new(3), ColId::new(4)],
    &[(ColId::new(3), ColId::new(7))],
    &[ColId::new(7)],
  )?;
  let plan = compile_expr(&remapped, vec![ColId::new(7)])?;
  assert_eq!(plan.referenced_col_li(), &[ColId::new(7)]);
  Ok(())
}

#[test]
fn gv7_76_deparse_preserves_float4_and_float8_types_and_decimals()
-> Result<(), Box<dyn error::Error>> {
  let node_li = [
    ExprNode::Float4(2.0),
    ExprNode::Float8(3.0),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let raw = encode_expr(&node_li, &[ExprId(0), ExprId(1)], ExprId(2))?;
  let plan = compile_expr(&raw, Vec::new())?;
  assert_eq!(
    deparse_expr(&plan, col_name)?,
    "(2.0::float4 + 3.0::float8)"
  );
  Ok(())
}

#[test]
fn deparse_expr_rejects_exponential_shared_dag_blowup() -> Result<(), Box<dyn error::Error>> {
  let mut node_li = Vec::with_capacity(65);
  node_li.push(ExprNode::Bool(true));
  for i in 1..=64_u32 {
    let child = ExprId(i - 1);
    node_li.push(ExprNode::And(child, child));
  }
  let raw = encode_expr(&node_li, &[], ExprId(64))?;
  let plan = compile_expr(&raw, Vec::new())?;
  let err = deparse_expr(&plan, col_name)
    .expect_err("shared DAG exponential expansion must hit render step budget");
  assert!(matches!(err, Error::InvalidSpec(_)));
  Ok(())
}

fn test_crc32c(data: &[u8]) -> u32 {
  let mut crc = !0_u32;
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      let mask = (crc & 1).wrapping_neg();
      crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
    }
  }
  !crc
}

#[test]
fn compile_expr_rejects_trailing_bytes_inside_valid_crc_frame() -> Result<(), Box<dyn error::Error>>
{
  let raw = encode_expr(&[ExprNode::Int8(42)], &[], ExprId(0))?;
  let mut frame = raw[..raw.len() - 4].to_vec();
  frame.push(0x99);
  let sum = test_crc32c(&frame);
  frame.extend_from_slice(&sum.to_le_bytes());
  assert!(matches!(
    compile_expr(&frame, Vec::new()),
    Err(Error::BadExprRaw)
  ));
  Ok(())
}

#[test]
fn deparse_expr_rejects_repeated_large_bytea_coalesce_amplification()
-> Result<(), Box<dyn error::Error>> {
  let blob = vec![0xAB_u8; 512 * 1024];
  let node_li = [ExprNode::Param(0), ExprNode::Coalesce(0..8)];
  let arg_li = [ExprId(0); 8];
  let raw = anydb_index::encode_expr_with_params(
    &node_li,
    &arg_li,
    ExprId(1),
    &[OwnedDatum::Bytea(blob.into())],
  )?;
  let plan = compile_expr(&raw, Vec::new())?;
  let err = deparse_expr(&plan, col_name)
    .expect_err("repeated large Bytea references within step budget must hit byte budget");
  assert!(matches!(err, Error::InvalidSpec(_)));
  Ok(())
}
