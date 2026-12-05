//! IR layout, compile-time folding, cast matrix and function registry.

use core::mem::{align_of, size_of};

use anydb_base::SqlType;
use anydb_expr::{
  BinaryOp, CastContext, CastKind, ExprId, ExprIr, ExprNode, FuncId, UnaryOp, can_cast, cast_kind,
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

const NODE_LI: &[ExprNode] = &[
  ExprNode::Int4(2),
  ExprNode::Int4(3),
  ExprNode::Binary {
    op: BinaryOp::Add,
    left: ExprId(0),
    right: ExprId(1),
  },
  ExprNode::Unary {
    op: UnaryOp::Neg,
    arg: ExprId(2),
  },
];

const IR: ExprIr<'static> = ExprIr::from_node_li(NODE_LI);
const FOLDED: Option<i64> = IR.fold_i64(ExprId(2));
const NEGATED: Option<i64> = IR.fold_i64(ExprId(3));

#[test]
fn const_ir_lives_in_read_only_memory_and_folds() {
  assert_eq!(FOLDED, Some(5));
  assert_eq!(NEGATED, Some(-5));
  assert_eq!(IR.node(ExprId(0)), Some(&ExprNode::Int4(2)));
  assert!(IR.node(ExprId(4)).is_none());
}

const ARG_LI: &[ExprId] = &[ExprId(0), ExprId(2)];

#[test]
fn argument_slice_is_indirected_by_id() {
  let ir = ExprIr::new(NODE_LI, ARG_LI);
  assert_eq!(ir.arg(0), Some(ExprId(0)));
  assert_eq!(ir.arg(1), Some(ExprId(2)));
  assert_eq!(ir.arg(2), None);
  assert_eq!(ir.arg_slice(0..2), Some(ARG_LI));
}

#[test]
fn cast_matrix_classifies_postgres_contexts() {
  assert_eq!(cast_kind(SqlType::Int2, SqlType::Int4), CastKind::Implicit);
  assert_eq!(cast_kind(SqlType::Int4, SqlType::Int8), CastKind::Implicit);
  assert_eq!(
    cast_kind(SqlType::Int4, SqlType::Float8),
    CastKind::Implicit
  );
  assert_eq!(
    cast_kind(SqlType::Int4, SqlType::Numeric),
    CastKind::Implicit
  );
  assert_eq!(
    cast_kind(SqlType::Int8, SqlType::Int2),
    CastKind::Assignment
  );
  assert_eq!(cast_kind(SqlType::Text, SqlType::Int4), CastKind::Explicit);
  assert_eq!(
    cast_kind(SqlType::Uuid, SqlType::Text),
    CastKind::Assignment
  );

  assert!(can_cast(
    SqlType::Int2,
    SqlType::Int4,
    CastContext::Implicit
  ));
  assert!(!can_cast(
    SqlType::Int8,
    SqlType::Int2,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::Int8,
    SqlType::Int2,
    CastContext::Assignment
  ));
  assert!(can_cast(
    SqlType::Text,
    SqlType::Uuid,
    CastContext::Explicit
  ));
  assert!(!can_cast(
    SqlType::Uuid,
    SqlType::Int4,
    CastContext::Explicit
  ));
  assert!(can_cast(
    SqlType::Oid,
    SqlType::Regclass,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::Int8,
    SqlType::Regclass,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::Text,
    SqlType::Regclass,
    CastContext::Explicit
  ));
}

#[test]
fn function_registry_round_trips_every_name() {
  let mut count = 0;
  for id in FuncId::list() {
    count += 1;
    assert_eq!(FuncId::from_name(id.sql_name()), Some(id));
    assert!(!id.sql_name().is_empty());
  }
  assert!(count > 40);
  assert_eq!(FuncId::from_name("lower"), Some(FuncId::Lower));
  assert_eq!(FuncId::from_name("uuidv7"), Some(FuncId::UuidV7));
  assert_eq!(FuncId::from_name("no_such_function"), None);
  assert_eq!(FuncId::Lower.signature().ret, SqlType::Text);
}

#[test]
fn expr_node_stays_compact() {
  // The 128-bit literals are packed into 8-byte-aligned integers, so one node
  // fits in three machine words and the flat IR stays cache friendly.
  assert_eq!(size_of::<ExprNode>(), 24);
  assert_eq!(align_of::<ExprNode>(), 8);
}
