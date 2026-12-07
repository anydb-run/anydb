//! IR layout, compile-time folding, cast matrix and function registry.

use core::mem::{align_of, size_of};

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprIr, ExprNode, FuncId, UnaryOp, can_cast};
use strum::IntoEnumIterator;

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
fn argument_slice_is_indirected_by_range() {
  let ir = ExprIr::new(NODE_LI, ARG_LI);
  assert_eq!(ir.arg_slice(0..1), Some(&ARG_LI[..1]));
  assert_eq!(ir.arg_slice(1..2), Some(&ARG_LI[1..]));
  assert_eq!(ir.arg_slice(0..2), Some(ARG_LI));
  assert_eq!(ir.arg_slice(2..3), None);
}

#[test]
fn cast_matrix_classifies_postgres_context() {
  // Widening numeric coercions are implicit.
  assert!(can_cast(
    SqlType::Int2,
    SqlType::Int4,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::Int4,
    SqlType::Int8,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::Int4,
    SqlType::Float8,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::Int4,
    SqlType::Numeric,
    CastContext::Implicit
  ));
  // A narrowing integer cast needs an assignment context.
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
  // Parsing text needs an explicit cast, while rendering to text is implicit
  // only for the same type.
  assert!(!can_cast(
    SqlType::Text,
    SqlType::Int4,
    CastContext::Assignment
  ));
  assert!(can_cast(
    SqlType::Text,
    SqlType::Int4,
    CastContext::Explicit
  ));
  assert!(!can_cast(
    SqlType::Uuid,
    SqlType::Text,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::Uuid,
    SqlType::Text,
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
  // Bit strings exchange with text and integers only.
  assert!(can_cast(SqlType::Text, SqlType::Bit, CastContext::Explicit));
  assert!(can_cast(SqlType::Int4, SqlType::Bit, CastContext::Explicit));
  assert!(can_cast(
    SqlType::VarBit,
    SqlType::Text,
    CastContext::Assignment
  ));
  assert!(!can_cast(
    SqlType::Float8,
    SqlType::Bit,
    CastContext::Explicit
  ));
  assert!(!can_cast(
    SqlType::Bool,
    SqlType::Bit,
    CastContext::Explicit
  ));
  assert!(!can_cast(
    SqlType::Date,
    SqlType::Bit,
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
fn cast_matrix_links_concrete_array_and_opaque_type() {
  // A type casts to itself even when it shares the opaque `Other` class.
  assert!(can_cast(
    SqlType::Point,
    SqlType::Point,
    CastContext::Implicit
  ));
  // Unrelated opaque and array types have no shared representation.
  assert!(!can_cast(
    SqlType::Point,
    SqlType::Xml,
    CastContext::Explicit
  ));
  assert!(!can_cast(
    SqlType::Point,
    SqlType::Int4Array,
    CastContext::Explicit
  ));
  assert!(!can_cast(
    SqlType::Int4Array,
    SqlType::DateArray,
    CastContext::Explicit
  ));
  // Array casts follow their element pair rather than the coarse array class.
  assert!(can_cast(
    SqlType::Int4Array,
    SqlType::Int8Array,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::Int4Array,
    SqlType::TextArray,
    CastContext::Assignment
  ));
  // Opaque types still exchange with text in one direction only.
  assert!(can_cast(
    SqlType::Point,
    SqlType::Text,
    CastContext::Assignment
  ));
  assert!(!can_cast(
    SqlType::Point,
    SqlType::Text,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::Text,
    SqlType::Point,
    CastContext::Explicit
  ));
}

#[test]
fn function_registry_round_trips_every_name() {
  let mut count = 0;
  for id in FuncId::iter() {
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
fn oracle_only_names_do_not_shadow_postgres_functions() {
  // PostgreSQL user functions must be free to use these Oracle spellings.
  for name in [
    "user",
    "uid",
    "contains",
    "instr",
    "nvl",
    "nvl2",
    "sysdate",
    "systimestamp",
    "add_months",
    "months_between",
    "sys_context",
  ] {
    assert_eq!(FuncId::from_name(name), None, "{name}");
  }
  for (name, id) in [
    ("oracle_user", FuncId::User),
    ("oracle_uid", FuncId::Uid),
    ("oracle_contains", FuncId::Contains),
    ("oracle_instr", FuncId::Instr),
    ("oracle_nvl", FuncId::Nvl),
    ("oracle_nvl2", FuncId::Nvl2),
    ("oracle_sysdate", FuncId::Sysdate),
    ("oracle_systimestamp", FuncId::Systimestamp),
    ("oracle_add_months", FuncId::AddMonths),
    ("oracle_months_between", FuncId::MonthsBetween),
    ("oracle_sys_context", FuncId::SysContext),
  ] {
    assert_eq!(FuncId::from_name(name), Some(id), "{name}");
  }
}

#[test]
fn expr_node_stays_compact() {
  // The 128-bit literals are packed into 8-byte-aligned integers, so one node
  // fits in three machine words and the flat IR stays cache friendly.
  assert_eq!(size_of::<ExprNode>(), 24);
  assert_eq!(align_of::<ExprNode>(), 8);
}
