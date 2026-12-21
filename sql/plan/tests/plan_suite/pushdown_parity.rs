//! `core/expr` pushdown policy and `kv/tikv` compiler parity.
//!
//! Every expression the optimizer may mark `ExactPushable` or `GuardPushable`
//! must lower to a well-formed TiPB expression; otherwise a plan accepted by
//! the splitter would fail inside `CoprClient::open_stream`.

use std::error::Error;

use anydb_base::SqlType;
use anydb_copr::compile_expr_ir;
use anydb_expr::{
  BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, ParamValue, SchemaHint,
  TiKvPushdownPolicy, UnaryOp, is_tikv_pushable,
};
use anydb_kv_proto::tipb::{ExprType, ScalarFuncSig};

/// Asserts the classifier accepts the expression and the compiler lowers it.
fn assert_pushable(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId, col_li: &[ColumnHint]) {
  let ir = ExprIr::new(node_li, arg_li);
  let hint = SchemaHint::new(col_li, &[]);
  let policy = is_tikv_pushable(&ir, root, &hint, EvalPolicy::PG);
  assert!(
    !matches!(policy, TiKvPushdownPolicy::LocalOnly),
    "classifier rejected a pushable expression: {node_li:?}"
  );
  assert!(
    compile_expr_ir(&ir, root, &hint, EvalPolicy::PG).is_ok(),
    "compiler rejected {policy:?} expression: {node_li:?}"
  );
}

/// Asserts the compiler lowers a pushable expression to `sig`.
fn assert_signature(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_li: &[ColumnHint],
  sig: ScalarFuncSig,
) {
  let ir = ExprIr::new(node_li, arg_li);
  let hint = SchemaHint::new(col_li, &[]);
  assert!(
    !is_tikv_pushable(&ir, root, &hint, EvalPolicy::PG).is_local(),
    "classifier rejected a pushable expression: {node_li:?}"
  );
  let compiled = compile_expr_ir(&ir, root, &hint, EvalPolicy::PG);
  assert!(
    compiled.as_ref().is_ok_and(|expr| expr.sig == sig as i32),
    "compiler did not lower to {sig:?}: {compiled:?}"
  );
}

/// Asserts the classifier keeps an expression local.
fn assert_local(node_li: &[ExprNode], root: ExprId, col_li: &[ColumnHint]) {
  let ir = ExprIr::from_node_li(node_li);
  let hint = SchemaHint::new(col_li, &[]);
  assert!(
    is_tikv_pushable(&ir, root, &hint, EvalPolicy::PG).is_local(),
    "classifier accepted a local-only expression: {node_li:?}"
  );
}

#[test]
fn every_pushable_literal_lowers_to_tipb() {
  let int_hint = [ColumnHint::new(SqlType::Int4)];
  let literal_li = [
    ExprNode::Null,
    ExprNode::Bool(true),
    ExprNode::Int1(-1),
    ExprNode::Int2(2),
    ExprNode::Int4(3),
    ExprNode::Int8(4),
    ExprNode::Uint1(5),
    ExprNode::Uint2(6),
    ExprNode::Uint4(7),
    ExprNode::Uint8(8),
    ExprNode::Float4(1.5),
    ExprNode::Float8(-2.5),
  ];
  for node in &literal_li {
    let node_li = [node.clone()];
    assert_pushable(&node_li, &[], ExprId(0), &int_hint);
  }
  let text = [ExprNode::Text("hi")];
  assert_pushable(&text, &[], ExprId(0), &int_hint);
  let byte_li = [ExprNode::Bytea(&[1, 2, 3])];
  assert_pushable(&byte_li, &[], ExprId(0), &int_hint);
  // UUIDs travel as opaque sixteen-byte blobs and compare exactly.
  let uuid = [ExprNode::Uuid([0_u8; 16])];
  assert_pushable(&uuid, &[], ExprId(0), &int_hint);
}

#[test]
fn local_only_literal_stays_local() {
  let int_hint = [ColumnHint::new(SqlType::Int4)];
  let int128 = [ExprNode::Int128(1_i128.into())];
  assert_local(&int128, ExprId(0), &int_hint);
  let uint128 = [ExprNode::Uint128(1_u128.into())];
  assert_local(&uint128, ExprId(0), &int_hint);
  let param = [ExprNode::Param(0)];
  let param_hint = [ColumnHint::new(SqlType::Int4)];
  let ir = ExprIr::from_node_li(&param);
  assert!(
    is_tikv_pushable(
      &ir,
      ExprId(0),
      &SchemaHint::new(&param_hint, &[]),
      EvalPolicy::PG
    )
    .is_local()
  );
}

#[test]
fn every_pushable_column_kind_lowers_to_tipb() {
  let hint_li = [
    SqlType::Bool,
    SqlType::Int1,
    SqlType::Int2,
    SqlType::Int4,
    SqlType::Int8,
    SqlType::Uint1,
    SqlType::Uint2,
    SqlType::Uint4,
    SqlType::Uint8,
    SqlType::Float4,
    SqlType::Float8,
    SqlType::Text,
    SqlType::Varchar,
    SqlType::Char,
    SqlType::Name,
    SqlType::Bytea,
    SqlType::Uuid,
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::TimestampTz,
    SqlType::Numeric,
    SqlType::Vector,
  ];
  for kind in hint_li {
    let hint = if kind == SqlType::Numeric {
      ColumnHint::numeric(38, 0)
    } else {
      ColumnHint::new(kind)
    };
    let col_li = [hint];
    let node_li = [ExprNode::Column(0)];
    assert_pushable(&node_li, &[], ExprId(0), &col_li);
  }
}

#[test]
fn unary_and_predicate_node_lowers_to_tipb() {
  let int_hint = [ColumnHint::new(SqlType::Int4)];
  let real_hint = [ColumnHint::new(SqlType::Float8)];
  let uint_hint = [ColumnHint::new(SqlType::Uint8)];
  let bool_hint = [ColumnHint::new(SqlType::Bool)];
  for op in [
    UnaryOp::Neg,
    UnaryOp::Abs,
    UnaryOp::IsNull,
    UnaryOp::IsNotNull,
    UnaryOp::IsUnknown,
  ] {
    let node_li = [ExprNode::Column(0), ExprNode::Unary { op, arg: ExprId(0) }];
    assert_pushable(&node_li, &[], ExprId(1), &int_hint);
  }
  for op in [
    UnaryOp::Not,
    UnaryOp::IsNull,
    UnaryOp::IsNotNull,
    UnaryOp::IsTrue,
    UnaryOp::IsFalse,
    UnaryOp::IsUnknown,
  ] {
    let node_li = [ExprNode::Column(0), ExprNode::Unary { op, arg: ExprId(0) }];
    assert_pushable(&node_li, &[], ExprId(1), &bool_hint);
  }
  for op in [UnaryOp::Neg, UnaryOp::Abs] {
    let node_li = [ExprNode::Column(0), ExprNode::Unary { op, arg: ExprId(0) }];
    assert_pushable(&node_li, &[], ExprId(1), &real_hint);
  }
  let abs = [
    ExprNode::Column(0),
    ExprNode::Unary {
      op: UnaryOp::Abs,
      arg: ExprId(0),
    },
  ];
  assert_pushable(&abs, &[], ExprId(1), &uint_hint);
  // A signed complement is not the MySQL unsigned complement TiKV computes.
  let bit_not = [
    ExprNode::Column(0),
    ExprNode::Unary {
      op: UnaryOp::BitNot,
      arg: ExprId(0),
    },
  ];
  assert_local(&bit_not, ExprId(1), &int_hint);
}

#[test]
fn comparison_lower_to_typed_signature() {
  let group_li = [
    vec![
      ColumnHint::new(SqlType::Int4),
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Uint4),
      ColumnHint::new(SqlType::Float8),
      ColumnHint::new(SqlType::Text),
      ColumnHint::new(SqlType::Bytea),
      ColumnHint::new(SqlType::Date),
    ],
    vec![
      ColumnHint::new(SqlType::Uint8),
      ColumnHint::new(SqlType::Float4),
    ],
  ];
  for group in group_li {
    for hint in group {
      for op in [
        BinaryOp::Eq,
        BinaryOp::Ne,
        BinaryOp::Lt,
        BinaryOp::Le,
        BinaryOp::Gt,
        BinaryOp::Ge,
      ] {
        let node_li = [
          ExprNode::Column(0),
          ExprNode::Column(1),
          ExprNode::Binary {
            op,
            left: ExprId(0),
            right: ExprId(1),
          },
        ];
        let col_li = [hint, hint];
        assert_pushable(&node_li, &[], ExprId(2), &col_li);
      }
    }
  }
}

#[test]
fn arithmetic_bitwise_and_text_lower_to_tipb() {
  for kind in [SqlType::Int4, SqlType::Uint8, SqlType::Numeric] {
    let hint = if kind == SqlType::Numeric {
      ColumnHint::numeric(38, 0)
    } else {
      ColumnHint::new(kind)
    };
    for op in [
      BinaryOp::Add,
      BinaryOp::Sub,
      BinaryOp::Mul,
      BinaryOp::Div,
      BinaryOp::Mod,
    ] {
      let node_li = [
        ExprNode::Column(0),
        ExprNode::Column(1),
        ExprNode::Binary {
          op,
          left: ExprId(0),
          right: ExprId(1),
        },
      ];
      // TiKV reports division by zero as a warning that yields NULL, which
      // contradicts PostgreSQL's `22012`, so numeric division stays local.
      if kind == SqlType::Numeric && matches!(op, BinaryOp::Div | BinaryOp::Mod) {
        assert_local(&node_li, ExprId(2), &[hint, hint]);
      } else {
        assert_pushable(&node_li, &[], ExprId(2), &[hint, hint]);
      }
    }
  }
  // A float remainder has no TiKV signature.
  let real_hint = ColumnHint::new(SqlType::Float8);
  let float_mod = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Mod,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_local(&float_mod, ExprId(2), &[real_hint, real_hint]);
  let uint_hint = ColumnHint::new(SqlType::Uint8);
  for op in [BinaryOp::BitAnd, BinaryOp::BitOr, BinaryOp::BitXor] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    assert_pushable(&node_li, &[], ExprId(2), &[uint_hint, uint_hint]);
  }
  let int_hint = ColumnHint::new(SqlType::Int4);
  for op in [
    BinaryOp::BitAnd,
    BinaryOp::BitOr,
    BinaryOp::BitXor,
    BinaryOp::Shl,
    BinaryOp::Shr,
  ] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    assert_local(&node_li, ExprId(2), &[int_hint, int_hint]);
  }
  let text_hint = ColumnHint::new(SqlType::Text);
  let like = [
    ExprNode::Column(0),
    ExprNode::Text("a%"),
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_pushable(&like, &[], ExprId(2), &[text_hint, text_hint]);
  // A column pattern may end in an unescaped backslash, so it stays local.
  let dynamic_like = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_local(&dynamic_like, ExprId(2), &[text_hint, text_hint]);
  let concat = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Concat,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_pushable(&concat, &[], ExprId(2), &[text_hint, text_hint]);
}

#[test]
fn logical_case_coalesce_nullif_and_distinct_lower_to_tipb() {
  let int_hint = [ColumnHint::new(SqlType::Int4)];
  let bool_hint = [ColumnHint::new(SqlType::Bool)];
  let and = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::And(ExprId(0), ExprId(1)),
  ];
  assert_pushable(&and, &[], ExprId(2), &[bool_hint[0], bool_hint[0]]);
  let or = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Or(ExprId(0), ExprId(1)),
  ];
  assert_pushable(&or, &[], ExprId(2), &[bool_hint[0], bool_hint[0]]);
  let not = [ExprNode::Column(0), ExprNode::Not(ExprId(0))];
  assert_pushable(&not, &[], ExprId(1), &bool_hint);

  let case = [
    ExprNode::Column(0),
    ExprNode::Int4(7),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(1),
    },
  ];
  let case_arg = [ExprId(0), ExprId(1)];
  assert_pushable(&case, &case_arg, ExprId(2), &[bool_hint[0], int_hint[0]]);
  // A non-boolean WHEN arm has no TiKV equivalent.
  assert_local(&case, ExprId(2), &[int_hint[0], int_hint[0]]);

  let coalesce = [
    ExprNode::Column(0),
    ExprNode::Column(0),
    ExprNode::Coalesce(0..2),
  ];
  let coalesce_arg = [ExprId(0), ExprId(1)];
  assert_pushable(&coalesce, &coalesce_arg, ExprId(2), &int_hint);

  let nullif = [
    ExprNode::Column(0),
    ExprNode::Column(0),
    ExprNode::NullIf(ExprId(0), ExprId(1)),
  ];
  assert_pushable(&nullif, &[], ExprId(2), &int_hint);

  for negated in [false, true] {
    let distinct = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::IsDistinct {
        left: ExprId(0),
        right: ExprId(1),
        negated,
      },
    ];
    assert_pushable(&distinct, &[], ExprId(2), &[int_hint[0], int_hint[0]]);
  }
}

#[test]
fn cast_and_vector_func_lower_to_tipb() {
  let int_hint = [ColumnHint::new(SqlType::Int4)];
  for to in [SqlType::Int8, SqlType::Float8, SqlType::Numeric] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod: -1,
      },
    ];
    assert_pushable(&node_li, &[], ExprId(1), &int_hint);
  }
  // TiKV evaluates `Cast*AsReal` in `f64` and never rounds the result back to
  // `f32`, so a non-identity cast into `float4` cannot be pushed.
  let real_hint = [ColumnHint::new(SqlType::Float8)];
  let cast = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Float4,
      type_mod: -1,
    },
  ];
  assert_local(&cast, ExprId(1), &real_hint);

  let vector_hint = [
    ColumnHint::new(SqlType::Vector),
    ColumnHint::new(SqlType::Vector),
  ];
  for func in [
    FuncId::VecL1Distance,
    FuncId::VecL2Distance,
    FuncId::VecCosineDistance,
    FuncId::VecNegativeInnerProduct,
  ] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::FuncCall {
        id: func,
        arg_li: 0..2,
      },
    ];
    let arg_li = [ExprId(0), ExprId(1)];
    assert_pushable(&node_li, &arg_li, ExprId(2), &vector_hint);
  }
  for func in [FuncId::VecL2Norm, FuncId::VecDims] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: func,
        arg_li: 0..1,
      },
    ];
    let arg_li = [ExprId(0)];
    assert_pushable(&node_li, &arg_li, ExprId(1), &vector_hint[..1]);
  }
}

#[test]
fn is_distinct_negation_matches_sql() -> Result<(), Box<dyn Error>> {
  let int_hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int4),
  ];
  let hint = SchemaHint::new(&int_hint, &[]);
  for negated in [false, true] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::IsDistinct {
        left: ExprId(0),
        right: ExprId(1),
        negated,
      },
    ];
    let ir = ExprIr::from_node_li(&node_li);
    assert!(!is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG).is_local());
    let expr = compile_expr_ir(&ir, ExprId(2), &hint, EvalPolicy::PG)?;
    if negated {
      // IS NOT DISTINCT FROM keeps the raw NULL-safe equality result.
      assert_eq!(expr.sig, ScalarFuncSig::NullEqint as i32);
    } else {
      // IS DISTINCT FROM negates the equality result.
      assert_eq!(expr.sig, ScalarFuncSig::UnaryNotInt as i32);
      assert_eq!(
        expr.child_li.first().map(|child| child.sig),
        Some(ScalarFuncSig::NullEqint as i32)
      );
    }
  }
  Ok(())
}

#[test]
fn mixed_numeric_operand_lowers_to_wider_signature() {
  let real_hint = [ColumnHint::new(SqlType::Float8)];
  let equal = [
    ExprNode::Int4(1),
    ExprNode::Column(0),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_signature(&equal, &[], ExprId(2), &real_hint, ScalarFuncSig::Eqreal);

  let add = [
    ExprNode::Int4(1),
    ExprNode::Column(0),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_signature(&add, &[], ExprId(2), &real_hint, ScalarFuncSig::PlusReal);

  let bool_hint = [ColumnHint::new(SqlType::Bool)];
  let case = [
    ExprNode::Column(0),
    ExprNode::Float8(1.5),
    ExprNode::Null,
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(2),
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  assert_signature(
    &case,
    &arg_li,
    ExprId(3),
    &bool_hint,
    ScalarFuncSig::CaseWhenReal,
  );
}

#[test]
fn released_builtins_lower_to_tipb() {
  let int_hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int4),
  ];
  let binary = [ExprNode::Column(0), ExprNode::Column(1)];
  let arg_li = [ExprId(0), ExprId(1)];
  // TiKV skips NULL operands for `greatest`/`least` and `concat`, while the
  // PostgreSQL semantics here propagate them.
  for id in [FuncId::Greatest, FuncId::Least] {
    let mut node_li = binary.to_vec();
    node_li.push(ExprNode::FuncCall { id, arg_li: 0..2 });
    assert_local(&node_li, ExprId(2), &int_hint);
  }
  let mut mod_node_li = binary.to_vec();
  mod_node_li.push(ExprNode::FuncCall {
    id: FuncId::Mod,
    arg_li: 0..2,
  });
  assert_pushable(&mod_node_li, &arg_li, ExprId(2), &int_hint);

  let text_hint = [
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Text),
  ];
  let concat = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall {
      id: FuncId::Concat,
      arg_li: 0..2,
    },
  ];
  assert_local(&concat, ExprId(2), &text_hint);

  let like = [
    ExprNode::Column(0),
    ExprNode::Text("a%"),
    ExprNode::FuncCall {
      id: FuncId::Like,
      arg_li: 0..2,
    },
  ];
  assert_pushable(&like, &arg_li, ExprId(2), &text_hint);

  let float_hint = [ColumnHint::new(SqlType::Float8)];
  let math = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::Ceil,
      arg_li: 0..1,
    },
  ];
  assert_pushable(&math, &[ExprId(0)], ExprId(1), &float_hint);

  let numeric_hint = [ColumnHint::numeric(20, 0)];
  let abs = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::Abs,
      arg_li: 0..1,
    },
  ];
  assert_pushable(&abs, &[ExprId(0)], ExprId(1), &numeric_hint);
}

#[test]
fn bound_parameter_lowers_to_a_typed_literal() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let text_value = [Some(ParamValue::Text("abc"))];
  let ir = ExprIr::from_node_li(&[ExprNode::Param(0)]);
  let hint = SchemaHint::with_param_value(&[], &text_hint, &text_value);
  assert!(!is_tikv_pushable(&ir, ExprId(0), &hint, EvalPolicy::PG).is_local());
  let expr = compile_expr_ir(&ir, ExprId(0), &hint, EvalPolicy::PG).expect("text parameter");
  assert_eq!(expr.tp, ExprType::String as i32);
  assert_eq!(expr.val, b"abc");

  let numeric_hint = [ColumnHint::numeric(20, 4)];
  let numeric_value = [Some(ParamValue::Numeric("123.4500"))];
  let ir = ExprIr::from_node_li(&[ExprNode::Param(0)]);
  let hint = SchemaHint::with_param_value(&[], &numeric_hint, &numeric_value);
  let expr = compile_expr_ir(&ir, ExprId(0), &hint, EvalPolicy::PG).expect("decimal parameter");
  assert_eq!(expr.tp, ExprType::MysqlDecimal as i32);
  assert!(!expr.val.is_empty());

  let bytea_hint = [ColumnHint::new(SqlType::Bytea)];
  let bytea_value = [Some(ParamValue::Bytea(&[7, 8]))];
  let ir = ExprIr::from_node_li(&[ExprNode::Param(0)]);
  let hint = SchemaHint::with_param_value(&[], &bytea_hint, &bytea_value);
  let expr = compile_expr_ir(&ir, ExprId(0), &hint, EvalPolicy::PG).expect("bytea parameter");
  assert_eq!(expr.tp, ExprType::Bytes as i32);
  assert_eq!(expr.val, [7, 8]);
}

#[test]
fn text_builtin_lowers_to_utf8_signature() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let one_arg = [ExprId(0)];
  for (id, sig) in [
    (FuncId::Length, ScalarFuncSig::CharLengthUtf8),
    (FuncId::OctetLength, ScalarFuncSig::Length),
  ] {
    let node_li = [ExprNode::Column(0), ExprNode::FuncCall { id, arg_li: 0..1 }];
    assert_signature(&node_li, &one_arg, ExprId(1), &text_hint, sig);
  }

  let two_hint = [
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Text),
  ];
  let two_arg = [ExprId(0), ExprId(1)];
  for id in [FuncId::Position, FuncId::Strpos] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::FuncCall { id, arg_li: 0..2 },
    ];
    assert_signature(
      &node_li,
      &two_arg,
      ExprId(2),
      &two_hint,
      ScalarFuncSig::Locate2ArgsUtf8,
    );
  }

  let substring = [
    ExprNode::Column(0),
    ExprNode::Int4(2),
    ExprNode::Int4(3),
    ExprNode::FuncCall {
      id: FuncId::Substring,
      arg_li: 0..3,
    },
  ];
  assert_signature(
    &substring,
    &[ExprId(0), ExprId(1), ExprId(2)],
    ExprId(3),
    &text_hint,
    ScalarFuncSig::Substring3ArgsUtf8,
  );
}

#[test]
fn lower_and_upper_stay_local() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  for id in [FuncId::Lower, FuncId::Upper] {
    let node_li = [ExprNode::Column(0), ExprNode::FuncCall { id, arg_li: 0..1 }];
    assert_local(&node_li, ExprId(1), &text_hint);
  }
}

#[test]
fn substring_with_a_negative_or_variable_start_stays_local() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let negative = [
    ExprNode::Column(0),
    ExprNode::Int4(-1),
    ExprNode::FuncCall {
      id: FuncId::Substr,
      arg_li: 0..2,
    },
  ];
  assert_local(&negative, ExprId(2), &text_hint);

  let variable_hint = [
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Int4),
  ];
  let variable = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall {
      id: FuncId::Substring,
      arg_li: 0..2,
    },
  ];
  assert_local(&variable, ExprId(2), &variable_hint);
}
