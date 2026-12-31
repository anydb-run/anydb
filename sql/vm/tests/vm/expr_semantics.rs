use anydb_base::{
  JsonbDoc, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, SqlArray, SqlDecimal, SqlInterval,
};
use anydb_sql_vm::{
  ArithOp, CompareOp, Error, EvalPolicy, LogicalOp, RoutineExpr, TruthValue, VarScope,
};

use crate::support::{int, text};

fn arith(op: ArithOp, left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Arithmetic {
    op,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn compare(op: CompareOp, left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op,
    left: Box::new(left),
    right: Box::new(right),
  }
}

#[test]
fn integer_overflow_and_division_by_zero_stay_distinct() {
  let scope = VarScope::new();
  let max = int(i64::MAX);
  assert_eq!(
    arith(ArithOp::Add, max.clone(), int(1)).eval(&scope),
    Err(Error::Overflow)
  );
  assert_eq!(
    arith(ArithOp::Mul, max, int(2)).eval(&scope),
    Err(Error::Overflow)
  );
  assert_eq!(
    arith(
      ArithOp::Sub,
      RoutineExpr::Constant(OwnedDatum::Uint8(0)),
      RoutineExpr::Constant(OwnedDatum::Uint8(1))
    )
    .eval(&scope),
    Err(Error::Overflow)
  );
  assert_eq!(
    arith(ArithOp::Add, int(1), int(2)).eval(&scope),
    Ok(OwnedDatum::Int8(3))
  );
  assert_eq!(
    arith(ArithOp::Div, int(1), int(0)).eval(&scope),
    Err(Error::DivisionByZero)
  );
  assert_eq!(
    arith(ArithOp::Rem, int(1), int(0)).eval(&scope),
    Err(Error::DivisionByZero)
  );
}

#[test]
fn numeric_remainder_uses_the_decimal_kernel() {
  let scope = VarScope::new();
  let value = arith(
    ArithOp::Rem,
    RoutineExpr::Constant(OwnedDatum::Numeric(SqlDecimal::from(7i128))),
    RoutineExpr::Constant(OwnedDatum::Numeric(SqlDecimal::from(4i128))),
  )
  .eval(&scope)
  .expect("numeric remainder succeeds");
  assert_eq!(value, OwnedDatum::Numeric(SqlDecimal::from(3i128)));
  assert_eq!(
    arith(
      ArithOp::Rem,
      RoutineExpr::Constant(OwnedDatum::Numeric(SqlDecimal::from(7i128))),
      RoutineExpr::Constant(OwnedDatum::Numeric(SqlDecimal::from(0i128))),
    )
    .eval(&scope),
    Err(Error::DivisionByZero)
  );
}

#[test]
fn saturating_policy_clamps_instead_of_raising() {
  let scope = VarScope::new();
  let policy = EvalPolicy {
    div_by_zero_null: true,
    overflow_saturate: true,
    empty_str_is_null: false,
  };
  assert_eq!(
    arith(ArithOp::Add, int(i64::MAX), int(1)).eval_with(&scope, policy, 0),
    Ok(OwnedDatum::Int8(i64::MAX))
  );
  assert_eq!(
    arith(ArithOp::Div, int(1), int(0)).eval_with(&scope, policy, 0),
    Ok(OwnedDatum::Null)
  );
  let min = RoutineExpr::Negate(Box::new(RoutineExpr::Constant(OwnedDatum::Int128(
    i128::MIN.into(),
  ))));
  assert_eq!(
    min.eval_with(&scope, policy, 0),
    Ok(OwnedDatum::Int128(i128::MAX.into()))
  );
  assert_eq!(
    min.eval_with(&scope, EvalPolicy::PG, 0),
    Err(Error::Overflow)
  );
}

#[test]
fn oracle_empty_string_behaves_like_null() {
  let scope = VarScope::new();
  let policy = EvalPolicy {
    div_by_zero_null: false,
    overflow_saturate: false,
    empty_str_is_null: true,
  };
  let empty = text("");
  assert_eq!(
    RoutineExpr::IsNull {
      expr: Box::new(empty.clone()),
      negated: false
    }
    .eval_with(&scope, policy, 0),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    RoutineExpr::IsTruth {
      expr: Box::new(empty.clone()),
      expected: TruthValue::Unknown,
      negated: false
    }
    .eval_with(&scope, policy, 0),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    RoutineExpr::Concat {
      left: Box::new(empty.clone()),
      right: Box::new(text("x"))
    }
    .eval_with(&scope, policy, 0),
    Ok(OwnedDatum::Null)
  );
  assert_eq!(
    compare(CompareOp::Eq, empty.clone(), empty.clone()).eval_with(&scope, policy, 0),
    Ok(OwnedDatum::Null)
  );
  let and = RoutineExpr::Logical {
    op: LogicalOp::And,
    left: Box::new(empty),
    right: Box::new(RoutineExpr::Constant(OwnedDatum::Bool(false))),
  };
  assert_eq!(
    and.eval_with(&scope, policy, 0),
    Ok(OwnedDatum::Bool(false))
  );
}

#[test]
fn float4_operand_widens_before_comparison() {
  let scope = VarScope::new();
  let narrow = RoutineExpr::Constant(OwnedDatum::Float4(0.1));
  let wide = RoutineExpr::Constant(OwnedDatum::Float8(f64::from(0.1f32)));
  assert_eq!(
    compare(CompareOp::Eq, narrow.clone(), wide).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    compare(
      CompareOp::Lt,
      narrow,
      RoutineExpr::Constant(OwnedDatum::Float8(1.5))
    )
    .eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    compare(
      CompareOp::Eq,
      RoutineExpr::Constant(OwnedDatum::Float4(1.0)),
      RoutineExpr::Constant(OwnedDatum::Numeric(SqlDecimal::from(1i128)))
    )
    .eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
}

#[test]
fn float4_arithmetic_keeps_its_width_and_promotes_numeric() {
  let scope = VarScope::new();
  assert_eq!(
    arith(
      ArithOp::Add,
      RoutineExpr::Constant(OwnedDatum::Float4(1.0)),
      RoutineExpr::Constant(OwnedDatum::Float4(2.0))
    )
    .eval(&scope),
    Ok(OwnedDatum::Float4(3.0))
  );
  assert_eq!(
    arith(
      ArithOp::Add,
      RoutineExpr::Constant(OwnedDatum::Numeric(SqlDecimal::from(1i128))),
      RoutineExpr::Constant(OwnedDatum::Float8(2.0))
    )
    .eval(&scope),
    Ok(OwnedDatum::Float8(3.0))
  );
}

#[test]
fn timetz_comparison_uses_the_utc_instant() {
  let scope = VarScope::new();
  assert_eq!(
    compare(
      CompareOp::Lt,
      RoutineExpr::Constant(OwnedDatum::TimeTz(0, 3_600)),
      RoutineExpr::Constant(OwnedDatum::TimeTz(0, 0))
    )
    .eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
}

#[test]
fn inet_comparison_uses_postgres_network_order() {
  let scope = VarScope::new();
  let lower = RoutineExpr::Constant(OwnedDatum::Inet("10.0.0.1/8".parse().unwrap()));
  let upper = RoutineExpr::Constant(OwnedDatum::Inet("10.0.0.0/32".parse().unwrap()));
  assert_eq!(
    compare(CompareOp::Lt, lower.clone(), upper.clone()).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    compare(CompareOp::Gt, lower, upper).eval(&scope),
    Ok(OwnedDatum::Bool(false))
  );
}

#[test]
fn interval_jsonb_and_array_value_compare() {
  let scope = VarScope::new();
  let month = RoutineExpr::Constant(OwnedDatum::Interval(SqlInterval {
    month: 1,
    day: 0,
    micro: 0,
  }));
  let days = RoutineExpr::Constant(OwnedDatum::Interval(SqlInterval {
    month: 0,
    day: 30,
    micro: 0,
  }));
  assert_eq!(
    compare(CompareOp::Eq, month, days).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );

  let jsonb = |raw: &str| {
    RoutineExpr::Constant(OwnedDatum::Jsonb(
      JsonbDoc::from_json_str(raw).expect("valid jsonb document"),
    ))
  };
  assert_eq!(
    compare(CompareOp::Lt, jsonb("1"), jsonb("2")).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );

  let array = |item_li: &[i32]| {
    RoutineExpr::Constant(OwnedDatum::Array(
      SqlArray::from_i32_slice(item_li).expect("valid int4 array"),
    ))
  };
  assert_eq!(
    compare(CompareOp::Lt, array(&[1, 2]), array(&[1, 3])).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    compare(CompareOp::Eq, array(&[1, 2]), array(&[1, 2])).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
}

#[test]
fn macaddr_bit_and_fts_value_compare() {
  let scope = VarScope::new();
  let mac_lo = RoutineExpr::Constant(OwnedDatum::MacAddr([0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]));
  let mac_hi = RoutineExpr::Constant(OwnedDatum::MacAddr([0x08, 0x00, 0x2b, 0x01, 0x02, 0x04]));
  assert_eq!(
    compare(CompareOp::Lt, mac_lo.clone(), mac_hi.clone()).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    compare(CompareOp::Eq, mac_lo.clone(), mac_lo.clone()).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );

  let mac8_lo = RoutineExpr::Constant(OwnedDatum::MacAddr8([
    0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03,
  ]));
  let mac8_hi = RoutineExpr::Constant(OwnedDatum::MacAddr8([
    0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x04,
  ]));
  assert_eq!(
    compare(CompareOp::Lt, mac8_lo, mac8_hi).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    compare(CompareOp::Eq, mac_lo, mac_hi).eval(&scope),
    Ok(OwnedDatum::Bool(false))
  );

  let bit_short = RoutineExpr::Constant(OwnedDatum::Bit(
    OwnedBit::from_bits(3, &[0b1010_0000]).expect("valid bit string"),
  ));
  let bit_long = RoutineExpr::Constant(OwnedDatum::Bit(
    OwnedBit::from_bits(4, &[0b1010_0000]).expect("valid bit string"),
  ));
  assert_eq!(
    compare(CompareOp::Lt, bit_short.clone(), bit_long).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    compare(CompareOp::Eq, bit_short.clone(), bit_short).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );

  let tsv_a = RoutineExpr::Constant(OwnedDatum::TsVector(
    OwnedTsVector::from_wire(vec![1, 3, b'a', b'n', b't', 0, b'A'].into_boxed_slice())
      .expect("valid tsvector"),
  ));
  let tsv_b = RoutineExpr::Constant(OwnedDatum::TsVector(
    OwnedTsVector::from_wire(vec![1, 3, b'b', b'e', b'e', 0, b'A'].into_boxed_slice())
      .expect("valid tsvector"),
  ));
  assert_eq!(
    compare(CompareOp::Lt, tsv_a.clone(), tsv_b).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );

  let tsq_a = RoutineExpr::Constant(OwnedDatum::TsQuery(
    OwnedTsQuery::from_wire(vec![0x01, 3, b'a', b'n', b't'].into_boxed_slice())
      .expect("valid tsquery"),
  ));
  let tsq_b = RoutineExpr::Constant(OwnedDatum::TsQuery(
    OwnedTsQuery::from_wire(vec![0x01, 3, b'b', b'e', b'e'].into_boxed_slice())
      .expect("valid tsquery"),
  ));
  assert_eq!(
    compare(CompareOp::Lt, tsq_a, tsq_b.clone()).eval(&scope),
    Ok(OwnedDatum::Bool(true))
  );
  assert_eq!(
    compare(CompareOp::Eq, tsv_a, tsq_b).eval(&scope),
    Err(Error::TypeMismatch)
  );
}
