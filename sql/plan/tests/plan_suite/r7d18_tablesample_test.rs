//! `TABLESAMPLE` scan node preservation.

use anydb_base::{ColId, CompactI128, CompactU128, OwnedDatum, SqlDecimal, TableId, TierPolicy};
use anydb_expr::ExprNode;
use anydb_plan::{
  Error, ExprTy, PlanId, PlanIr, PlanNode, ScanNode, SystemColumn,
  ir::{ScanOrder, ScanOrderKey, TableSampleMethod, TableSamplePlan, sample_datum_f64},
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::{NullOrder, SortDir};

fn assert_sample_and_scan(
  plan: &PlanIr,
  scan_id: PlanId,
  expected_sample: &TableSamplePlan,
  expected_scan: &ScanNode,
) -> Result<(), Error> {
  let sample = plan
    .sample_of(scan_id)
    .ok_or(Error::Internal("missing sample plan"))?;
  assert_eq!(sample.method, expected_sample.method);
  assert_eq!(sample.rate, expected_sample.rate);
  assert_eq!(sample.repeatable, expected_sample.repeatable);
  let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
    return Err(Error::Internal("expected PlanNode::Scan"));
  };
  assert_eq!(scan.table_id, expected_scan.table_id);
  assert_eq!(scan.schema_sig, expected_scan.schema_sig);
  assert_eq!(scan.col_li, expected_scan.col_li);
  assert_eq!(scan.key_slot, expected_scan.key_slot);
  assert_eq!(scan.sys_col_li, expected_scan.sys_col_li);
  assert_eq!(scan.filter, expected_scan.filter);
  assert_eq!(scan.tier_policy, expected_scan.tier_policy);
  assert_eq!(scan.order_li, expected_scan.order_li);
  Ok(())
}

#[test]
fn tablesample_bernoulli_preserves_sample_and_scan_shape() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  for id in 1..=2 {
    plan.push_col_ref(ColId::new(id))?;
  }
  let filter = plan.push_expr(
    ExprNode::Bool(true),
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: false,
    },
  )?;
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 7,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: vec![SystemColumn::Ctid],
    filter: Some(filter),
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: vec![ScanOrder {
      key_li: vec![ScanOrderKey {
        col_id: ColId::new(1),
        dir: SortDir::Asc,
        null_order: NullOrder::Last,
        nullable: false,
      }],
    }],
  })))?;
  let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
    return Err(Error::Internal("expected PlanNode::Scan"));
  };
  let expected_scan = scan.as_ref().clone();
  let rate = plan.push_expr(
    ExprNode::Int4(50),
    ExprTy {
      sql_type: SqlType::Int4,
      nullable: false,
    },
  )?;
  let repeatable = plan.push_expr(
    ExprNode::Int4(17),
    ExprTy {
      sql_type: SqlType::Int4,
      nullable: false,
    },
  )?;
  let expected_sample = TableSamplePlan {
    method: TableSampleMethod::Bernoulli,
    rate: Some(rate),
    repeatable: Some(repeatable),
  };
  plan.push_sample(scan_id, expected_sample.clone());
  plan.root = scan_id;
  assert_eq!(plan.root, scan_id);
  assert_sample_and_scan(&plan, scan_id, &expected_sample, &expected_scan)
}

#[test]
fn tablesample_regions_preserves_sample_and_scan_shape() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  plan.push_col_ref(ColId::new(1))?;
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(2),
    schema_sig: 9,
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: vec![ScanOrder {
      key_li: vec![ScanOrderKey {
        col_id: ColId::new(1),
        dir: SortDir::Desc,
        null_order: NullOrder::First,
        nullable: true,
      }],
    }],
  })))?;
  let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
    return Err(Error::Internal("expected PlanNode::Scan"));
  };
  let expected_scan = scan.as_ref().clone();
  let expected_sample = TableSamplePlan {
    method: TableSampleMethod::Regions,
    rate: None,
    repeatable: None,
  };
  plan.push_sample(scan_id, expected_sample.clone());
  plan.root = scan_id;
  assert_eq!(plan.root, scan_id);
  assert_sample_and_scan(&plan, scan_id, &expected_sample, &expected_scan)
}

#[test]
fn sample_datum_f64_converts_all_numeric_widths_bit_exactly() {
  let case_li = [
    (OwnedDatum::Int1(i8::MIN), f64::from(i8::MIN)),
    (OwnedDatum::Int1(i8::MAX), f64::from(i8::MAX)),
    (OwnedDatum::Int2(i16::MIN), f64::from(i16::MIN)),
    (OwnedDatum::Int2(i16::MAX), f64::from(i16::MAX)),
    (OwnedDatum::Int4(i32::MIN), f64::from(i32::MIN)),
    (OwnedDatum::Int4(i32::MAX), f64::from(i32::MAX)),
    (OwnedDatum::Int8(i64::MIN), i64::MIN as f64),
    (OwnedDatum::Int8(i64::MAX), i64::MAX as f64),
    (OwnedDatum::Uint1(u8::MAX), f64::from(u8::MAX)),
    (OwnedDatum::Uint2(u16::MAX), f64::from(u16::MAX)),
    (OwnedDatum::Uint4(u32::MAX), f64::from(u32::MAX)),
    (OwnedDatum::Uint8(u64::MAX), u64::MAX as f64),
    (OwnedDatum::Uint1(0), 0.0),
    (OwnedDatum::Uint2(0), 0.0),
    (OwnedDatum::Uint4(0), 0.0),
    (OwnedDatum::Uint8(0), 0.0),
    (OwnedDatum::Float4(0.0), 0.0),
    (OwnedDatum::Float4(100.0), 100.0),
    (OwnedDatum::Float4(-1.0), -1.0),
    (OwnedDatum::Float4(f32::NAN), f64::NAN),
    (OwnedDatum::Float4(f32::INFINITY), f64::INFINITY),
    (OwnedDatum::Float4(f32::NEG_INFINITY), f64::NEG_INFINITY),
    (OwnedDatum::Float8(0.0), 0.0),
    (OwnedDatum::Float8(100.0), 100.0),
    (OwnedDatum::Float8(-1.0), -1.0),
    (OwnedDatum::Float8(200.0), 200.0),
    (OwnedDatum::Float8(f64::NAN), f64::NAN),
    (OwnedDatum::Float8(f64::INFINITY), f64::INFINITY),
    (OwnedDatum::Float8(f64::NEG_INFINITY), f64::NEG_INFINITY),
    (OwnedDatum::Numeric(SqlDecimal::small(0, 2)), 0.0),
    (OwnedDatum::Numeric(SqlDecimal::small(10_000, 2)), 100.0),
    (OwnedDatum::Numeric(SqlDecimal::small(-100, 2)), -1.0),
    (OwnedDatum::Numeric(SqlDecimal::NaN), f64::NAN),
    (OwnedDatum::Numeric(SqlDecimal::Infinity), f64::INFINITY),
    (
      OwnedDatum::Numeric(SqlDecimal::NegInfinity),
      f64::NEG_INFINITY,
    ),
    (OwnedDatum::Numeric(SqlDecimal::small(1, -39)), 1e39),
    (OwnedDatum::Numeric(SqlDecimal::small(5, 40)), 5e-40),
    (
      OwnedDatum::Numeric(SqlDecimal::small(i128::MAX, 0)),
      i128::MAX as f64,
    ),
  ];
  for (datum, expected) in case_li {
    let actual = sample_datum_f64(&datum).expect("numeric datum converts");
    assert_eq!(actual.to_bits(), expected.to_bits(), "{datum:?}");
  }
}

#[test]
fn sample_datum_f64_rejects_non_numeric_and_wide_datums() {
  let case_li = [
    OwnedDatum::Null,
    OwnedDatum::Bool(true),
    OwnedDatum::Text("50".into()),
    OwnedDatum::Date(0),
    OwnedDatum::Int128(CompactI128::new(100)),
    OwnedDatum::Uint128(CompactU128::new(100)),
  ];
  for datum in case_li {
    assert_eq!(sample_datum_f64(&datum), None, "{datum:?}");
  }
}
