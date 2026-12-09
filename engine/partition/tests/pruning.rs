//! Range and list pruning under NULL keys, endpoint inclusivity and bounds.

use std::error::Error as StdError;

use anydb_base::ColId;
use anydb_partition::{
  BoundValue, NullRoute, PartBound, PartPred, PartValue, Partition, PartitionDirectory,
  PartitionMeta, PartitionScheme, PartitionStrategy, Result as PartResult, SchemeCfg,
};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn val(value: i64) -> PartValue {
  PartValue::Int(value)
}

fn bound(value: i64) -> BoundValue {
  BoundValue::Value(val(value))
}

fn default_part(name: &str, table_id: u64, phys: i64) -> Partition {
  Partition::new(PartitionMeta::new(name, table_id, phys), PartBound::Default)
}

fn list_scheme(part_li: Vec<Partition>, with_default: bool) -> PartResult<PartitionScheme> {
  let mut part_li = part_li;
  if with_default {
    part_li.push(default_part("d", 99, 9_999));
  }
  PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::List)
      .with_key_kind_li(vec![anydb_partition::ValueKind::Int; 1]),
    part_li,
  )
}

#[test]
fn multi_column_range_null_never_enters_a_maxvalue_bound() -> TestResult {
  let scheme = PartitionScheme::new(
    SchemeCfg::new(
      "root",
      1,
      1,
      vec![ColId::new(1), ColId::new(2)],
      PartitionStrategy::Range,
    )
    .with_key_kind_li(vec![anydb_partition::ValueKind::Int; 2]),
    vec![
      Partition::new(
        PartitionMeta::new("p1", 11, 101),
        PartBound::Range {
          lower: vec![bound(0), BoundValue::Min],
          upper: vec![bound(10), BoundValue::Max],
        },
      ),
      default_part("d", 99, 9_999),
    ],
  )?;
  let dir = PartitionDirectory::new(scheme);
  assert_eq!(
    dir.route(&[vec![val(5), PartValue::Null]])?.phys_table_id,
    9_999,
    "any NULL component routes to the default partition"
  );
  assert_eq!(
    dir.route(&[vec![PartValue::Null, val(3)]])?.phys_table_id,
    9_999
  );
  assert_eq!(dir.route(&[vec![val(5), val(3)]])?.phys_table_id, 101);
  Ok(())
}

#[test]
fn null_route_places_nulls_inside_sentinel_ranges() -> TestResult {
  let build = |route| {
    PartitionScheme::new(
      SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
        .with_key_kind_li(vec![anydb_partition::ValueKind::Int; 1])
        .with_null_route(route),
      vec![
        Partition::new(
          PartitionMeta::new("low", 11, 101),
          PartBound::Range {
            lower: vec![BoundValue::Min],
            upper: vec![bound(10)],
          },
        ),
        Partition::new(
          PartitionMeta::new("high", 12, 102),
          PartBound::Range {
            lower: vec![bound(10)],
            upper: vec![BoundValue::Max],
          },
        ),
        default_part("d", 99, 9_999),
      ],
    )
  };
  let lowest = PartitionDirectory::new(build(NullRoute::Lowest)?);
  assert_eq!(lowest.route(&[vec![PartValue::Null]])?.phys_table_id, 101);
  assert_eq!(lowest.route(&[vec![val(15)]])?.phys_table_id, 102);
  let highest = PartitionDirectory::new(build(NullRoute::Highest)?);
  assert_eq!(highest.route(&[vec![PartValue::Null]])?.phys_table_id, 102);
  assert_eq!(highest.route(&[vec![val(5)]])?.phys_table_id, 101);
  let default = PartitionDirectory::new(build(NullRoute::Default)?);
  assert_eq!(
    default.route(&[vec![PartValue::Null]])?.phys_table_id,
    9_999
  );
  Ok(())
}

#[test]
fn maxvalue_upper_covers_the_query_without_scanning_default() -> TestResult {
  let scheme = PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![anydb_partition::ValueKind::Int; 1]),
    vec![
      Partition::new(
        PartitionMeta::new("all", 11, 101),
        PartBound::Range {
          lower: vec![bound(0)],
          upper: vec![BoundValue::Max],
        },
      ),
      default_part("d", 99, 9_999),
    ],
  )?;
  let dir = PartitionDirectory::new(scheme);
  let pred = |upper_inclusive| PartPred::Range {
    lower: vec![bound(0)],
    upper: vec![BoundValue::Max],
    lower_inclusive: true,
    upper_inclusive,
  };
  for upper_inclusive in [true, false] {
    let pruned = dir.prune(&[pred(upper_inclusive)])?;
    assert_eq!(
      pruned.len(),
      1,
      "an all-MAXVALUE upper already covers the whole query"
    );
    assert_eq!(pruned[0].phys_table_id, 101);
  }
  Ok(())
}

#[test]
fn point_list_pruning_deduplicates_captured_partitions() -> TestResult {
  let list_value = |name: &str, table_id: u64, phys: i64, value: PartValue| {
    Partition::new(
      PartitionMeta::new(name, table_id, phys),
      PartBound::List {
        value_li: vec![vec![value]],
      },
    )
  };
  let dir = PartitionDirectory::new(list_scheme(
    vec![
      list_value("p1", 11, 101, val(1)),
      list_value("p2", 12, 102, val(2)),
    ],
    false,
  )?);
  let key_li = vec![
    vec![val(1)],
    vec![val(1)],
    vec![val(2)],
    vec![val(2)],
    vec![val(1)],
  ];
  let phys_li: Vec<i64> = dir
    .prune(&[PartPred::PointList(key_li)])?
    .iter()
    .map(|part| part.phys_table_id)
    .collect();
  assert_eq!(
    phys_li,
    vec![101, 102],
    "duplicate IN keys select each partition once"
  );
  Ok(())
}

#[test]
fn list_pruning_honors_endpoint_inclusivity_and_skips_null() -> TestResult {
  let list_value = |name: &str, table_id: u64, phys: i64, value: PartValue| {
    Partition::new(
      PartitionMeta::new(name, table_id, phys),
      PartBound::List {
        value_li: vec![vec![value]],
      },
    )
  };
  let dir = PartitionDirectory::new(list_scheme(
    vec![
      list_value("p1", 11, 101, val(1)),
      list_value("p2", 12, 102, val(2)),
      list_value("p3", 13, 103, val(3)),
      list_value("pn", 14, 104, PartValue::Null),
    ],
    true,
  )?);
  let query = |lower: BoundValue, upper: BoundValue, li: bool, ui: bool| PartPred::Range {
    lower: vec![lower],
    upper: vec![upper],
    lower_inclusive: li,
    upper_inclusive: ui,
  };
  let phys = |pred: PartPred| -> TestResult<Vec<i64>> {
    let mut out: Vec<i64> = dir
      .prune(&[pred])?
      .iter()
      .map(|part| part.phys_table_id)
      .collect();
    out.sort_unstable();
    Ok(out)
  };
  assert_eq!(
    phys(query(bound(2), bound(3), true, true))?,
    vec![102, 103, 9_999]
  );
  assert_eq!(
    phys(query(bound(2), bound(3), true, false))?,
    vec![102, 9_999]
  );
  assert_eq!(
    phys(query(bound(2), bound(3), false, true))?,
    vec![103, 9_999]
  );
  assert_eq!(phys(query(bound(2), bound(3), false, false))?, vec![9_999]);
  assert!(
    !phys(query(bound(1), BoundValue::Max, true, false))?.contains(&104),
    "a NULL tuple never matches a concrete lower bound"
  );
  Ok(())
}
