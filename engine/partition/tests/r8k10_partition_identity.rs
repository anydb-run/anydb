//! Local partition index identity and scope validation (`r8k10`).
//!
//! A local partition index lives in each leaf physical table, so the index
//! prefix already separates partitions even when two rows share a value and a
//! row handle. There is no value-resident partition frame to guess or rebind.

use std::error::Error as StdError;

use anydb_base::{ColId, IndexId, OrgId, OwnedDatum, PhysExtent};
use anydb_index::{Handle, IndexSpec, Row, ScalarValue};
use anydb_partition::{
  BoundValue, Error, IndexScope, PartBound, PartValue, Partition, PartitionDirectory,
  PartitionMeta, PartitionScheme, PartitionStrategy, Result as PartResult, SchemeCfg, ValueKind,
};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn range_part(name: &str, table_id: u64, phys: i64, lower: i64, upper: i64) -> Partition {
  Partition::new(
    PartitionMeta::new(name, table_id, phys),
    PartBound::Range {
      lower: vec![BoundValue::Value(PartValue::Int(lower))],
      upper: vec![BoundValue::Value(PartValue::Int(upper))],
    },
  )
}

fn range_scheme(part_li: Vec<Partition>) -> PartResult<PartitionScheme> {
  PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    part_li,
  )
}

fn directory() -> PartResult<PartitionDirectory> {
  Ok(PartitionDirectory::new(range_scheme(vec![
    range_part("p1", 11, 1101, 1, 10),
    range_part("p2", 12, 1102, 10, 20),
  ])?))
}

#[test]
fn r8k10_local_partitions_keep_same_value_and_handle_distinct() -> TestResult {
  let dir = directory()?;
  let row = Row::new()
    .with_field(ColId::new(2), OwnedDatum::Int8(5))
    .with_field(ColId::new(3), OwnedDatum::Text("payload".into()));
  let make_spec = |phys_table_id| {
    IndexSpec::new(
      OrgId::new(1),
      phys_table_id,
      None,
      IndexId::new(4),
      vec![ColId::new(2)],
    )
    .with_include(vec![ColId::new(3)])
  };
  let first = make_spec(1101);
  let second = make_spec(1102);
  let handle = Handle::Int(5);
  let first_entry = first.entry(&row, &handle)?.ok_or("missing first entry")?;
  let second_entry = second.entry(&row, &handle)?.ok_or("missing second entry")?;

  assert_ne!(first_entry.key, second_entry.key);
  assert_eq!(
    first_entry.key,
    first.key_of(&row, &handle)?.ok_or("missing key")?
  );
  assert_eq!(
    second_entry.key,
    second.key_of(&row, &handle)?.ok_or("missing key")?
  );
  let decoded = first.decode(&first_entry)?;
  assert_eq!(decoded.key_li, vec![ScalarValue::Int(5)]);
  assert_eq!(decoded.handle, handle);
  assert_eq!(
    decoded.include_li,
    vec![ScalarValue::Raw(b"payload".to_vec())]
  );
  assert_eq!(second.decode(&second_entry)?.handle, handle);

  // Both leaves remain addressable through the directory tree.
  let routed = dir.route(&[vec![PartValue::Int(5)]])?;
  assert_eq!(routed.phys_table_id, 1101);
  let routed = dir.route(&[vec![PartValue::Int(15)]])?;
  assert_eq!(routed.phys_table_id, 1102);
  Ok(())
}

#[test]
fn r8k10_index_scope_checks_leaf_and_table_wide_rules() -> TestResult {
  let dir = directory()?;
  let key_col_li = vec![ColId::new(2)];
  dir.validate_index(&[0], 9, &key_col_li, IndexScope::Leaf)?;
  let err = dir
    .validate_index(&[0], 9, &key_col_li, IndexScope::Table)
    .expect_err("a table-wide unique index must cover the partition key");
  assert!(matches!(err, Error::PartitionKeyNotInUnique(9)));
  dir.validate_index(&[0], 9, &[ColId::new(1), ColId::new(2)], IndexScope::Table)?;
  Ok(())
}

#[test]
fn r8k10_physical_extent_rejects_duplicate_or_foreign_leaf() -> TestResult {
  let dir = directory()?;
  dir.check_phys_extent(PhysExtent::new(1100, 1200)?)?;
  let err = dir
    .check_phys_extent(PhysExtent::new(1102, 1200)?)
    .expect_err("leaf outside the extent");
  assert!(matches!(err, Error::PhysOutsideExtent(1101)));

  let duplicate = PartitionDirectory::new(range_scheme(vec![
    range_part("p1", 11, 1150, 1, 10),
    range_part("p2", 12, 1150, 10, 20),
  ])?);
  let err = duplicate
    .check_phys_extent(PhysExtent::new(1100, 1200)?)
    .expect_err("duplicate leaf physical table");
  assert!(matches!(err, Error::DuplicatePhysTable(1150)));
  Ok(())
}
