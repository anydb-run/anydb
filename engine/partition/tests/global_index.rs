//! Global index declaration, partition-id routing and drop cleanup.

use std::error::Error as StdError;

use anydb_base::{ColId, IndexId, OrgId, OwnedDatum, PhysExtent};
use anydb_index::{
  GLOBAL_INDEX_VALUE_FRAME_LEN, GLOBAL_INDEX_VALUE_VERSION as INDEX_GLOBAL_INDEX_VALUE_VERSION,
  Handle, IndexEntry, IndexSpec, PARTITION_ID_FLAG as INDEX_PARTITION_ID_FLAG, Row as IndexRow,
  ScalarValue, decode_global_index_value, encode_global_index_value,
};
use anydb_partition::{
  BoundValue, Error, GLOBAL_INDEX_VALUE_LEN, GLOBAL_INDEX_VALUE_VERSION, IndexScope,
  PARTITION_ID_FLAG, PartBound, PartValue, Partition, PartitionDirectory, PartitionMeta,
  PartitionScheme, PartitionStrategy, Result as PartResult, SchemeCfg, ValueKind,
  decode_partition_id, encode_partition_id, rebind_partition_id,
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

// The two crates share one wire frame; a change on either side must fail to
// build instead of only failing the runtime agreement test below.
const _: () = assert!(GLOBAL_INDEX_VALUE_LEN == GLOBAL_INDEX_VALUE_FRAME_LEN);
const _: () = assert!(GLOBAL_INDEX_VALUE_VERSION == INDEX_GLOBAL_INDEX_VALUE_VERSION);
const _: () = assert!(PARTITION_ID_FLAG == INDEX_PARTITION_ID_FLAG);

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
fn global_index_accepts_any_unique_column() -> TestResult {
  let dir = directory()?;
  let key_col_li = vec![ColId::new(2)];
  dir.validate_index(&[0], 9, &key_col_li, IndexScope::Global)?;
  dir.validate_index(&[0], 9, &key_col_li, IndexScope::Leaf)?;
  let err = dir
    .validate_index(&[0], 9, &key_col_li, IndexScope::Table)
    .expect_err("a table-wide unique index must cover the partition key");
  assert!(matches!(err, Error::PartitionKeyNotInUnique(9)));
  Ok(())
}

#[test]
fn partition_id_frame_routes_one_probe_to_leaf() -> TestResult {
  let dir = directory()?;
  let value = dir.global_index_value(&[1])?;
  assert_eq!(value[0], GLOBAL_INDEX_VALUE_VERSION);
  assert_eq!(value[1], PARTITION_ID_FLAG);
  assert_eq!(decode_partition_id(&value)?, 1102);
  assert_eq!(value, encode_partition_id(1102));
  let routed = dir.route_global_index(&value)?;
  assert_eq!(routed.path, vec![1]);
  assert_eq!(routed.phys_table_id, 1102);
  assert_eq!(routed.name.as_str(), "p2");
  assert_eq!(dir.phys_path(1101), Some(vec![0]));

  let err = dir
    .route_global_index(b"not-an-index-value")
    .expect_err("malformed global index value");
  assert!(matches!(err, Error::MalformedGlobalIndexValue(_)));
  let missing = encode_partition_id(777);
  let err = dir
    .route_global_index(&missing)
    .expect_err("partition id without a leaf");
  assert!(matches!(err, Error::GlobalIndexTargetMissing(777)));
  Ok(())
}

#[test]
fn drop_partition_cleanup_targets_only_retired_leaves() -> TestResult {
  let dir = directory()?;
  let cleanup = dir.global_index_cleanup(&[0])?;
  assert_eq!(cleanup.index_phys_table_id, 1);
  assert!(cleanup.targets_dropped(&dir.global_index_value(&[0])?)?);
  assert!(!cleanup.targets_dropped(&dir.global_index_value(&[1])?)?);
  Ok(())
}

#[test]
fn drop_partition_cleanup_covers_a_nested_subtree() -> TestResult {
  let sub = PartitionScheme::new(
    SchemeCfg::new(
      "p1_sub",
      11,
      201,
      vec![ColId::new(1)],
      PartitionStrategy::Range,
    )
    .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![
      range_part("p1a", 111, 201, 1, 5),
      range_part("p1b", 112, 202, 5, 10),
    ],
  )?;
  let p1 = Partition::new(
    PartitionMeta::new("p1", 11, 200),
    PartBound::Range {
      lower: vec![BoundValue::Value(PartValue::Int(1))],
      upper: vec![BoundValue::Value(PartValue::Int(10))],
    },
  )
  .with_sub(sub);
  let dir = PartitionDirectory::new(PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![p1, range_part("p2", 12, 102, 10, 20)],
  )?);
  let cleanup = dir.global_index_cleanup(&[0])?;
  assert_eq!(cleanup.drop_phys_li, vec![201, 202]);
  assert_eq!(dir.leaf_phys_li(), vec![201, 202, 102]);
  let routed = dir.route_global_index(&dir.global_index_value(&[0, 1])?)?;
  assert_eq!(routed.path, vec![0, 1]);
  Ok(())
}

#[test]
fn phys_extent_rejects_duplicate_or_foreign_leaf() -> TestResult {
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

#[test]
fn index_codec_agrees_with_the_partition_frame() -> TestResult {
  let dir = directory()?;
  let spec = IndexSpec::new(
    OrgId::new(1),
    1024,
    None,
    IndexId::new(9),
    vec![ColId::new(2)],
  )
  .with_include(vec![ColId::new(3)])
  .with_global_partition(true);
  let row = IndexRow::new()
    .with_field(ColId::new(2), OwnedDatum::Int8(7))
    .with_field(ColId::new(3), OwnedDatum::Text("payload".into()));

  // The partition directory and the index codec write the very same frame.
  let routed = dir.global_index_value(&[1])?;
  assert_eq!(routed, encode_global_index_value(1102, &[]));
  assert_eq!(GLOBAL_INDEX_VALUE_LEN, GLOBAL_INDEX_VALUE_FRAME_LEN);
  assert_eq!(GLOBAL_INDEX_VALUE_VERSION, INDEX_GLOBAL_INDEX_VALUE_VERSION);
  assert_eq!(PARTITION_ID_FLAG, INDEX_PARTITION_ID_FLAG);

  let entry = spec
    .entry_for_partition(&row, &Handle::Int(7), 1102)?
    .ok_or("missing global index entry")?;
  assert_eq!(decode_partition_id(&entry.value)?, 1102);
  assert_eq!(dir.route_global_index(&entry.value)?.path, vec![1]);
  let decoded = spec.decode(&entry)?;
  assert_eq!(decoded.partition_phys_table_id, Some(1102));
  assert_eq!(decoded.key_li, vec![ScalarValue::Int(7)]);
  assert_eq!(
    decoded.include_li,
    vec![ScalarValue::Raw(b"payload".to_vec())]
  );

  // Rebinding a moved row keeps the trailing INCLUDE payload readable.
  let moved = IndexEntry {
    key: entry.key.clone(),
    value: rebind_partition_id(&entry.value, 1101)?,
  };
  assert_eq!(decode_partition_id(&moved.value)?, 1101);
  assert_eq!(spec.decode(&moved)?.partition_phys_table_id, Some(1101));
  assert_eq!(dir.route_global_index(&moved.value)?.path, vec![0]);
  assert_eq!(
    decode_global_index_value(&moved.value)?.payload,
    decode_global_index_value(&entry.value)?.payload
  );
  Ok(())
}

#[test]
fn malformed_partition_frame_maps_to_malformed_global_index_value() -> TestResult {
  let dir = directory()?;
  let cleanup = dir.global_index_cleanup(&[0])?;
  for value in [b"".as_slice(), &[1], &[1, 125], &[1, 126, 0], &[2, 126]] {
    let err = decode_partition_id(value).expect_err("malformed frame must fail");
    assert!(matches!(err, Error::MalformedGlobalIndexValue(_)));
    let err = rebind_partition_id(value, 1).expect_err("malformed frame must fail");
    assert!(matches!(err, Error::MalformedGlobalIndexValue(_)));
    let err = cleanup
      .targets_dropped(value)
      .expect_err("malformed frame must fail");
    assert!(matches!(err, Error::MalformedGlobalIndexValue(_)));
  }
  Ok(())
}
