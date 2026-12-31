//! Attach validation and detached-bound reuse in the partition directory.

use anydb_partition::ValueKind;
mod support;

use core::{future::Future, pin::Pin};
use std::error::Error as StdError;

use anydb_base::{ColId, TimeoutBudget};
use anydb_partition::{
  BoundValue, Error as PartError, PartBound, PartValue, Partition, PartitionDirectory,
  PartitionMeta, PartitionScheme, PartitionState, PartitionStrategy, Result as PartResult,
  SchemeCfg, drop_partition,
};
use hio::MockRuntime;
use support::MemHost;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

// Type-erase runtime futures so `block_on` coroutines stay shallow under default recursion limits.
fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

fn block_on<T>(fut: Pin<Box<dyn Future<Output = PartResult<T>> + '_>>) -> PartResult<T> {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(fut)
}

fn val(value: i64) -> PartValue {
  PartValue::Int(value)
}

fn bound(value: i64) -> BoundValue {
  BoundValue::Value(val(value))
}

fn range_part(name: &str, table_id: u64, phys: i64, lower: i64, upper: i64) -> Partition {
  Partition::new(
    PartitionMeta::new(name, table_id, phys),
    PartBound::Range {
      lower: vec![bound(lower)],
      upper: vec![bound(upper)],
    },
  )
}

fn default_part(name: &str, table_id: u64, phys: i64) -> Partition {
  Partition::new(PartitionMeta::new(name, table_id, phys), PartBound::Default)
}

fn nested_part(
  name: &str,
  table_id: u64,
  phys: i64,
  leaf_name: &str,
  leaf_table_id: u64,
  leaf_phys: i64,
) -> PartResult<Partition> {
  let sub = PartitionScheme::new(
    SchemeCfg::new("sub", 2, 2, vec![ColId::new(1)], PartitionStrategy::List)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![Partition::new(
      PartitionMeta::new(leaf_name, leaf_table_id, leaf_phys),
      PartBound::List {
        value_li: vec![vec![val(1)]],
      },
    )],
  )?;
  Ok(
    Partition::new(
      PartitionMeta::new(name, table_id, phys),
      PartBound::Range {
        lower: vec![bound(50)],
        upper: vec![bound(60)],
      },
    )
    .with_sub(sub),
  )
}

fn range_scheme(part_li: Vec<Partition>, with_default: bool) -> PartResult<PartitionScheme> {
  let mut part_li = part_li;
  if with_default {
    part_li.push(default_part("d", 99, 9_999));
  }
  PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    part_li,
  )
}

fn list_scheme(part_li: Vec<Partition>, with_default: bool) -> PartResult<PartitionScheme> {
  let mut part_li = part_li;
  if with_default {
    part_li.push(default_part("d", 99, 9_999));
  }
  PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::List)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    part_li,
  )
}

#[test]
fn detaching_and_reattaching_the_same_bound_clears_stale_indexes() -> TestResult {
  let mut dir =
    PartitionDirectory::new(range_scheme(vec![range_part("p1", 11, 101, 1, 10)], true)?);
  let mut host = MemHost::new();
  block_on(box_fut(drop_partition(
    &mut host,
    &mut dir,
    &[0],
    TimeoutBudget::empty(),
  )))?;
  assert_eq!(
    dir.route(&[vec![val(5)]])?.phys_table_id,
    9_999,
    "the detached range falls back to the default"
  );
  dir.validate_attach(&[], &range_part("p1", 11, 121, 1, 10))?;
  block_on(box_fut(dir.attach(
    &mut host,
    &[],
    range_part("p1", 11, 121, 1, 10),
    TimeoutBudget::empty(),
  )))?;
  assert_eq!(dir.route(&[vec![val(5)]])?.phys_table_id, 121);

  block_on(box_fut(drop_partition(
    &mut host,
    &mut dir,
    &[1],
    TimeoutBudget::empty(),
  )))?;
  dir.validate_attach(&[], &default_part("d2", 100, 7_777))?;
  block_on(box_fut(dir.create_default(
    &mut host,
    &[],
    default_part("d2", 100, 7_777),
    TimeoutBudget::empty(),
  )))?;
  assert_eq!(dir.route(&[vec![val(50)]])?.phys_table_id, 7_777);
  Ok(())
}

#[test]
fn drop_partition_advances_the_scheme_epoch() -> TestResult {
  let mut dir =
    PartitionDirectory::new(range_scheme(vec![range_part("p1", 11, 101, 1, 10)], true)?);
  let before = dir.scheme(&[]).ok_or("missing root scheme")?.schema_epoch;
  let mut host = MemHost::new();
  block_on(box_fut(drop_partition(
    &mut host,
    &mut dir,
    &[0],
    TimeoutBudget::empty(),
  )))?;
  let after = dir.scheme(&[]).ok_or("missing root scheme")?.schema_epoch;
  assert_eq!(
    after,
    before + 1,
    "the local epoch advances with the commit"
  );
  let log = host.catalog_log.borrow();
  let (epoch, expected, bound) = log.last().ok_or("missing catalog transition")?;
  assert_eq!(*epoch, before + 1);
  assert_eq!(*expected, before);
  assert_eq!(after, *epoch, "the directory mirrors the committed epoch");
  assert!(
    bound.is_some(),
    "the dropped bound is published with the transition"
  );
  Ok(())
}

#[test]
fn attach_validation_rejects_invalid_candidates_before_commit() -> TestResult {
  let dir = PartitionDirectory::new(range_scheme(vec![range_part("p1", 11, 101, 1, 10)], false)?);
  let mut pending = range_part("p9", 19, 109, 50, 60);
  pending.meta.state = PartitionState::PendingDetach { fence_ts: 1 };
  assert!(matches!(
    dir.validate_attach(&[], &pending),
    Err(PartError::NotAttached(_))
  ));

  let duplicate_list = Partition::new(
    PartitionMeta::new("dup", 20, 200),
    PartBound::List {
      value_li: vec![vec![val(7)], vec![val(7)]],
    },
  );
  let list_dir = PartitionDirectory::new(list_scheme(vec![], false)?);
  assert!(matches!(
    list_dir.validate_attach(&[], &duplicate_list),
    Err(PartError::InvalidBound(_))
  ));

  let detached_child = PartitionScheme::new(
    SchemeCfg::new("sub", 2, 2, vec![ColId::new(1)], PartitionStrategy::List)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![Partition::new(
      PartitionMeta {
        state: PartitionState::Detached,
        ..PartitionMeta::new("child", 21, 201)
      },
      PartBound::List {
        value_li: vec![vec![val(1)]],
      },
    )],
  )?;
  let nested = Partition::new(
    PartitionMeta::new("nested", 20, 200),
    PartBound::Range {
      lower: vec![bound(50)],
      upper: vec![bound(60)],
    },
  )
  .with_sub(detached_child);
  assert!(matches!(
    dir.validate_attach(&[], &nested),
    Err(PartError::NotAttached(_))
  ));

  let empty_sub = PartitionScheme::new(
    SchemeCfg::new("sub", 2, 2, vec![ColId::new(1)], PartitionStrategy::List)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    Vec::new(),
  )?;
  let nested = Partition::new(
    PartitionMeta::new("nested", 20, 200),
    PartBound::Range {
      lower: vec![bound(50)],
      upper: vec![bound(60)],
    },
  )
  .with_sub(empty_sub);
  assert!(matches!(
    dir.validate_attach(&[], &nested),
    Err(PartError::InvalidBound(_))
  ));
  Ok(())
}

#[test]
fn scheme_construction_rejects_invalid_bounds() -> TestResult {
  let null_lower = Partition::new(
    PartitionMeta::new("null_low", 11, 101),
    PartBound::Range {
      lower: vec![BoundValue::Value(PartValue::Null)],
      upper: vec![bound(10)],
    },
  );
  assert!(matches!(
    range_scheme(vec![null_lower.clone()], false),
    Err(PartError::InvalidBound(_))
  ));
  let empty = range_scheme(vec![], false)?;
  let dir = PartitionDirectory::new(empty);
  assert!(matches!(
    dir.validate_attach(&[], &null_lower),
    Err(PartError::InvalidBound(_))
  ));

  let null_upper = Partition::new(
    PartitionMeta::new("null_high", 12, 102),
    PartBound::Range {
      lower: vec![bound(10)],
      upper: vec![BoundValue::Value(PartValue::Null)],
    },
  );
  assert!(matches!(
    range_scheme(vec![null_upper], false),
    Err(PartError::InvalidBound(_))
  ));

  assert!(matches!(
    range_scheme(vec![range_part("degenerate", 13, 103, 10, 10)], false),
    Err(PartError::InvalidBound(_))
  ));
  assert!(matches!(
    range_scheme(
      vec![
        range_part("same", 14, 104, 1, 10),
        range_part("same", 15, 105, 10, 20),
      ],
      false,
    ),
    Err(PartError::DuplicatePartition(_))
  ));
  Ok(())
}

#[test]
fn reattaching_a_destroyed_nested_leaf_is_rejected() -> TestResult {
  let mut dir = PartitionDirectory::new(range_scheme(
    vec![nested_part("nested", 20, 200, "c1", 21, 201)?],
    false,
  )?);
  let mut host = MemHost::new();
  block_on(box_fut(drop_partition(
    &mut host,
    &mut dir,
    &[0],
    TimeoutBudget::empty(),
  )))?;

  // The replacement top-level table is fresh, but its nested leaf reuses a
  // physical table already queued for GC, so the directory must reject it.
  let candidate = nested_part("fresh", 30, 300, "fresh_c1", 31, 201)?;
  assert!(matches!(
    dir.validate_attach(&[], &candidate),
    Err(PartError::PhysTableDestroyed(201))
  ));
  // A directory rebuilt from the durable scheme metadata must reject the same
  // retired leaf without any volatile side state.
  let restored = PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    dir.root().part_li().to_vec(),
  )?;
  let rebuilt = PartitionDirectory::new(restored);
  assert!(matches!(
    rebuilt.validate_attach(&[], &candidate),
    Err(PartError::PhysTableDestroyed(201))
  ));
  assert!(matches!(
    block_on(box_fut(dir.attach(
      &mut host,
      &[],
      candidate,
      TimeoutBudget::empty(),
    ))),
    Err(PartError::PhysTableDestroyed(201))
  ));
  Ok(())
}
