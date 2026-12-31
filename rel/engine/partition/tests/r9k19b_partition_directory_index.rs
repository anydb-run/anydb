//! Ordered physical-table index integrity for the partition directory.

use core::{future::Future, pin::Pin};
use std::error::Error as StdError;

mod support;

use anydb_base::{ColId, TimeoutBudget};
use anydb_partition::{
  BoundValue, Error as PartError, PartBound, PartValue, Partition, PartitionDirectory,
  PartitionMeta, PartitionScheme, PartitionStrategy, Result as PartResult, SchemeCfg, ValueKind,
  begin_detach, drop_partition, poll_detach,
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

fn value(number: i64) -> PartValue {
  PartValue::Int(number)
}

fn bound(number: i64) -> BoundValue {
  BoundValue::Value(value(number))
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

fn range_scheme(part_li: Vec<Partition>) -> PartResult<PartitionScheme> {
  PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    part_li,
  )
}

#[test]
fn r9k19b_phys_index_tracks_all_leaf_paths_across_1000_leaves() -> TestResult {
  let part_li = (0..1000)
    .map(|idx| {
      let lower = i64::from(idx);
      range_part(
        &format!("p{idx}"),
        100 + idx as u64,
        10_000 + lower,
        lower,
        lower + 1,
      )
    })
    .collect();
  let dir = PartitionDirectory::new(range_scheme(part_li)?);
  dir.check_phys_index()?;

  let enumerated: Vec<(usize, i64)> = dir
    .root()
    .part_li()
    .iter()
    .enumerate()
    .map(|(idx, part)| (idx, part.meta.phys_table_id))
    .collect();
  assert_eq!(enumerated.len(), 1000);

  for (idx, phys) in enumerated {
    assert_eq!(dir.phys_path(phys), Some(vec![idx]));
  }
  Ok(())
}

#[test]
fn r9k19b_attach_and_detach_keep_physical_index_synchronized() -> TestResult {
  let mut dir = PartitionDirectory::new(range_scheme(vec![
    range_part("p1", 11, 4173, 1, 10),
    range_part("p2", 12, 4174, 10, 20),
  ])?);
  let mut host = MemHost::new();

  block_on(box_fut(dir.attach(
    &mut host,
    &[],
    range_part("p3", 13, 4175, 20, 30),
    TimeoutBudget::empty(),
  )))?;
  assert_eq!(dir.phys_path(4175), Some(vec![2]));
  dir.check_phys_index()?;

  let nested_sub = PartitionScheme::new(
    SchemeCfg::new(
      "sub",
      20,
      200,
      vec![ColId::new(1)],
      PartitionStrategy::Range,
    )
    .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![range_part("p3a", 31, 5173, 0, 50)],
  )?;
  let nested = range_part("p4", 14, 5172, 30, 40).with_sub(nested_sub);
  block_on(box_fut(dir.attach(
    &mut host,
    &[],
    nested,
    TimeoutBudget::empty(),
  )))?;
  assert_eq!(dir.phys_path(5173), Some(vec![3, 0]));
  dir.check_phys_index()?;

  // Reusing an indexed physical table must fail before the catalog commit.
  let commits = host.catalog_log.borrow().len();
  let err = block_on(box_fut(dir.attach(
    &mut host,
    &[],
    range_part("p5", 15, 4173, 50, 60),
    TimeoutBudget::empty(),
  )))
  .expect_err("duplicate physical table must be rejected");
  assert!(matches!(err, PartError::DuplicatePhysTable(4173)));
  assert_eq!(host.catalog_log.borrow().len(), commits);
  assert_eq!(dir.phys_path(4173), Some(vec![0]));
  dir.check_phys_index()?;

  block_on(box_fut(drop_partition(
    &mut host,
    &mut dir,
    &[3],
    TimeoutBudget::empty(),
  )))?;
  assert_eq!(dir.phys_path(5173), None);
  dir.check_phys_index()?;

  let mut fsm = block_on(box_fut(begin_detach(
    &mut host,
    &mut dir,
    &[1],
    7,
    TimeoutBudget::empty(),
  )))?;
  host.drain_cnt.set(0);
  block_on(box_fut(poll_detach(
    &mut host,
    &mut dir,
    &mut fsm,
    TimeoutBudget::empty(),
  )))?;
  assert_eq!(dir.phys_path(4174), None);
  assert_eq!(dir.phys_path(4173), Some(vec![0]));
  assert_eq!(dir.phys_path(4175), Some(vec![2]));
  dir.check_phys_index()?;
  Ok(())
}

#[test]
fn r9k19b_duplicate_leaf_physical_table_reports_conflict() -> TestResult {
  let dir = PartitionDirectory::new(range_scheme(vec![
    range_part("p1", 11, 4222, 1, 10),
    range_part("p2", 12, 4222, 10, 20),
    range_part("p3", 13, 4175, 20, 30),
  ])?);
  assert!(matches!(
    dir.check_phys_index(),
    Err(PartError::DuplicatePhysTable(4222))
  ));
  assert_eq!(dir.phys_path(4222), None);
  assert_eq!(dir.phys_path(4175), Some(vec![2]));
  Ok(())
}
