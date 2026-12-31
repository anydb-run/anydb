//! Detached standalone tables and root physical table reuse (`r10k23`).

mod support;

use core::{future::Future, pin::Pin};
use std::error::Error as StdError;

use anydb_base::{ColId, TimeoutBudget};
use anydb_partition::{
  BoundValue, Error as PartError, PartBound, PartValue, Partition, PartitionDirectory,
  PartitionMeta, PartitionScheme, PartitionState, PartitionStrategy, Result as PartResult,
  SchemeCfg, ValueKind, begin_detach, drop_partition, poll_detach,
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

#[test]
fn r10k23_drop_rejects_detached_partition_and_keeps_its_table() -> TestResult {
  let mut dir = PartitionDirectory::new(range_scheme(vec![range_part("p1", 11, 101, 1, 10)])?);
  let mut host = MemHost::new();
  let mut fsm = block_on(box_fut(begin_detach(
    &mut host,
    &mut dir,
    &[0],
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
  assert_eq!(
    dir.part(&[0]).map(|part| part.meta.state),
    Some(PartitionState::Detached)
  );
  let commits = host.catalog_log.borrow().len();

  let err = block_on(box_fut(drop_partition(
    &mut host,
    &mut dir,
    &[0],
    TimeoutBudget::empty(),
  )))
  .expect_err("detached partition must not be dropped again");
  assert!(matches!(err, PartError::DetachState(_)));
  assert!(
    host.destroyed_li.borrow().is_empty(),
    "the detached standalone table must never be enqueued for GC"
  );
  assert_eq!(host.catalog_log.borrow().len(), commits);
  assert_eq!(
    dir.part(&[0]).map(|part| part.meta.state),
    Some(PartitionState::Detached)
  );
  Ok(())
}

#[test]
fn r10k23_attach_rejects_root_phys_table_reuse() -> TestResult {
  let mut dir = PartitionDirectory::new(range_scheme(vec![range_part("p1", 11, 101, 1, 10)])?);
  let mut host = MemHost::new();
  let root_phys = dir.root_phys_table_id();
  let commits = host.catalog_log.borrow().len();

  let err = block_on(box_fut(dir.attach(
    &mut host,
    &[],
    range_part("p9", 19, root_phys, 50, 60),
    TimeoutBudget::empty(),
  )))
  .expect_err("the root physical table cannot be attached as a leaf");
  assert!(matches!(err, PartError::DuplicatePhysTable(id) if id == root_phys));
  assert_eq!(host.catalog_log.borrow().len(), commits);
  assert_eq!(dir.phys_path(root_phys), None);

  let sub = PartitionScheme::new(
    SchemeCfg::new("sub", 2, 2, vec![ColId::new(1)], PartitionStrategy::List)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![Partition::new(
      PartitionMeta::new("leaf", 21, root_phys),
      PartBound::List {
        value_li: vec![vec![PartValue::Int(1)]],
      },
    )],
  )?;
  let nested = range_part("nested", 20, 200, 60, 90).with_sub(sub);
  let err = block_on(box_fut(dir.attach(
    &mut host,
    &[],
    nested,
    TimeoutBudget::empty(),
  )))
  .expect_err("a nested leaf cannot reuse the root physical table");
  assert!(matches!(err, PartError::DuplicatePhysTable(id) if id == root_phys));
  assert_eq!(host.catalog_log.borrow().len(), commits);
  dir.check_phys_index()?;
  Ok(())
}
