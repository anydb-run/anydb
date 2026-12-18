//! Ordered append paging: budget enforcement and monotonic progress.

mod support;

use core::{future::Future, ops::ControlFlow};
use std::{error::Error as StdError, time::Instant};

use anydb_base::{ColId, KeyRange, TimeoutBudget};
use anydb_partition::{
  BoundValue, Error as PartError, OrderedAppendPlan, PartBound, PartPred, PartValue, Partition,
  PartitionDirectory, PartitionMeta, PartitionScheme, PartitionStrategy, Result as PartResult,
  ScanOrder, ScanRow, SchemeCfg, ValueKind,
};
use hio::MockRuntime;
use support::MemHost;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn block_on<T>(fut: impl Future<Output = PartResult<T>>) -> PartResult<T> {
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

fn set_row_li(host: &mut MemHost, phys: i64, row_li: Vec<ScanRow>) {
  host.table_li.entry(phys).or_default().row_li = row_li;
}

fn rows(cnt: u8) -> Vec<ScanRow> {
  (0..cnt)
    .map(|row| ScanRow {
      key: vec![row],
      value: vec![row],
    })
    .collect()
}

fn asc_plan(dir: &PartitionDirectory, scheme: &PartitionScheme, limit: u32) -> OrderedAppendPlan {
  OrderedAppendPlan::try_new(
    scheme,
    dir.prune(&[PartPred::All]).expect("pruned plan"),
    &[anydb_partition::OrderCol {
      col_id: ColId::new(1),
      order: ScanOrder::Asc,
    }],
    limit,
  )
  .expect("range-aligned plan")
}

#[test]
fn ordered_plan_streams_pages_under_a_budget() -> TestResult {
  let scheme = range_scheme(vec![range_part("p1", 11, 101, 0, 10)])?;
  let dir = PartitionDirectory::new(scheme.clone());
  let mut host = MemHost::new();
  set_row_li(&mut host, 101, rows(5));
  let plan = asc_plan(&dir, &scheme, 5);

  let mut page_cnt = 0_usize;
  let outcome = block_on(plan.execute_stream(
    &host,
    &KeyRange::all(),
    TimeoutBudget::empty(),
    2,
    |_page| {
      page_cnt += 1;
      ControlFlow::Continue(())
    },
  ))?;
  assert_eq!(page_cnt, 3, "the plan streams one page per host round trip");
  assert_eq!(outcome.row_cnt, 5);
  assert!(!outcome.stopped_early);

  let expired = TimeoutBudget::new(Some(Instant::now()), None, None);
  assert!(matches!(
    block_on(
      plan.execute_stream(&host, &KeyRange::all(), expired, 2, |_page| {
        ControlFlow::Continue(())
      },)
    ),
    Err(PartError::Timeout(_))
  ));
  Ok(())
}

#[test]
fn ordered_plan_stops_streaming_when_the_sink_breaks() -> TestResult {
  let scheme = range_scheme(vec![range_part("p1", 11, 101, 0, 10)])?;
  let dir = PartitionDirectory::new(scheme.clone());
  let mut host = MemHost::new();
  set_row_li(&mut host, 101, rows(5));
  let plan = asc_plan(&dir, &scheme, 5);

  let mut seen = 0_usize;
  let outcome =
    block_on(
      plan.execute_stream(&host, &KeyRange::all(), TimeoutBudget::empty(), 2, |page| {
        seen += page.row_li.len();
        ControlFlow::Break(())
      }),
    )?;
  assert_eq!(seen, 2, "only the first page reaches the sink");
  assert_eq!(outcome.row_cnt, 2);
  assert!(outcome.stopped_early);
  Ok(())
}

#[test]
fn ordered_plan_rejects_a_non_monotonic_page() -> TestResult {
  let scheme = range_scheme(vec![range_part("p1", 11, 101, 0, 10)])?;
  let dir = PartitionDirectory::new(scheme.clone());
  let mut host = MemHost::new();
  set_row_li(&mut host, 101, rows(3));
  host.reverse_page.set(true);
  let plan = asc_plan(&dir, &scheme, 3);

  let err = block_on(plan.execute_stream(
    &host,
    &KeyRange::all(),
    TimeoutBudget::empty(),
    3,
    |_page| ControlFlow::Continue(()),
  ))
  .expect_err("a page that moves backwards must fail");
  assert!(matches!(err, PartError::Host(_)));
  Ok(())
}
