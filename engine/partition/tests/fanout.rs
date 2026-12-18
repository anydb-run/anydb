//! Descending page cursors of the bounded and ordered append plans.

use anydb_partition::ValueKind;
mod support;

use core::{future::Future, ops::ControlFlow};
use std::error::Error as StdError;

use anydb_base::{ColId, KeyRange, TimeoutBudget, WindowCfg};
use anydb_partition::{
  AppendPlan, BoundValue, FanoutBudget, OrderCol, OrderedAppendPlan, PartBound, PartPred,
  PartValue, Partition, PartitionDirectory, PartitionMeta, PartitionScheme, PartitionStrategy,
  Result as PartResult, ScanOrder, ScanReq, ScanRow, SchemeCfg,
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

#[test]
fn descending_page_cursor_walks_below_the_last_key() -> TestResult {
  let scheme = range_scheme(vec![
    range_part("p1", 11, 101, 0, 10),
    range_part("p2", 12, 102, 10, 20),
  ])?;
  let dir = PartitionDirectory::new(scheme);
  let mut host = MemHost::new();
  set_row_li(
    &mut host,
    101,
    (0..5)
      .map(|key| ScanRow {
        key: vec![key],
        value: vec![key],
      })
      .collect(),
  );
  set_row_li(
    &mut host,
    102,
    (10..15)
      .map(|key| ScanRow {
        key: vec![key],
        value: vec![key],
      })
      .collect(),
  );
  host.short_page.set(true);
  let plan = AppendPlan::new(dir.prune(&[PartPred::All])?);
  let budget = FanoutBudget::new(WindowCfg {
    init_cwnd: 2,
    max_cwnd: 2,
    min_cwnd: 1,
    init_paging_size: 2,
    min_paging_size: 1,
    max_paging_size: 2,
    ..WindowCfg::new()
  });
  let mut template = ScanReq::full(0, TimeoutBudget::empty());
  template.order_col_li.push(OrderCol {
    col_id: ColId::new(1),
    order: ScanOrder::Desc,
  });
  let mut key_li: Vec<Vec<u8>> = Vec::new();
  let outcome = block_on(plan.execute_stream(&host, &budget, &template, |page| {
    key_li.extend(page.row_li.iter().map(|row| row.key.clone()));
    ControlFlow::Continue(())
  }))?;
  assert_eq!(outcome.row_cnt, 10);
  assert!(!outcome.stopped_early);
  assert_eq!(
    key_li,
    vec![
      vec![4],
      vec![3],
      vec![14],
      vec![13],
      vec![2],
      vec![1],
      vec![12],
      vec![11],
      vec![0],
      vec![10]
    ],
    "streaming descending pages continue below the last key without duplicates"
  );
  Ok(())
}

#[test]
fn append_stream_refills_the_window_without_a_chunk_barrier() -> TestResult {
  let scheme = range_scheme(vec![
    range_part("p1", 11, 101, 0, 10),
    range_part("p2", 12, 102, 10, 20),
    range_part("p3", 13, 103, 20, 30),
  ])?;
  let dir = PartitionDirectory::new(scheme);
  let mut host = MemHost::new();
  set_row_li(
    &mut host,
    101,
    (0..3)
      .map(|key| ScanRow {
        key: vec![key],
        value: vec![key],
      })
      .collect(),
  );
  set_row_li(
    &mut host,
    102,
    vec![ScanRow {
      key: vec![10],
      value: vec![10],
    }],
  );
  set_row_li(
    &mut host,
    103,
    vec![ScanRow {
      key: vec![20],
      value: vec![20],
    }],
  );
  host.page_cap.set(1);
  let plan = AppendPlan::new(dir.prune(&[PartPred::All])?);
  let budget = FanoutBudget::new(WindowCfg {
    init_cwnd: 2,
    max_cwnd: 2,
    min_cwnd: 1,
    init_paging_size: 1,
    min_paging_size: 1,
    max_paging_size: 1,
    ..WindowCfg::new()
  });
  let template = ScanReq::full(0, TimeoutBudget::empty());
  let outcome = block_on(plan.execute(&host, &budget, &template))?;
  assert_eq!(outcome.row_cnt, 5);
  let log = host.scan_log.borrow();
  assert_eq!(log[0], vec![101, 102]);
  assert_eq!(
    log[1],
    vec![101, 103],
    "a finished partition frees its window slot while a slow one keeps paging"
  );
  Ok(())
}

#[test]
fn stream_break_skips_every_later_partition() -> TestResult {
  let scheme = range_scheme(vec![
    range_part("p1", 11, 101, 0, 10),
    range_part("p2", 12, 102, 10, 20),
    range_part("p3", 13, 103, 20, 30),
  ])?;
  let dir = PartitionDirectory::new(scheme);
  let mut host = MemHost::new();
  for (phys, key) in [(101, 0_u8), (102, 10), (103, 20)] {
    set_row_li(
      &mut host,
      phys,
      vec![ScanRow {
        key: vec![key],
        value: vec![key],
      }],
    );
  }
  let plan = AppendPlan::new(dir.prune(&[PartPred::All])?);
  let budget = FanoutBudget::new(WindowCfg {
    init_cwnd: 2,
    max_cwnd: 2,
    min_cwnd: 1,
    ..WindowCfg::new()
  });
  let template = ScanReq::full(0, TimeoutBudget::empty());
  let mut seen = Vec::new();
  let outcome = block_on(plan.execute_stream(&host, &budget, &template, |page| {
    seen.push(page.phys_table_id);
    ControlFlow::Break(())
  }))?;
  assert!(outcome.stopped_early);
  assert_eq!(seen, vec![101]);
  let log = host.scan_log.borrow();
  assert_eq!(log.len(), 1, "no window runs after the sink breaks");
  assert_eq!(log[0], vec![101, 102]);
  Ok(())
}

#[test]
fn ordered_descending_plan_pages_below_the_last_key() -> TestResult {
  let scheme = range_scheme(vec![range_part("p1", 11, 101, 0, 10)])?;
  let dir = PartitionDirectory::new(scheme.clone());
  let mut host = MemHost::new();
  host.page_cap.set(2);
  set_row_li(
    &mut host,
    101,
    (0..5)
      .map(|key| ScanRow {
        key: vec![key],
        value: vec![key],
      })
      .collect(),
  );
  let plan = OrderedAppendPlan::try_new(
    &scheme,
    dir.prune(&[PartPred::All])?,
    &[OrderCol {
      col_id: ColId::new(1),
      order: ScanOrder::Desc,
    }],
    5,
  )
  .expect("descending plan");
  let mut key_li: Vec<Vec<u8>> = Vec::new();
  let outcome =
    block_on(
      plan.execute_stream(&host, &KeyRange::all(), TimeoutBudget::empty(), 5, |page| {
        key_li.extend(page.row_li.into_iter().map(|row| row.key));
        ControlFlow::Continue(())
      }),
    )?;
  assert_eq!(
    key_li,
    vec![vec![4], vec![3], vec![2], vec![1], vec![0]],
    "an ordered descending scan pages through every row exactly once"
  );
  assert_eq!(outcome.row_cnt, 5);
  assert_eq!(outcome.part_scanned, 1);
  assert!(!outcome.stopped_early);
  Ok(())
}
