//! Chunked coprocessor routing over more regions than the local cache holds.

use std::{error, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  CoprClient, CoprOpt, CoprRow, CoprRun, CoprStream, CoprValue, DagPlan, ExecNode, MockCluster,
  MockTiKvClient,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Shared cluster plus the bounded-cache client under test.
type BoundedClient = (MockCluster, MockTiKvClient);

const TABLE_ID: i64 = 1024;
const ROW_CNT: usize = 40;
const CACHE_CAPACITY: usize = 16;

fn handle_of(index: usize) -> Vec<u8> {
  format!("k{index:03}").into_bytes()
}

fn row_li() -> Vec<CoprRow> {
  (0..ROW_CNT)
    .map(|index| CoprRow::new(handle_of(index), vec![CoprValue::Int(index as i64)]))
    .collect()
}

/// Builds a client whose region cache holds far fewer regions than the scan
/// spans. Every split point becomes its own region, so the full scan crosses
/// `ROW_CNT` regions while the cache keeps only `CACHE_CAPACITY`.
fn bounded_client(capacity: usize) -> Result<BoundedClient, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  cluster.seed_table(TABLE_ID, row_li());
  for index in 1..ROW_CNT {
    let split = codec.pack_key(&handle_of(index));
    if cluster.split_region(&split).is_none() {
      return Err("split point missing from the region map".into());
    }
  }
  let client = MockTiKvClient::with_capacity(cluster.clone(), codec, capacity);
  Ok((cluster, client))
}

fn run<'a>(plan: &'a DagPlan, opt: CoprOpt) -> CoprRun<'a> {
  CoprRun {
    plan,
    begin: b"",
    end: b"",
    start_ts: 1,
    opt,
    out_field_li: Vec::new(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn scan_opt() -> CoprOpt {
  CoprOpt {
    paging_size: 0,
    ..CoprOpt::new()
  }
}

fn descending_plan() -> DagPlan {
  let mut plan = DagPlan::index_scan(TABLE_ID, 7, Vec::new(), false, Vec::new());
  let ExecNode::IndexScan { desc, .. } = &mut plan.root else {
    return plan;
  };
  *desc = true;
  plan
}

fn assert_strictly_increasing(
  row_li: &[CoprRow],
  label: &str,
) -> Result<(), Box<dyn error::Error>> {
  if row_li.len() != ROW_CNT {
    return Err(format!("{label}: expected {ROW_CNT} rows, got {}", row_li.len()).into());
  }
  for pair in row_li.windows(2) {
    if pair[0].handle >= pair[1].handle {
      return Err(format!("{label}: rows are not strictly increasing").into());
    }
  }
  Ok(())
}

fn assert_strictly_decreasing(
  row_li: &[CoprRow],
  label: &str,
) -> Result<(), Box<dyn error::Error>> {
  if row_li.len() != ROW_CNT {
    return Err(format!("{label}: expected {ROW_CNT} rows, got {}", row_li.len()).into());
  }
  for pair in row_li.windows(2) {
    if pair[0].handle <= pair[1].handle {
      return Err(format!("{label}: rows are not strictly decreasing").into());
    }
  }
  Ok(())
}

#[test]
fn client_scan_crosses_more_than_the_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let batch = copr.execute(run(&plan, scan_opt())).await?;
    assert_strictly_increasing(&batch.row_li, "ascending client")?;
    // The cache holds 16 regions, so a 40-region scan must dispatch in chunks.
    if cluster.copr_call_li().len() < 3 {
      return Err("scan did not dispatch in bounded chunks".into());
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn client_descending_scan_keeps_strict_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = descending_plan();
    let mut batch = copr.execute(run(&plan, scan_opt())).await?;
    // A descending client collects one region at a time from the highest key;
    // a stale sibling must never be replayed, so no row may repeat.
    assert_strictly_decreasing(&batch.row_li, "descending client")?;
    batch
      .row_li
      .sort_by(|left, right| left.handle.cmp(&right.handle));
    for pair in batch.row_li.windows(2) {
      if pair[0].handle == pair[1].handle {
        return Err("descending client returned a duplicate row".into());
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn drain_stream(stream: &mut CoprStream<MockTiKvClient>) -> anydb_kv::KvResult<Vec<CoprRow>> {
  let mut row_li = Vec::new();
  while let Some(batch) = stream
    .next_page(TimeoutBudget::empty(), Instant::now())
    .await?
  {
    row_li.extend(batch.row_li);
  }
  Ok(row_li)
}

#[test]
fn stream_scan_crosses_more_than_the_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let mut stream = copr.open_stream(run(&plan, scan_opt()));
    let row_li = drain_stream(&mut stream).await?;
    assert_strictly_increasing(&row_li, "ascending stream")?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn stream_descending_scan_keeps_strict_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = descending_plan();
    let mut stream = copr.open_stream(run(&plan, scan_opt()));
    let row_li = drain_stream(&mut stream).await?;
    assert_strictly_decreasing(&row_li, "descending stream")?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
