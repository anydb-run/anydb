//! Mock cluster region split and clear invalidation regression coverage.

use std::{error, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  CoprClient, CoprOpt, CoprRow, CoprRun, CoprValue, DagPlan, KvError, MockCluster, MockTiKvClient,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn mock_client_refreshes_route_cache_after_region_split_and_clear() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let row_li = vec![
      CoprRow::new(b"a-1".to_vec(), vec![CoprValue::Int(1)]),
      CoprRow::new(b"b-2".to_vec(), vec![CoprValue::Int(2)]),
      CoprRow::new(b"z-3".to_vec(), vec![CoprValue::Int(3)]),
    ];
    cluster.seed_table(1024, row_li);

    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(1024, Vec::new());

    let before = copr
      .execute(CoprRun {
        plan: &plan,
        begin: b"",
        end: b"",
        opt: CoprOpt::new(),
        start_ts: 10,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        out_field_li: Vec::new(),
      })
      .await?;
    assert_eq!(before.region_cnt, 1);
    assert_eq!(before.row_li.len(), 3);

    let split_key = codec.pack_key(b"m");
    assert!(cluster.split_region(&split_key).is_some());

    let after = copr
      .execute(CoprRun {
        plan: &plan,
        begin: b"",
        end: b"",
        opt: CoprOpt::new(),
        start_ts: 11,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        out_field_li: Vec::new(),
      })
      .await?;
    assert!(after.region_cnt >= 2);
    assert_eq!(after.row_li.len(), 3);

    cluster.clear_region();
    let cleared = copr
      .execute(CoprRun {
        plan: &plan,
        begin: b"",
        end: b"",
        opt: CoprOpt::new(),
        start_ts: 12,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        out_field_li: Vec::new(),
      })
      .await;
    assert!(matches!(cleared, Err(KvError::Coprocessor(_))));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
