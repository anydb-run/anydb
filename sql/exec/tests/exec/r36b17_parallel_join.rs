//! r36b17: short hash joins stay local and broadcast probes keep runtime
//! filter pushdown before fan-out.

use anydb_base::SqlType;
use anydb_exec::{
  HashJoinExec, JoinKind, PhysExec, ScalarExpr,
  parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker},
};
use anydb_kv::CoprValue;
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use hio::time::timeout_at;

use super::*;
use super::r22p7_r22p8_hash_join::{
  RecordingKvClient, col_info, find_selection_cond_li, probe_dag, rec_ctx, rec_values,
};

type DagPlanLi = Rc<RefCell<Vec<DagPlan>>>;
type DagJoin = (PhysExec<RecordingKvClient>, DagPlanLi);

fn seed_probe_rows(cluster: &MockCluster, row_cnt: usize) -> TestResult {
  let row_li: Vec<CoprRow> = (1..=row_cnt as i64)
    .map(|id| CoprRow::new(Vec::new(), vec![CoprValue::Int(id)]))
    .collect();
  cluster.seed_table(1024, row_li);
  Ok(())
}

fn build_dag_join(
  cluster: &MockCluster,
) -> Result<DagJoin, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let client = RecordingKvClient::new(MockTiKvClient::new(cluster.clone(), codec));
  let dag_li = Rc::clone(&client.dag_li);
  let plan = DagPlan::table_scan(1024, vec![col_info(1, SqlType::Int8)]);
  let build = rec_values(vec![SqlType::Int8], vec![int(&[5])]);
  let probe = probe_dag(client, cluster.tso_one(), plan, vec![SqlType::Int8]);
  let join = HashJoinExec::new(
    build,
    probe,
    vec![ScalarExpr::Col(0)],
    vec![ScalarExpr::Col(0)],
    JoinKind::Inner,
    vec![SqlType::Int8; 2],
  );
  Ok((PhysExec::HashJoin(Box::new(join)), dag_li))
}

#[test]
fn short_hash_join_stays_local_and_keeps_runtime_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_probe_rows(&cluster, 100)?;
    // Keep the worker endpoints alive but unspawned: any cross-core dispatch
    // would queue requests and then block forever waiting for replies.
    let mut endpoint_li = ParallelEndpoint::build(2, PARALLEL_QUEUE_CAP);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let (client0, worker0) = first.split();
    let mut worker_li = vec![worker0];
    for endpoint in endpoint_li {
      let (client, worker) = endpoint.split();
      worker_li.push(worker);
      drop(client);
    }
    let (mut join, dag_li) = build_dag_join(&cluster)?;
    let mut ctx = rec_ctx().with_parallel(Rc::new(client0));
    let collected = timeout_at(Instant::now() + Duration::from_secs(1), async {
      let mut rows = Vec::new();
      while let Some(chunk) = join.next_chunk(&mut ctx).await? {
        rows.extend(chunk.row_iter());
      }
      Ok::<Vec<DataRow>, Error>(rows)
    })
    .await;
    let out = match collected {
      Ok(Ok(rows)) => rows,
      Ok(Err(err)) => return Err(err.into()),
      Err(_) => return Err("short join dispatched to parallel peers".into()),
    };
    assert_eq!(out, vec![int(&[5, 5])]);
    let sent = dag_li.borrow();
    assert!(!sent.is_empty());
    for plan in sent.iter() {
      let cond_li = find_selection_cond_li(&plan.root)
        .expect("runtime filter must reach the local probe scan");
      assert!(!cond_li.is_empty());
    }
    drop(worker_li);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn parallel_broadcast_join_pushes_probe_runtime_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_probe_rows(&cluster, 512)?;
    let mut endpoint_li = ParallelEndpoint::build(2, PARALLEL_QUEUE_CAP);
    let first = endpoint_li.pop().ok_or("missing first endpoint")?;
    let (client0, worker0) = first.split();
    spawn_worker(worker0);
    let mut client_li = Vec::new();
    for endpoint in endpoint_li {
      let (client, worker) = endpoint.split();
      spawn_worker(worker);
      client_li.push(client);
    }
    let (mut join, dag_li) = build_dag_join(&cluster)?;
    let mut ctx = rec_ctx().with_parallel(Rc::new(client0));
    let mut out = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    assert_eq!(out, vec![int(&[5, 5])]);
    let sent = dag_li.borrow();
    assert!(!sent.is_empty());
    let cond_li = find_selection_cond_li(&sent[0].root)
      .expect("runtime filter must be pushed before parallel probe fan-out");
    assert!(!cond_li.is_empty());
    drop(client_li);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
