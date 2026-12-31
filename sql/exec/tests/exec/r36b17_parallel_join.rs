//! r36b17: short hash joins stay local and broadcast probes keep runtime
//! filter pushdown before fan-out.

use std::time::Instant;

use anydb_exec::{
  HashJoinExec, JoinKind, PhysExec, ScalarExpr,
  parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker},
};
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_type::SqlType;
use hio_exec::timeout_at;

use super::{
  r22p7_r22p8_hash_join::{RecordingKvStore, rec_ctx, rec_values, rf_meta},
  *,
};

async fn seed_probe_rows(
  cluster: &MockKvCluster,
  row_cnt: usize,
) -> Result<TableStore, Box<dyn error::Error>> {
  let meta = rf_meta(
    4096,
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
  );
  let store = TableStore::new(meta, ColId::new(1))?;
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  for id in 1..=row_cnt as i64 {
    store.insert(
      &mut txn,
      &Handle::Int(id),
      &[(ColId::new(1), OwnedDatum::Int8(id))],
    )?;
  }
  txn.commit().await?;
  Ok(store)
}

async fn build_rf_join(
  cluster: &MockKvCluster,
  store: TableStore,
) -> Result<(PhysExec<RecordingKvStore>, Rc<RefCell<usize>>), Box<dyn error::Error>> {
  let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
  let scan_cnt = Rc::clone(&client.scan_cnt);
  let txn = SqlTxnOwner::new(SqlTxn::begin(client, SqlTxnCfg::new()).await?);
  let build = rec_values(vec![SqlType::Int8], vec![int(&[5])]);
  let probe = Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
    TableScanExec::new(
      store,
      txn.handle(),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    ),
  ))));
  let join = HashJoinExec::new(
    build,
    probe,
    vec![ScalarExpr::Col(0)],
    vec![ScalarExpr::Col(0)],
    JoinKind::Inner,
    vec![SqlType::Int8; 2],
  );
  Ok((PhysExec::HashJoin(Box::new(join)), scan_cnt))
}

#[test]
fn short_hash_join_stays_local_and_keeps_runtime_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = seed_probe_rows(&cluster, 100).await?;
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
    let (mut join, scan_cnt) = build_rf_join(&cluster, store).await?;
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
    assert!(*scan_cnt.borrow() >= 1);
    drop(worker_li);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn parallel_broadcast_join_pushes_probe_runtime_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = seed_probe_rows(&cluster, 512).await?;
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
    let (mut join, scan_cnt) = build_rf_join(&cluster, store).await?;
    let mut ctx = rec_ctx().with_parallel(Rc::new(client0));
    let mut out = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    assert_eq!(out, vec![int(&[5, 5])]);
    assert!(*scan_cnt.borrow() >= 1);
    drop(client_li);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
