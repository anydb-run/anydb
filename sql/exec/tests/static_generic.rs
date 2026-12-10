//! Static instantiation of the executor pipeline over the simulator backend.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_exec::{
  ExecContext, NoSysViewProvider, PhysExec, ScanExec, SequenceState, TiKvDagExec, ValuesExec,
};
use anydb_kv::{DagPlan};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_sql_dialect::PgDialect;
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::{MockRuntime, sync::Mutex};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn pipeline_instantiates_over_simulator_backend() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let txn = SqlTxn::<MockTiKvClient>::begin(client.clone(), SqlTxnCfg::new()).await?;
    let start_ts = txn.start_ts();
    let txn = Rc::new(Mutex::new(txn));
    let dag = TiKvDagExec::<MockTiKvClient>::new(
      client,
      DagPlan::table_scan(1024, Vec::new()),
      Vec::new(),
      vec![0xff],
      start_ts,
      Vec::new(),
    )
    .with_epoch(Rc::clone(&txn), 1024, None);
    let scan: ScanExec<MockTiKvClient> = ScanExec::Dag(dag);
    let mut phys: PhysExec<MockTiKvClient> = PhysExec::Scan(Box::new(scan));
    let state: Rc<RefCell<SequenceState<MockTiKvClient>>> =
      Rc::new(RefCell::new(SequenceState::new()));
    let mut ctx: ExecContext<PgDialect, NoSysViewProvider, MockTiKvClient> =
      ExecContext::new_in(TimeoutBudget::empty()).with_sequence_state(state);
    let empty: PhysExec<MockTiKvClient> = PhysExec::Values(ValuesExec::new(Vec::new(), Vec::new()));
    assert_eq!(empty.schema().len(), 0);
    assert_eq!(phys.schema().len(), 0);
    assert!(phys.next_chunk(&mut ctx).await?.is_none());
    Ok(())
  })
}
