//! Static instantiation of the executor pipeline over the simulator backend.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{ExecContext, PhysExec, ScanExec, SequenceState, TableScanExec, ValuesExec};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sample_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "static_generic".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::default(),
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn pipeline_instantiates_over_simulator_backend() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let txn = SqlTxn::<ScopedMemKvStore>::begin(store, SqlTxnCfg::new()).await?;
    let txn = SqlTxnOwner::new(txn);
    let meta = sample_meta();
    let table = TableStore::new(meta, ColId::new(1))?;
    let scan = TableScanExec::new(table, txn.handle(), Vec::new(), Vec::new());
    let mut phys: PhysExec<ScopedMemKvStore> = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let state: Rc<RefCell<SequenceState<ScopedMemKvStore>>> =
      Rc::new(RefCell::new(SequenceState::<ScopedMemKvStore>::new()));
    let mut ctx: ExecContext<PgDialect, NoSysView, ScopedMemKvStore> =
      ExecContext::new_in(TimeoutBudget::empty()).with_sequence_state(state);
    let empty: PhysExec<ScopedMemKvStore> =
      PhysExec::Values(ValuesExec::new(Vec::new(), Vec::new()));
    assert_eq!(empty.schema().len(), 0);
    assert_eq!(phys.schema().len(), 0);
    assert!(phys.next_chunk(&mut ctx).await?.is_none());
    Ok(())
  }))
}
