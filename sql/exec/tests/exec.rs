//! End-to-end executor behaviour over the deterministic mock cluster.

use std::{
  cell::RefCell,
  cmp::Ordering,
  env, error, fs, process,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  ColId, DatabaseId, Datum, IndexId, JsonbDoc, LockStrength, LockWait, OwnedDatum, RoleId,
  SchemaId, SqlArray, SqlDecimal, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  AggSpec, AggregateExec, DEFAULT_CHUNK_ROW_CNT, DataRow, DeltaExec, DistinctExec, Error,
  ExecContext, ExecutorMeta, FilterExec, HashJoinExec, HierarchyCfg, HierarchyExec, HioSpillDevice,
  IndexLookUpExec, JoinKind, LimitExec, MergeJoinExec, PhysExec, PkKeySource, PkLookupJoinCfg,
  PkLookupJoinExec, PointGetExec, Predicate, ProjectExec, SampleMethod, ScalarExpr, ScanExec,
  SortKeySpec, SortedExec, SpillBackend, SpillManager, TableSampleExec, TableScanExec, TiKvDagExec,
  ValuesExec, cmp_datum, cmp_row, datum_text, decode_response, decode_response_with_default,
  encode_pk_col_bytes,
};
use anydb_index::{Handle, IndexKeyBuf, encode_key_col_into};
use anydb_kv::{CoprRow, CoprValue, DagPlan, LocalRegionCache};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::tipb;
use anydb_plan::AggFunc;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore, TxnStateTag};
use anydb_tuple::KeyDatum;
use hio::{
  MockRuntime,
  sync::{AbortSource, Mutex},
};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

fn hio_spill(work_mem: usize) -> SpillManager<SpillBackend> {
  let root = env::temp_dir().join(format!("anydb-exec-spill-{}", process::id()));
  fs::create_dir_all(&root).ok();
  SpillManager::new(SpillBackend::Hio(HioSpillDevice::new(root)), work_mem)
}

fn ctx() -> ExecContext<PgDialect, NoSysView, MockTiKvClient> {
  ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
}

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<MockTiKvClient>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn int(row: &[i64]) -> Vec<OwnedDatum> {
  row.iter().map(|value| OwnedDatum::Int8(*value)).collect()
}

async fn collect(exec: &mut PhysExec<MockTiKvClient>) -> Result<Vec<DataRow>, Error> {
  let mut ctx = ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn table_meta() -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn begin(
  cluster: &MockCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), cfg).await?)
}

include!("exec/pipeline.rs");

include!("exec/join.rs");

include!("exec/scan.rs");

include!("exec/expr.rs");

include!("exec/scan_join.rs");

include!("exec/aggregate.rs");

include!("exec/decode.rs");

#[test]
fn hierarchy_input_over_work_mem_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li = (0..1_000).map(|value| int(&[value])).collect();
    let input = value_exec(vec![SqlType::Int8], row_li);
    let cfg = HierarchyCfg {
      out_ty: vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Bool,
        SqlType::Bool,
      ],
      base_width: 1,
      start_with: None,
      connect_by: Predicate::always(false),
      nocycle: false,
      path_li: Vec::new(),
      sibling_key_li: Vec::new(),
      max_depth: u32::MAX,
      uses_prior: false,
    };
    let mut exec = PhysExec::Hierarchy(Box::new(HierarchyExec::new(input, cfg)));
    let mut ctx = ctx().with_work_mem(1_024);
    match exec.next_chunk(&mut ctx).await {
      Err(Error::WorkMemExceeded) => {}
      other => panic!("expected WorkMemExceeded, got {other:?}"),
    }
    Ok(())
  })
}
