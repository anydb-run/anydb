//! End-to-end executor behaviour over the deterministic mock cluster.

use std::{
  cmp::Ordering,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  ColId, DatabaseId, Datum, IndexId, JsonbDoc, LockStrength, LockWait, OwnedDatum, RoleId,
  SchemaId, SqlDecimal, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  AggSpec, AggregateExec, DEFAULT_CHUNK_ROW_CNT, DataRow, DistinctExec, Error, ExecContext,
  ExecutorMeta, FilterExec, HashJoinExec, IndexLookUpExec, JoinKind, LimitExec, MemSpillDevice,
  MergeJoinExec, NoSysViewProvider, PhysExec, PkKeySource, PkLookupJoinCfg, PkLookupJoinExec,
  PointGetExec, Predicate, ProjectExec, SampleMethod, ScalarExpr, ScanExec, SortKeySpec,
  SortedExec, SpillBackend, SpillManager, TableSampleExec, TableScanExec, TiKvDagExec, ValuesExec,
  cmp_datum, cmp_row, datum_text, decode_response, decode_response_with_default,
  encode_pk_col_bytes,
};
use anydb_index::{Handle, IndexKeyBuf, encode_key_col_into};
use anydb_kv::{CoprRow, CoprValue, DagPlan, LocalRegionCache};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::tipb;
use anydb_plan::AggFunc;
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore, TxnStateTag};
use anydb_tuple::KeyDatum;
use hio::{
  MockRuntime,
  sync::{AbortSource, Mutex},
};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ctx() -> ExecContext<PgDialect, NoSysViewProvider, MockTiKvClient> {
  ExecContext::<PgDialect, NoSysViewProvider, MockTiKvClient>::new_in(TimeoutBudget::empty())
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
    out.extend(chunk.into_row_li());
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

async fn begin(cluster: &MockCluster, cfg: SqlTxnCfg) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(
    SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec),
      cfg,
    )
    .await?,
  )
}

include!("exec/pipeline.rs");

include!("exec/join.rs");

include!("exec/scan.rs");

include!("exec/expr.rs");

include!("exec/scan_join.rs");

include!("exec/aggregate.rs");

include!("exec/decode.rs");
