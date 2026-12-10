//! `INSERT ... ON CONFLICT`, deferred AutoID, COPY and limit enforcement.

use core::{future::Future, num::NonZeroU32};
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, IndexId, LockStrength, OwnedDatum, RoleId, SchemaId, SqlType, StorageTier,
  TableId, TenantId, TierPolicy, TierWritePolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, GeneratedKind, IndexMeta,
  ReplicaIdentity, SchemaFence, TableMeta,
};
use anydb_exec::{
  AnalyzeExec, AutoIdCache, BeforeOutcome, ConflictActionSpec, ConflictSpec, CopyCfg, CopyFormat,
  CopyFromExec, CopyToExec, CorrelatedExecMode, CorrelatedSubqueryPlan, DataRow, DeleteCfg,
  DeleteExec, DmlCorrelatedSubquery, DmlEvent, DmlHost, DmlHostSpi, Error as ExecError,
  ExecContext, IndexHandle, InsertCfg, InsertExec, LeafBuildCtx, LeafBuilder, MergeActionSpec,
  MergeCfg, MergeExec, MergeWhen, NoSysViewProvider, OuterRowCell, PartitionTarget, PhysExec,
  Predicate, Result as ExecResult, ReturningSpec, ScalarExpr, SlotValue, SubqueryCell,
  SubqueryFactory, UpdateCfg, UpdateExec, ValuesExec, compile_as, copy_to_text,
  decode_analyze_resp, deferred_auto_id, encode_pk_handle_for_col_li, parse_copy,
  pk_handle_of_value, stats_key,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{Handle, encode_expr};
use anydb_kv::{TxnCfg, TxnMode};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{
  Assignment, ExprTy, InsertNode, OuterRef, PlanId, PlanIr, PlanNode, PlanRef, Slot, SubqueryKind,
  SubqueryRef, SystemColumn, UpdateNode, ValuesNode, opt::AnalyzePlan,
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::MergeMatch;
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};

type TestResult = Result<(), Box<dyn error::Error>>;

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
      ColumnMeta::new(ColId::new(3), "seq", SqlType::Int8),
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

/// Builds the TiKV-backed auto-increment cache shared by every executor test.
fn auto_id_cache(
  cluster: &MockCluster,
) -> Result<AutoIdCache<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = TiKvAutoIdStore::new(client);
  Ok(AutoIdCache::new(BoundedAutoIdCache::new(
    store,
    AutoIdCfg::default(),
  )?))
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn insert_cfg(out_ty: Vec<SqlType>) -> InsertCfg {
  InsertCfg {
    col_li: vec![ColId::new(1), ColId::new(2)],
    table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
    pk_col_li: vec![ColId::new(1)],
    where_pred: None,
    out_ty,
  }
}

include!("dml/write_returning.rs");

include!("dml/conflict.rs");

include!("dml/nextval.rs");

include!("dml/locking.rs");

include!("dml/host_spi.rs");

include!("dml/host_ext.rs");

include!("dml/pg_semantics.rs");

include!("dml/sys_col.rs");

include!("dml/copy_stream.rs");

include!("dml/correlated.rs");

include!("dml/partition.rs");

include!("dml/merge_ext.rs");

include!("dml/review.rs");
