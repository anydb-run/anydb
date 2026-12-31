#![recursion_limit = "256"]

//! `INSERT ... ON CONFLICT`, deferred AutoID, COPY and limit enforcement.

use core::num::NonZeroU32;
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, BoundedAutoIdCache, KvAutoIdStore,
};
use anydb_base::{
  ColId, DatabaseId, IndexId, LockStrength, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal,
  StorageTier, TableId, TierPolicy, TierWritePolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, GeneratedKind,
  IndexMeta, ReplicaIdentity, SchemaFence, TableMeta,
};
use anydb_exec::{
  AnalyzeExec, AutoIdCache, BoundScalar, ConflictActionSpec, ConflictSpec, CopyCfg, CopyFromExec,
  CopyToExec, CorrelatedExecMode, CorrelatedSubqueryPlan, DataRow, DeleteCfg, DeleteExec,
  DmlCorrelatedSubquery, DmlHostSpi, Error as ExecError, ExecContext, InsertCfg, InsertExec,
  LeafBuildCtx, LeafBuilder, MergeActionSpec, MergeCfg, MergeExec, MergeWhen, OuterRowCell,
  PartitionTarget, PhysExec, Predicate, Result as ExecResult, ReturningSpec, ScalarExpr, SlotValue,
  SubqueryCell, TABLE_STAT_COL, UpdateCfg, UpdateExec, ValuesExec, compile_as, copy_to_text,
  deferred_auto_id, encode_pk_handle_for_col_li, parse_copy, pk_handle_of_value, stats_key,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{Handle, encode_expr};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  Assignment, ExprTy, InsertNode, OuterRef, PlanId, PlanIr, PlanNode, PlanRef, Slot, SubqueryKind,
  SubqueryRef, SystemColumn, UpdateNode, ValuesNode,
  ir::{CopyConfig, CopyFormat},
  opt::AnalyzePlan,
  stats::decode_analyze_resp,
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{MergeMatch, ParamRef};
use anydb_store::{
  IsolationLevel, SqlTxn, SqlTxnCfg, SqlTxnHandle, SqlTxnOwner, TableStore, TxnMode,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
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
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

/// Builds the KV-backed auto-increment cache shared by every executor test.
fn auto_id_cache(
  cluster: &MockKvCluster,
) -> Result<AutoIdCache<ScopedMemKvStore>, Box<dyn error::Error>> {
  let store = KvAutoIdStore::new(cluster.scoped_by_name("anydb")?);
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

#[path = "support/dml_host.rs"]
mod dml_host;
mod support;

use dml_host::TestDmlHost;
use support::{BaseHost, pull};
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

include!("dml/generated.rs");
include!("dml/r10p5_update.rs");
include!("dml/r10p6_insert_batch.rs");

#[path = "dml/copy_tz_array.rs"]
mod copy_tz_array;
#[path = "dml/r4d2b1_copy_default_sequence.rs"]
mod r4d2b1_copy_default_sequence;
#[path = "dml/r7c1_copy_options.rs"]
mod r7c1_copy_options;
#[path = "dml/r7c6bc_fk_host.rs"]
mod r7c6bc_fk_host;
#[path = "dml/st1_08_empty_pk_unique.rs"]
mod st1_08_empty_pk_unique;
