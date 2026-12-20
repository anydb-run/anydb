//! End-to-end executor behaviour over the deterministic mock cluster.

use std::{
  cell::RefCell,
  cmp::Ordering,
  env, error, fs, process,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  ColId, DatabaseId, Datum, IndexId, JsonbDoc, LockStrength, LockWait, OrgId, OwnedDatum, RoleId,
  SchemaId, SqlArray, SqlDecimal, SqlType, TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  AggSpec, AggregateExec, DEFAULT_CHUNK_ROW_CNT, DataRow, DeltaExec, DistinctExec, Error,
  ExecContext, ExecutorMeta, FilterExec, HashJoinExec, HierarchyCfg, HierarchyExec, HioSpillDevice,
  IndexLookUpExec, JoinKind, LimitExec, PhysExec, PkKeySource, PkLookupJoinCfg, PkLookupJoinExec,
  PointGetExec, Predicate, ProjectExec, SampleMethod, ScalarExpr, ScanExec, SortKeySpec,
  SortedExec, SpillBackend, SpillManager, TableSampleExec, TableScanExec, TiKvDagExec, ValuesExec,
  cmp_datum, cmp_row, copr_chunk_slice, datum_text, encode_pk_col_bytes,
};
use anydb_index::{Handle, IndexKeyBuf, encode_key_col_into};
use anydb_kv::{CoprBatch, CoprValue, DagPlan, decode_select};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_kv_proto::tipb;
use anydb_plan::AggFunc;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore, TxnStateTag};
use anydb_tuple::KeyDatum;
use hio::{
  MockRuntime, Runtime,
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

fn decode_rows(
  data: &[u8],
  field_li: &[tipb::FieldType],
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
) -> Result<Vec<DataRow>, Error> {
  let mut batch = CoprBatch::with_col_cnt(field_li.len());
  decode_select(&mut batch, data, field_li).map_err(Error::from)?;
  let chunk = copr_chunk_slice(&batch, 0, batch.row_cnt(), out_ty, default_li, &[])?;
  Ok(chunk.row_iter().collect())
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
    org_id: OrgId::new(1),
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
    replica_identity_index_id: None,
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
  let mut txn = SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

#[path = "support/mem_spill.rs"]
mod mem_spill;
#[path = "support/plugin_reg.rs"]
mod plugin_reg;
mod support;

include!("exec/pipeline.rs");

include!("exec/join.rs");

include!("exec/scan.rs");

include!("exec/r7d18_tablesample.rs");

include!("exec/expr.rs");

include!("exec/scan_join.rs");

include!("exec/aggregate.rs");

include!("exec/decode.rs");

#[path = "exec/chunk_columnar.rs"]
mod chunk_columnar;
#[path = "exec/correlated_in.rs"]
mod correlated_in;
#[path = "exec/dag_pushdown.rs"]
mod dag_pushdown;
#[path = "exec/index_lookup_dag.rs"]
mod index_lookup_dag;
#[path = "exec/r4d2a_lossless_dedup.rs"]
mod r4d2a_lossless_dedup;
#[path = "exec/r4d2a_scan_reexec.rs"]
mod r4d2a_scan_reexec;
#[path = "exec/r4d2a_slot_simd.rs"]
mod r4d2a_slot_simd;
#[path = "exec/r4d2b1_exec_streaming.rs"]
mod r4d2b1_exec_streaming;
#[path = "exec/r4d2b1r3_grace_residual_refill.rs"]
mod r4d2b1r3_grace_residual_refill;
#[path = "exec/r4d2b3_spill_codec_test.rs"]
mod r4d2b3_spill_codec_test;
#[path = "exec/r5k4_prefetch_cancel_test.rs"]
mod r5k4_prefetch_cancel_test;
#[path = "exec/r6s6_covering_scan_test.rs"]
mod r6s6_covering_scan_test;
#[path = "exec/r7a2c_checkpoint_edges.rs"]
mod r7a2c_checkpoint_edges;
#[path = "exec/r7a2c_compute_checkpoint.rs"]
mod r7a2c_compute_checkpoint;
#[path = "exec/r7a2c_portal_ambient_test.rs"]
mod r7a2c_portal_ambient_test;
#[path = "exec/r7a2c_sort_fallback_test.rs"]
mod r7a2c_sort_fallback_test;
#[path = "exec/r7d23_single_consume_order_by.rs"]
mod r7d23_single_consume_order_by;
#[path = "exec/r7d24_limit_pushdown.rs"]
mod r7d24_limit_pushdown;
#[path = "exec/r7d25_predicate_pushdown.rs"]
mod r7d25_predicate_pushdown;
#[path = "exec/r7e5_cte_materialized.rs"]
mod r7e5_cte_materialized;
#[path = "exec/r7e5k_hash_join_spill.rs"]
mod r7e5k_hash_join_spill;
#[path = "exec/r7e5l_correlated_local_filter.rs"]
mod r7e5l_correlated_local_filter;
#[path = "exec/r7e5n_exists_prefix_lookup.rs"]
mod r7e5n_exists_prefix_lookup;
#[path = "exec/r9p3_covering_empty_range_test.rs"]
mod r9p3_covering_empty_range_test;
#[path = "exec/runtime_filter.rs"]
mod runtime_filter;
#[path = "exec/r22p7_r22p8_hash_join.rs"]
mod r22p7_r22p8_hash_join;
#[path = "exec/sparse_pipeline.rs"]
mod sparse_pipeline;
#[path = "exec/spill.rs"]
mod spill;
#[path = "exec/static_generic.rs"]
mod static_generic;
#[path = "exec/vector_eval.rs"]
mod vector_eval;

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
