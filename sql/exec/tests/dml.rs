#![recursion_limit = "256"]

//! `INSERT ... ON CONFLICT`, deferred AutoID, COPY and limit enforcement.

use core::num::NonZeroU32;
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{
  AdaptiveWindow, ColId, DatabaseId, IndexId, LockStrength, OrgId, OwnedDatum, RoleId, SchemaId,
  SqlDecimal, SqlType, StorageTier, TableId, TierPolicy, TierWritePolicy, TimeoutBudget,
  set_meta_usage_sink,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, GeneratedKind,
  IndexMeta, ReplicaIdentity, SchemaFence, TableMeta,
};
use anydb_exec::{
  AnalyzeExec, AutoIdCache, BoundScalar, ConflictActionSpec, ConflictSpec, CopyCfg, CopyFormat,
  CopyFromExec, CopyToExec, CorrelatedExecMode, CorrelatedSubqueryPlan, DataRow, DeleteCfg,
  DeleteExec, DmlCorrelatedSubquery, DmlHostSpi, Error as ExecError, ExecContext, InsertCfg,
  InsertExec, LeafBuildCtx, LeafBuilder, MergeActionSpec, MergeCfg, MergeExec, MergeWhen,
  OuterRowCell, PartitionTarget, PhysExec, Predicate, Result as ExecResult, ReturningSpec,
  ScalarExpr, SlotValue, SubqueryCell, TABLE_STAT_COL, UpdateCfg, UpdateExec, ValuesExec,
  compile_as, copy_to_text, decode_analyze_resp, deferred_auto_id, encode_pk_handle_for_col_li,
  parse_copy, pk_handle_of_value, stats_key,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{Handle, encode_expr};
use anydb_kv::{
  CoprBatch, CoprClient, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity,
  KvResult, REQ_TYPE_ANALYZE, Route, ScanReq, TxnCfg, TxnMode,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::tipb;
use anydb_plan::{
  Assignment, ExprTy, InsertNode, OuterRef, PlanId, PlanIr, PlanNode, PlanRef, Slot, SubqueryKind,
  SubqueryRef, SystemColumn, UpdateNode, ValuesNode, ir::CopyConfig, opt::AnalyzePlan,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{MergeMatch, ParamRef};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};
use prost::Message as _;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Mock backend that answers native `ANALYZE` with a canned protobuf payload.
#[derive(Clone)]
struct AnalyzeBackend {
  inner: MockTiKvClient,
  raw_li: Vec<Vec<u8>>,
}

impl KvIdentity for AnalyzeBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for AnalyzeBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for AnalyzeBackend {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    if req.req_type == REQ_TYPE_ANALYZE {
      let mut batch = CoprBatch::with_col_cnt(0);
      batch.raw_li = self.raw_li.clone();
      batch.region_cnt = req.task_li.len();
      batch.slow_score = 1;
      return Ok(batch);
    }
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn encode_varint(mut value: u64) -> Vec<u8> {
  let mut out = Vec::new();
  loop {
    let byte = (value & 0x7f) as u8;
    value >>= 7;
    if value == 0 {
      out.push(byte);
      return out;
    }
    out.push(byte | 0x80);
  }
}

fn datum_bytes(value: &[u8]) -> Vec<u8> {
  let mut out = vec![(4 << 3) | 2];
  out.extend_from_slice(&encode_varint(value.len() as u64));
  out.extend_from_slice(value);
  out
}

fn analyze_collector(count: i64, mask: u64, mcv: &[(&str, u64)]) -> tipb::SampleCollector {
  let hashset_li: Vec<u64> = (0..mcv.len() as u64)
    .map(|index| index.wrapping_mul(mask.saturating_add(1)))
    .collect();
  tipb::SampleCollector {
    sample_li: Vec::new(),
    null_count: 0,
    count,
    fm_sketch: Some(Box::new(tipb::FmSketch { mask, hashset_li })),
    cm_sketch: Some(Box::new(tipb::CmSketch {
      row_li: Vec::new(),
      top_n_li: mcv
        .iter()
        .map(|(text, count)| tipb::CmSketchTopN {
          data: datum_bytes(text.as_bytes()),
          count: *count,
        })
        .collect(),
      default_value: 0,
    })),
    total_size: None,
  }
}

fn analyze_columns_raw(count: i64, mask: u64, mcv: &[(&str, u64)]) -> Vec<u8> {
  tipb::AnalyzeColumnsResp {
    collector_li: vec![analyze_collector(count, mask, mcv)],
    pk_hist: None,
    row_collector: None,
  }
  .encode_to_vec()
}

fn analyze_index_raw(count: i64, mask: u64, mcv: &[(&str, u64)]) -> Vec<u8> {
  tipb::AnalyzeIndexResp {
    hist: None,
    cms: None,
    collector: Some(Box::new(analyze_collector(count, mask, mcv))),
  }
  .encode_to_vec()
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
  cluster: &MockCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let mut txn = SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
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
