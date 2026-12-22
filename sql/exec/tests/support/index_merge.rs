//! Shared index-merge fixture and leaf execution.
use core::num::{NonZeroU32, NonZeroUsize};
use std::{error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId,
  TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  DataRow, Error as ExecError, ExecContext, LeafBuilder, PhysExec, Result as ExecResult, ScanExec,
  TableScanExec,
};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  ExprTy, PlanId, PlanNode, PlanRef, StatsCatalog,
  opt::{ColumnStat, TableStat},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio_sync::Mutex;
use ord_histogram::{Histogram, Ranked};
pub(super) fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

pub(super) fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

pub(super) fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

pub(super) fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(40),
    name: "items".into(),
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
      ColumnMeta::new(ColId::new(2), "a", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "b", SqlType::Int8),
      ColumnMeta::new(ColId::new(4), "tag", SqlType::Text),
    ],
    constraint_li: vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero oid"),
      name: "items_pkey".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1)],
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: vec![
      IndexMeta::new(
        IndexId::new(101),
        "idx_items_a",
        FIRST_USER_OID + 2,
        vec![ColId::new(2)],
      ),
      IndexMeta::new(
        IndexId::new(102),
        "idx_items_b",
        FIRST_USER_OID + 3,
        vec![ColId::new(3)],
      ),
    ],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn b_byte_histogram() -> Histogram<Vec<u8>> {
  let samples: Vec<Vec<u8>> = (0..100_i64)
    .map(|i| {
      let mut buf = IndexKeyBuf::new();
      encode_key_col_into(Datum::Int8(i * 100), &mut buf).expect("integer key");
      buf.to_vec()
    })
    .collect();
  Ranked::new(samples).histogram(NonZeroUsize::new(20).unwrap())
}

pub(super) fn selective_stats(table_id: TableId) -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  let col_stat =
    |ndv: u64, correlation: f64, byte_histogram: Option<Histogram<Vec<u8>>>| ColumnStat {
      kind: SqlType::Int8,
      numeric_prec: None,
      numeric_scale: None,
      ndv,
      null_frac: 0.0,
      histogram: None,
      byte_histogram,
      top_n: None,
      correlation,
      sketch: None,
    };
  stats.insert(
    table_id,
    TableStat {
      row_cnt: 100_000,
      col_li: vec![
        col_stat(100_000, 1.0, None),
        col_stat(1_000, 0.0, None),
        col_stat(1_000, 0.0, Some(b_byte_histogram())),
        ColumnStat {
          kind: SqlType::Text,
          numeric_prec: None,
          numeric_scale: None,
          ndv: 10,
          null_frac: 0.0,
          histogram: None,
          byte_histogram: None,
          top_n: None,
          correlation: 0.0,
          sketch: None,
        },
      ],
    },
  );
  stats
}

pub(super) async fn begin(
  cluster: &MockKvCluster,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

pub(super) struct StoreLeaf {
  pub(super) meta: TableMeta,
  pub(super) txn: Rc<Mutex<SqlTxn<ScopedMemKvStore>>>,
}

impl LeafBuilder<ScopedMemKvStore> for StoreLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    let projection: Vec<ColId> = plan
      .col_ref_li
      .get(scan.col_li.start as usize..scan.col_li.end as usize)
      .ok_or(ExecError::Invalid("invalid test scan projection"))?
      .to_vec();
    let out_ty: Vec<SqlType> = projection
      .iter()
      .map(|cid| {
        self
          .meta
          .column(*cid)
          .map(|c| c.pg_type)
          .ok_or(ExecError::Invalid("unknown test column"))
      })
      .collect::<ExecResult<_>>()?;
    let store = TableStore::new(self.meta.clone(), ColId::new(1))?;
    let exec = TableScanExec::new(store, Rc::clone(&self.txn), projection, out_ty);
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
      exec,
    ))))))
  }
}

pub(super) async fn collect_rows(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> ExecResult<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}
