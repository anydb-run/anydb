//! End-to-end columnar `DataChunk` and large `TableScanExec` streaming tests.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, DataChunk, ExecContext, PhysExec, ScanExec, TableScanExec,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const LARGE_ROW_CNT: usize = 3_000;

fn sample_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t_col".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "v", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn table_scan_streams_large_batch_with_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut txn = SqlTxn::begin(kv, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let store = TableStore::new(sample_meta(), ColId::new(1))?;
    for v in 0..LARGE_ROW_CNT as i64 {
      store.insert(
        &mut txn,
        &Handle::Int(v),
        &[(ColId::new(1), OwnedDatum::Int8(v))],
      )?;
    }
    let txn = SqlTxnOwner::new(txn);
    let scan = TableScanExec::new(
      store,
      txn.handle(),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    ctx.work_mem = 4 * 1024 * 1024;
    let mut got = Vec::with_capacity(LARGE_ROW_CNT);
    let mut chunk_cnt = 0_usize;
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      assert!(chunk.row_len() <= DEFAULT_CHUNK_ROW_CNT);
      chunk_cnt = chunk_cnt.saturating_add(1);
      for row in 0..chunk.row_len() {
        if let Some(OwnedDatum::Int8(v)) = chunk.owned(row, 0) {
          got.push(v);
        }
      }
    }
    assert_eq!(chunk_cnt, LARGE_ROW_CNT.div_ceil(DEFAULT_CHUNK_ROW_CNT));
    assert_eq!(got, (0..LARGE_ROW_CNT as i64).collect::<Vec<_>>());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn columnar_chunk_preserves_fixed_width_and_decimal_lanes() -> TestResult {
  let out_ty = vec![
    SqlType::Int2,
    SqlType::Int4,
    SqlType::Uint4,
    SqlType::Bool,
    SqlType::Float8,
    SqlType::Numeric,
    SqlType::Text,
  ];
  let row_li = vec![
    vec![
      OwnedDatum::Int2(-12),
      OwnedDatum::Int4(42),
      OwnedDatum::Uint4(7),
      OwnedDatum::Bool(true),
      OwnedDatum::Float8(1.25),
      OwnedDatum::Numeric("12.50".parse::<SqlDecimal>()?),
      OwnedDatum::Text("alpha".into()),
    ],
    vec![
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
    ],
  ];
  let chunk = DataChunk::from_row_iter(out_ty, row_li.clone())?;
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(chunk.row_iter().collect::<Vec<_>>(), row_li);
  Ok(())
}
