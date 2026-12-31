//! Cursor slicing and reset tests for local `TableScanExec` over `TableStore`.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{DEFAULT_CHUNK_ROW_CNT, ExecContext, PhysExec, ScanExec, TableScanExec};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const LARGE_ROW_CNT: usize = 2_500;

fn scan_table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t_cursor".into(),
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
      ColumnMeta::new(ColId::new(2), "amount", SqlType::Numeric),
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

async fn seed_rows(
  store: &TableStore,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  row_cnt: usize,
) -> Result<(), Box<dyn error::Error>> {
  for index in 0..row_cnt {
    let text = format!("{index}.{:02}", index % 100);
    let decimal: SqlDecimal = text.parse()?;
    let id = i64::try_from(index)?;
    store.insert(
      txn,
      &Handle::Int(id),
      &[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Numeric(decimal)),
      ],
    )?;
  }
  Ok(())
}

async fn collect_all(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<(Vec<usize>, Vec<i64>, Vec<String>), Box<dyn error::Error>> {
  let mut chunk_size_li = Vec::new();
  let mut id_li = Vec::new();
  let mut amount_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    let len = chunk.row_len();
    assert!(len > 0 && len <= DEFAULT_CHUNK_ROW_CNT);
    chunk_size_li.push(len);
    for row in 0..len {
      match chunk.owned(row, 0) {
        Some(OwnedDatum::Int8(value)) => id_li.push(value),
        other => return Err(format!("unexpected id datum {other:?}").into()),
      }
      match chunk.owned(row, 1) {
        Some(OwnedDatum::Numeric(value)) => amount_li.push(value.to_string()),
        other => return Err(format!("unexpected numeric datum {other:?}").into()),
      }
    }
  }
  Ok((chunk_size_li, id_li, amount_li))
}

fn verify_large_output(size_li: &[usize], id_li: &[i64], amount_li: &[String]) -> TestResult {
  let mut expected_size_li = vec![DEFAULT_CHUNK_ROW_CNT; LARGE_ROW_CNT / DEFAULT_CHUNK_ROW_CNT];
  let tail = LARGE_ROW_CNT % DEFAULT_CHUNK_ROW_CNT;
  if tail > 0 {
    expected_size_li.push(tail);
  }
  assert_eq!(size_li, expected_size_li.as_slice());
  assert_eq!(id_li.len(), LARGE_ROW_CNT);
  assert_eq!(amount_li.len(), LARGE_ROW_CNT);
  for index in 0..LARGE_ROW_CNT {
    assert_eq!(id_li.get(index).copied(), Some(i64::try_from(index)?));
    let expected = format!("{index}.{:02}", index % 100);
    assert_eq!(
      amount_li.get(index).map(String::as_str),
      Some(expected.as_str())
    );
  }
  Ok(())
}

#[test]
fn table_scan_slices_large_batch_in_order_and_resets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut txn = SqlTxn::begin(kv, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let store = TableStore::new(scan_table_meta(), ColId::new(1))?;
    seed_rows(&store, &mut txn, LARGE_ROW_CNT).await?;
    let txn = SqlTxnOwner::new(txn);
    let scan = TableScanExec::new(
      store,
      txn.handle(),
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Numeric],
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());

    let (size_li, id_li, amount_li) = collect_all(&mut exec, &mut ctx).await?;
    verify_large_output(&size_li, &id_li, &amount_li)?;

    // Full drain followed by reset replays every row from key 0.
    exec.reset()?;
    let (size_li, id_li, amount_li) = collect_all(&mut exec, &mut ctx).await?;
    verify_large_output(&size_li, &id_li, &amount_li)?;

    // Mid-stream reset discards the active cursor and restarts cleanly.
    exec.reset()?;
    let first = exec
      .next_chunk(&mut ctx)
      .await?
      .ok_or("missing first chunk")?;
    let second = exec
      .next_chunk(&mut ctx)
      .await?
      .ok_or("missing second chunk")?;
    assert_eq!(first.row_len(), DEFAULT_CHUNK_ROW_CNT);
    assert_eq!(second.row_len(), DEFAULT_CHUNK_ROW_CNT);
    assert_eq!(second.owned(0, 0), Some(OwnedDatum::Int8(1024)));
    exec.reset()?;
    let (size_li, id_li, amount_li) = collect_all(&mut exec, &mut ctx).await?;
    verify_large_output(&size_li, &id_li, &amount_li)?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn table_scan_slices_zero_width_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut txn = SqlTxn::begin(kv, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let store = TableStore::new(scan_table_meta(), ColId::new(1))?;
    seed_rows(&store, &mut txn, LARGE_ROW_CNT).await?;
    let txn = SqlTxnOwner::new(txn);
    let scan = TableScanExec::new(store, txn.handle(), Vec::new(), Vec::new());
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());

    let mut size_li = Vec::new();
    let mut total = 0usize;
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      let len = chunk.row_len();
      size_li.push(len);
      total = total.saturating_add(len);
    }
    assert_eq!(total, LARGE_ROW_CNT);
    let mut expected_size_li = vec![DEFAULT_CHUNK_ROW_CNT; LARGE_ROW_CNT / DEFAULT_CHUNK_ROW_CNT];
    let tail = LARGE_ROW_CNT % DEFAULT_CHUNK_ROW_CNT;
    if tail > 0 {
      expected_size_li.push(tail);
    }
    assert_eq!(size_li, expected_size_li);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
