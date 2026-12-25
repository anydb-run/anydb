//! Caller-transaction B-tree index backfill tests (`A04` / `anydb-pg:A06`).

use std::error;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget, TimeoutKind,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, IndexState,
  ReplicaIdentity, TableMeta, db_key, obj_key, schema_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, Error as DdlError, SafePointReq, SafePointSet,
  TxnIndexReq, load_table,
};
use anydb_index::{EXPR_MAGIC, EXPR_VERSION, Handle, index_prefix};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const ORG_ID: u64 = 1;
const DB_ID: u64 = 2;
const SCHEMA_ID: u64 = 3;

fn table_meta(table_id: u64, phys_table_id: i64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(ORG_ID),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: TableId::new(table_id),
    name: format!("t_{table_id}").into(),
    pg_oid: FIRST_USER_OID + table_id as u32,
    phys_table_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "email", SqlType::Text),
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

async fn seed_parent(kv: &ScopedMemKvStore) -> TestResult {
  let catalog = Catalog::new(kv.clone())?;
  let budget = TimeoutBudget::empty();
  let database = DatabaseMeta {
    db_id: DatabaseId::new(DB_ID),
    name: "db".into(),
    ..DatabaseMeta::default()
  };
  catalog
    .put_raw(&db_key(ORG_ID, DB_ID), &database.encode()?, budget)
    .await?;
  catalog
    .put_raw(&schema_key(ORG_ID, DB_ID, SCHEMA_ID), b"schema", budget)
    .await?;
  Ok(())
}

fn lower_email_expr_raw() -> TestResult<Vec<u8>> {
  let mut raw = Vec::new();
  raw.extend_from_slice(&EXPR_MAGIC.to_le_bytes());
  raw.push(EXPR_VERSION);
  raw.extend_from_slice(&2_u32.to_le_bytes());
  raw.extend_from_slice(&1_u32.to_le_bytes());
  // node 0: Column(2)
  raw.push(17);
  raw.extend_from_slice(&2_u32.to_le_bytes());
  // node 1: FuncCall("lower", 0..1)
  raw.push(29);
  raw.extend_from_slice(&5_u32.to_le_bytes());
  raw.extend_from_slice(b"lower");
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.extend_from_slice(&1_u32.to_le_bytes());
  // arg_li = [0], root = 1
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.extend_from_slice(&1_u32.to_le_bytes());
  Ok(raw)
}

fn gt_id_pred_raw(min_id: i64) -> TestResult<Vec<u8>> {
  let mut raw = Vec::new();
  raw.extend_from_slice(&EXPR_MAGIC.to_le_bytes());
  raw.push(EXPR_VERSION);
  raw.extend_from_slice(&3_u32.to_le_bytes());
  raw.extend_from_slice(&0_u32.to_le_bytes());
  // node 0: Column(1)
  raw.push(17);
  raw.extend_from_slice(&1_u32.to_le_bytes());
  // node 1: Int8(min_id)
  raw.push(8);
  raw.extend_from_slice(&min_id.to_le_bytes());
  // node 2: Binary(Gt = 15, 0, 1)
  raw.push(20);
  raw.push(15);
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.extend_from_slice(&1_u32.to_le_bytes());
  // root = 2
  raw.extend_from_slice(&2_u32.to_le_bytes());
  Ok(raw)
}

async fn insert_row(
  store: &TableStore,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  id: i64,
  email: &str,
) -> TestResult {
  store.insert(
    txn,
    &Handle::Int(id),
    &[
      (ColId::new(1), OwnedDatum::Int8(id)),
      (ColId::new(2), OwnedDatum::Text(email.into())),
    ],
  )?;
  Ok(())
}

#[test]
fn in_txn_backfill_reads_uncommitted_writes_and_commits_atomically() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let meta = table_meta(10, 10_000);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;

    // Commit one initial row before the explicit transaction starts.
    let base_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut seed_txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    seed_txn.set_write_xid(FIRST_NORMAL_TXID)?;
    insert_row(&base_store, &mut seed_txn, 1, "Alice@Example.com").await?;
    insert_row(&base_store, &mut seed_txn, 2, "DeleteMe@Example.com").await?;
    seed_txn.commit().await?;

    // Explicit caller transaction: insert row 3, update row 1, delete row 2.
    let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    insert_row(&base_store, &mut txn, 3, "Bob@Example.com").await?;
    base_store
      .update(
        &mut txn,
        &Handle::Int(1),
        &[
          (ColId::new(1), OwnedDatum::Int8(1)),
          (
            ColId::new(2),
            OwnedDatum::Text("AliceUpdated@Example.com".into()),
          ),
        ],
      )
      .await?;
    base_store.delete(&mut txn, &Handle::Int(2)).await?;

    // Create an expression + partial B-tree index inside `txn` with small batch to span pages.
    let index_id = IndexId::new(100);
    let mut expr_index = IndexMeta::new(
      index_id,
      "idx_lower_email_gt1",
      FIRST_USER_OID + 100,
      Vec::new(),
    );
    expr_index.unique = true;
    expr_index.expr_raw = Some(lower_email_expr_raw()?);
    expr_index.pred_raw = Some(gt_id_pred_raw(0)?);

    let abort = AbortSource::new().token();
    let report = executor
      .create_index_in_txn(
        &mut txn,
        TxnIndexReq {
          meta: &meta,
          index: expr_index.clone(),
          handle_col: ColId::new(1),
          batch: 1,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 2);
    assert_eq!(
      report.meta.index(index_id).map(|idx| idx.state),
      Some(IndexState::Public)
    );
    assert_eq!(report.meta.table_version, 2);

    // Before commit, a second reader sees neither the new descriptor nor the index entries.
    let before_commit = load_table(&kv, ORG_ID, DB_ID, SCHEMA_ID, 10, TimeoutBudget::empty())
      .await?
      .ok_or("table disappeared")?;
    assert!(before_commit.index(index_id).is_none());

    txn.commit().await?;

    // After commit, descriptor and entries match a fresh full-table online rebuild.
    let committed = load_table(&kv, ORG_ID, DB_ID, SCHEMA_ID, 10, TimeoutBudget::empty())
      .await?
      .ok_or("table missing after commit")?;
    let committed_idx = committed
      .index(index_id)
      .ok_or("index missing after commit")?
      .clone();
    assert_eq!(committed_idx.state, IndexState::Public);

    let read_store = TableStore::new(committed.clone(), ColId::new(1))?;
    let mut reader = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let txn_entries = read_store
      .scan_index(&mut reader, &committed_idx, (None, None), 100, false)
      .await?;
    reader.rollback().await?;
    assert_eq!(txn_entries.len(), 2);

    // Compare against a clean online rebuild on another index id.
    let safe_point = SafePointSet::new();
    safe_point.register(kv.codec().id().get());
    let mut online_idx = IndexMeta::new(
      IndexId::new(101),
      "idx_lower_email_gt1_ref",
      FIRST_USER_OID + 101,
      Vec::new(),
    );
    online_idx.unique = true;
    online_idx.expr_raw = expr_index.expr_raw.clone();
    online_idx.pred_raw = expr_index.pred_raw.clone();
    let online_report = executor
      .create_index(
        &committed,
        online_idx,
        ColId::new(1),
        1,
        SafePointReq {
          safe_point: &safe_point,
          req: DdlCall {
            budget: TimeoutBudget::empty(),
            abort: &abort,
          },
        },
      )
      .await?;
    let ref_store = TableStore::new(online_report.meta.clone(), ColId::new(1))?;
    let ref_idx = online_report
      .meta
      .index(IndexId::new(101))
      .ok_or("ref index missing")?
      .clone();
    let mut ref_reader = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let ref_entries = ref_store
      .scan_index(&mut ref_reader, &ref_idx, (None, None), 100, false)
      .await?;
    ref_reader.rollback().await?;

    let prefix_100 = index_prefix(meta.phys_table_id, IndexId::new(100))?;
    let prefix_101 = index_prefix(meta.phys_table_id, IndexId::new(101))?;
    let strip_prefix_kv: Vec<_> = txn_entries
      .iter()
      .map(|(k, v)| {
        (
          k.strip_prefix(prefix_100.as_slice()).unwrap_or(k).to_vec(),
          v.clone(),
        )
      })
      .collect();
    let ref_kv: Vec<_> = ref_entries
      .iter()
      .map(|(k, v)| {
        (
          k.strip_prefix(prefix_101.as_slice()).unwrap_or(k).to_vec(),
          v.clone(),
        )
      })
      .collect();
    assert_eq!(strip_prefix_kv, ref_kv);
    Ok(())
  })
}

#[test]
fn in_txn_uncommitted_duplicate_fails_and_allows_rollback_same_name_rebuild() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let meta = table_meta(11, 11_000);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut seed = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    seed.set_write_xid(FIRST_NORMAL_TXID)?;
    insert_row(&store, &mut seed, 1, "dup@example.com").await?;
    seed.commit().await?;

    let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    insert_row(&store, &mut txn, 2, "unique@example.com").await?;
    insert_row(&store, &mut txn, 3, "DUP@example.com").await?;

    let index_id = IndexId::new(110);
    let mut index = IndexMeta::new(index_id, "idx_email_uniq", FIRST_USER_OID + 110, Vec::new());
    index.unique = true;
    index.expr_raw = Some(lower_email_expr_raw()?);

    let abort = AbortSource::new().token();
    let err = executor
      .create_index_in_txn(
        &mut txn,
        TxnIndexReq {
          meta: &meta,
          index: index.clone(),
          handle_col: ColId::new(1),
          batch: 1,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await
      .err()
      .ok_or("uncommitted duplicate must raise UniqueViolation")?;
    assert!(matches!(err, DdlError::UniqueViolation(id) if id == index_id.get()));
    assert_eq!(err.sqlstate(), "23505");
    txn.rollback().await?;

    // Descriptor and index remain absent; same-name rebuild after fixing data succeeds.
    let after_rb = load_table(&kv, ORG_ID, DB_ID, SCHEMA_ID, 11, TimeoutBudget::empty())
      .await?
      .ok_or("table missing")?;
    assert!(after_rb.index(index_id).is_none());

    let mut txn2 = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn2.set_write_xid(FIRST_NORMAL_TXID + 2)?;
    insert_row(&store, &mut txn2, 2, "distinct@example.com").await?;
    let report = executor
      .create_index_in_txn(
        &mut txn2,
        TxnIndexReq {
          meta: &after_rb,
          index: index.clone(),
          handle_col: ColId::new(1),
          batch: 1,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 2);
    txn2.commit().await?;

    let final_meta = load_table(&kv, ORG_ID, DB_ID, SCHEMA_ID, 11, TimeoutBudget::empty())
      .await?
      .ok_or("table missing")?;
    assert_eq!(
      final_meta.index(index_id).map(|idx| idx.state),
      Some(IndexState::Public)
    );
    Ok(())
  })
}

#[test]
fn in_txn_abort_and_savepoint_rollback_leave_zero_residual_for_same_name_rebuild() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let meta = table_meta(12, 12_000);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    insert_row(&store, &mut txn, 1, "a@example.com").await?;
    insert_row(&store, &mut txn, 2, "b@example.com").await?;

    let index_id = IndexId::new(120);
    let index = IndexMeta::new(
      index_id,
      "idx_same_name",
      FIRST_USER_OID + 120,
      vec![ColId::new(2)],
    );

    // 1. Mid-backfill interruption via AbortToken leaves no committed state.
    let abort_src = AbortSource::new();
    abort_src.abort();
    let abort_tok = abort_src.token();
    let err = executor
      .create_index_in_txn(
        &mut txn,
        TxnIndexReq {
          meta: &meta,
          index: index.clone(),
          handle_col: ColId::new(1),
          batch: 1,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort_tok,
        },
      )
      .await
      .err()
      .ok_or("aborted backfill must fail")?;
    assert!(matches!(err, DdlError::Timeout(TimeoutKind::Statement)));

    // 2. Complete inside a savepoint, then roll back the savepoint and rebuild with the same name.
    txn.savepoint("sp_idx")?;
    let live_abort = AbortSource::new().token();
    let report = executor
      .create_index_in_txn(
        &mut txn,
        TxnIndexReq {
          meta: &meta,
          index: index.clone(),
          handle_col: ColId::new(1),
          batch: 1,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &live_abort,
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 2);
    txn.rollback_to_savepoint("sp_idx").await?;

    // Descriptor and index entries inside `txn` overlay were undone by savepoint rollback.
    let obj = obj_key(ORG_ID, DB_ID, SCHEMA_ID, 12);
    let raw_after_sp = txn.get(&obj).await?.ok_or("missing table in txn")?;
    let (meta_after_sp, ..) = TableMeta::decode_with_ext_epoch(&raw_after_sp)?;
    assert!(meta_after_sp.index(index_id).is_none());

    // Rebuild with the exact same name and commit.
    let rebuilt = executor
      .create_index_in_txn(
        &mut txn,
        TxnIndexReq {
          meta: &meta_after_sp,
          index: IndexMeta::new(
            IndexId::new(121),
            "idx_same_name",
            FIRST_USER_OID + 121,
            vec![ColId::new(2)],
          ),
          handle_col: ColId::new(1),
          batch: 1,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &live_abort,
        },
      )
      .await?;
    assert_eq!(rebuilt.backfilled_n, 2);
    txn.commit().await?;

    let committed = load_table(&kv, ORG_ID, DB_ID, SCHEMA_ID, 12, TimeoutBudget::empty())
      .await?
      .ok_or("table missing")?;
    let rebuilt_idx = committed
      .index(IndexId::new(121))
      .expect("rebuilt index 121 must be published");
    assert_eq!(rebuilt_idx.state, IndexState::Public);
    assert!(committed.index(index_id).is_none());
    let read_store = TableStore::new(committed.clone(), ColId::new(1))?;
    let mut reader = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let entries = read_store
      .scan_index(&mut reader, rebuilt_idx, (None, None), 10, false)
      .await?;
    reader.rollback().await?;
    assert_eq!(entries.len(), 2);
    Ok(())
  })
}
