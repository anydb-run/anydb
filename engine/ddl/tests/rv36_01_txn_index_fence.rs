//! Regression tests for `RV36_01`:
//! - In-transaction `create_index_in_txn` must fence concurrent DML across
//!   `RepeatableRead`, `ReadCommitted`, and `Serializable` so a `Public` index
//!   never misses concurrently committed rows.
//! - Mid-backfill failure (e.g. `UniqueViolation` or `AbortToken` on page 2+)
//!   must roll back all partial index writes and usage deltas via an internal
//!   savepoint, leaving zero orphan keys or inflated usage in the caller's `SqlTxn`.

#[path = "rv36_01_txn_index_fence/abort_store.rs"]
mod abort_store;
#[path = "rv36_01_txn_index_fence/probe_wrap.rs"]
mod probe_wrap;
#[path = "rv36_01_txn_index_fence/rv56_tests.rs"]
mod rv56_tests;

use std::{cell::Cell, error, rc::Rc};

use abort_store::AbortOnSecondScanStore;
use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget, TimeoutKind,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, IndexState,
  ReplicaIdentity, TableMeta, db_key, obj_key, schema_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, Error as DdlError, TxnIndexReq, load_table,
};
use anydb_index::{EXPR_MAGIC, EXPR_VERSION, Handle, index_prefix};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::KvStore;
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, TxnStateTag};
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

fn lower_email_expr_raw() -> Vec<u8> {
  let mut raw = Vec::new();
  raw.extend_from_slice(&EXPR_MAGIC.to_le_bytes());
  raw.push(EXPR_VERSION);
  raw.extend_from_slice(&2_u32.to_le_bytes());
  raw.extend_from_slice(&1_u32.to_le_bytes());
  raw.push(17);
  raw.extend_from_slice(&2_u32.to_le_bytes());
  raw.push(29);
  raw.extend_from_slice(&5_u32.to_le_bytes());
  raw.extend_from_slice(b"lower");
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.extend_from_slice(&1_u32.to_le_bytes());
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.extend_from_slice(&1_u32.to_le_bytes());
  raw
}

fn insert_row<B: KvStore>(
  store: &TableStore,
  txn: &mut SqlTxn<B>,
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

fn overlay_index_key_count<B: KvStore>(
  txn: &SqlTxn<B>,
  phys_table_id: i64,
  index_id: IndexId,
) -> TestResult<usize> {
  let prefix = index_prefix(phys_table_id, index_id)?;
  Ok(txn.overlay().map_or(0, |overlay| {
    overlay
      .keys()
      .filter(|key| key.as_slice().starts_with(&prefix))
      .count()
  }))
}

#[test]
fn rv36_01_si_concurrent_insert_after_scan_conflicts_and_never_misses_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for unique in [false, true] {
      let cluster = MockKvCluster::new();
      let kv = cluster.scoped_by_name("anydb")?;
      seed_parent(&kv).await?;
      let table_id = if unique { 101 } else { 102 };
      let phys_id = if unique { 101_000 } else { 102_000 };
      let meta = table_meta(table_id, phys_id);
      let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
      executor.create_table(&meta, TimeoutBudget::empty()).await?;
      let store = TableStore::new(meta.clone(), ColId::new(1))?;

      let mut seed = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
      seed.set_write_xid(FIRST_NORMAL_TXID)?;
      insert_row(&store, &mut seed, 1, "first@example.com")?;
      seed.commit().await?;

      // Transaction A runs `create_index_in_txn` under default RepeatableRead and
      // pauses before commit.
      let mut txn_a = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
      assert_eq!(txn_a.isolation(), IsolationLevel::RepeatableRead);
      let index_id = IndexId::new(200);
      let mut index = IndexMeta::new(
        index_id,
        "idx_email_conc",
        FIRST_USER_OID + 200,
        vec![ColId::new(2)],
      );
      index.unique = unique;
      let abort = AbortSource::new().token();
      let report = executor
        .create_index_in_txn(
          &mut txn_a,
          TxnIndexReq {
            meta: &meta,
            index,
            handle_col: ColId::new(1),
            batch: 16,
          },
          DdlCall {
            budget: TimeoutBudget::empty(),
            abort: &abort,
          },
        )
        .await?;
      assert_eq!(report.backfilled_n, 1);

      // Transaction B inserts row 2 concurrently under default RepeatableRead and commits.
      let mut txn_b = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
      txn_b.set_write_xid(FIRST_NORMAL_TXID + 1)?;
      insert_row(&store, &mut txn_b, 2, "second@example.com")?;
      let b_res = txn_b.commit().await;

      let a_res = txn_a.commit().await;
      assert!(
        b_res.is_err() || a_res.is_err(),
        "concurrent DML and in-txn index publish under SI must not both commit (unique={unique})"
      );
      if let Err(err) = a_res {
        assert_eq!(err.sqlstate(), "40001");
      }

      // Either the index was aborted (absent from catalog) or it contains all committed rows.
      let committed = load_table(
        &kv,
        ORG_ID,
        DB_ID,
        SCHEMA_ID,
        table_id,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("table disappeared")?;
      let mut reader = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
      let read_store = TableStore::new(committed.clone(), ColId::new(1))?;
      let row_cnt = read_store
        .scan_raw_dir(&mut reader, (None, None), 100, false)
        .await?
        .len();
      if let Some(pub_idx) = committed.index(index_id) {
        assert_eq!(pub_idx.state, IndexState::Public);
        let idx_cnt = read_store
          .scan_index(&mut reader, pub_idx, (None, None), 100, false)
          .await?
          .len();
        assert_eq!(idx_cnt, row_cnt, "Public index missed committed rows");
      }
      reader.rollback().await?;
    }
    Ok(())
  })
}

#[test]
fn rv36_01_si_concurrent_update_and_reverse_commit_order_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let meta = table_meta(103, 103_000);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut seed = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    seed.set_write_xid(FIRST_NORMAL_TXID)?;
    insert_row(&store, &mut seed, 1, "one@example.com")?;
    seed.commit().await?;

    // Reverse order: A commits first, then B (opened before A committed) tries to commit.
    let mut txn_a = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let mut txn_b = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn_b.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    let abort = AbortSource::new().token();
    let index = IndexMeta::new(
      IndexId::new(201),
      "idx_rev",
      FIRST_USER_OID + 201,
      vec![ColId::new(2)],
    );
    executor
      .create_index_in_txn(
        &mut txn_a,
        TxnIndexReq {
          meta: &meta,
          index,
          handle_col: ColId::new(1),
          batch: 16,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await?;
    txn_a.commit().await?;

    insert_row(&store, &mut txn_b, 2, "two@example.com")?;
    let b_err = txn_b
      .commit()
      .await
      .err()
      .ok_or("stale writer committing after in-txn index publish must conflict")?;
    assert_eq!(b_err.sqlstate(), "40001");

    // Concurrent update while A is paused before commit must also conflict.
    let committed = load_table(&kv, ORG_ID, DB_ID, SCHEMA_ID, 103, TimeoutBudget::empty())
      .await?
      .ok_or("table missing")?;
    let store_v2 = TableStore::new(committed.clone(), ColId::new(1))?;
    let mut txn_a2 = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let index2 = IndexMeta::new(
      IndexId::new(202),
      "idx_upd_conc",
      FIRST_USER_OID + 202,
      vec![ColId::new(2)],
    );
    executor
      .create_index_in_txn(
        &mut txn_a2,
        TxnIndexReq {
          meta: &committed,
          index: index2,
          handle_col: ColId::new(1),
          batch: 16,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await?;

    let mut txn_u = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn_u.set_write_xid(FIRST_NORMAL_TXID + 2)?;
    store_v2
      .update(
        &mut txn_u,
        &Handle::Int(1),
        &[
          (ColId::new(1), OwnedDatum::Int8(1)),
          (
            ColId::new(2),
            OwnedDatum::Text("updated@example.com".into()),
          ),
        ],
      )
      .await?;
    let u_res = txn_u.commit().await;
    let a2_res = txn_a2.commit().await;
    assert!(u_res.is_err() || a2_res.is_err());
    if let Err(err) = a2_res {
      assert_eq!(err.sqlstate(), "40001");
    }
    Ok(())
  })
}

#[test]
fn rv36_01_read_committed_and_disjoint_dml_parallelism() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let meta = table_meta(104, 104_000);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    // Normal disjoint RepeatableRead inserts on the same table must still both succeed.
    let mut w1 = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let mut w2 = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    w1.set_write_xid(FIRST_NORMAL_TXID)?;
    w2.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    insert_row(&store, &mut w1, 1, "one@example.com")?;
    insert_row(&store, &mut w2, 2, "two@example.com")?;
    w1.commit().await?;
    w2.commit().await?;

    // ReadCommitted in-txn index build vs concurrent insert must conflict cleanly.
    let mut rc_a = SqlTxn::begin(
      kv.clone(),
      SqlTxnCfg::new().with_isolation(IsolationLevel::ReadCommitted),
    )
    .await?;
    let abort = AbortSource::new().token();
    executor
      .create_index_in_txn(
        &mut rc_a,
        TxnIndexReq {
          meta: &meta,
          index: IndexMeta::new(
            IndexId::new(203),
            "idx_rc",
            FIRST_USER_OID + 203,
            vec![ColId::new(2)],
          ),
          handle_col: ColId::new(1),
          batch: 16,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await?;

    let mut w3 = SqlTxn::begin(
      kv.clone(),
      SqlTxnCfg::new().with_isolation(IsolationLevel::ReadCommitted),
    )
    .await?;
    w3.set_write_xid(FIRST_NORMAL_TXID + 2)?;
    insert_row(&store, &mut w3, 3, "three@example.com")?;
    let w3_res = w3.commit().await;
    let rc_a_res = rc_a.commit().await;
    assert!(w3_res.is_err() || rc_a_res.is_err());
    if let Err(err) = rc_a_res {
      assert_eq!(err.sqlstate(), "40001");
    }
    Ok(())
  })
}

#[test]
fn rv36_01_mid_backfill_unique_violation_rolls_back_page_one_and_usage() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let meta = table_meta(105, 105_000);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut seed = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    seed.set_write_xid(FIRST_NORMAL_TXID)?;
    insert_row(&store, &mut seed, 1, "dup@example.com")?;
    insert_row(&store, &mut seed, 2, "mid@example.com")?;
    insert_row(&store, &mut seed, 3, "DUP@example.com")?;
    seed.commit().await?;

    // Outer transaction writes a row first so `before_write_byte > 0`.
    let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    insert_row(&store, &mut txn, 4, "outer@example.com")?;
    let before_usage = txn.usage_pending();
    assert!(before_usage.write_byte > 0);
    let before_depth = txn.depth();

    let index_id = IndexId::new(210);
    let mut index = IndexMeta::new(index_id, "idx_uniq_p2", FIRST_USER_OID + 210, Vec::new());
    index.unique = true;
    index.expr_raw = Some(lower_email_expr_raw());
    let abort = AbortSource::new().token();

    // `batch = 1` forces page 1 and page 2 to write before page 3 fails with UniqueViolation.
    let err = executor
      .create_index_in_txn(
        &mut txn,
        TxnIndexReq {
          meta: &meta,
          index,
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
      .ok_or("page 3 duplicate must fail")?;
    assert!(matches!(err, DdlError::UniqueViolation(id) if id == index_id.get()));

    assert_eq!(txn.state_tag(), TxnStateTag::Active);
    assert_eq!(txn.depth(), before_depth);
    assert_eq!(txn.usage_pending().write_byte, before_usage.write_byte);
    assert_eq!(
      txn.usage_pending().storage_byte_delta,
      before_usage.storage_byte_delta
    );
    assert_eq!(
      overlay_index_key_count(&txn, meta.phys_table_id, index_id)?,
      0,
      "partial index entries from earlier pages must be rolled back"
    );
    let obj = obj_key(ORG_ID, DB_ID, SCHEMA_ID, 105);
    let raw = txn.get(&obj).await?.ok_or("table descriptor missing")?;
    let (in_txn_meta, ..) = TableMeta::decode_with_ext_epoch(&raw)?;
    assert!(in_txn_meta.index(index_id).is_none());

    // Caller's outer transaction remains intact and commits row 4 without orphan index entries.
    txn.commit().await?;
    let committed = load_table(&kv, ORG_ID, DB_ID, SCHEMA_ID, 105, TimeoutBudget::empty())
      .await?
      .ok_or("table missing after commit")?;
    assert!(committed.index(index_id).is_none());
    let mut reader = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let rows = store
      .scan_raw_dir(&mut reader, (None, None), 100, false)
      .await?;
    assert_eq!(rows.len(), 4);
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn rv36_01_mid_backfill_abort_on_second_page_rolls_back_page_one_and_usage() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let base_kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&base_kv).await?;
    let meta = table_meta(106, 106_000);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let abort_src = Rc::new(AbortSource::new());
    let wrapped_kv = AbortOnSecondScanStore {
      inner: base_kv.clone(),
      row_prefix: store.row_prefix(),
      scan_cnt: Rc::new(Cell::new(0)),
      abort_src: Rc::clone(&abort_src),
    };
    let executor = DdlExecutor::new(wrapped_kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;

    let mut seed = SqlTxn::begin(base_kv.clone(), SqlTxnCfg::new()).await?;
    seed.set_write_xid(FIRST_NORMAL_TXID)?;
    insert_row(&store, &mut seed, 1, "a@example.com")?;
    insert_row(&store, &mut seed, 2, "b@example.com")?;
    insert_row(&store, &mut seed, 3, "c@example.com")?;
    seed.commit().await?;

    let mut txn = SqlTxn::begin(wrapped_kv.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    insert_row(&store, &mut txn, 4, "outer@example.com")?;
    let before_usage = txn.usage_pending();
    assert!(before_usage.write_byte > 0);
    let before_depth = txn.depth();

    let index_id = IndexId::new(220);
    let index = IndexMeta::new(
      index_id,
      "idx_abort_p2",
      FIRST_USER_OID + 220,
      vec![ColId::new(2)],
    );
    let abort_tok = abort_src.token();
    let err = executor
      .create_index_in_txn(
        &mut txn,
        TxnIndexReq {
          meta: &meta,
          index,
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
      .ok_or("page 2 abort must fail")?;
    assert!(matches!(err, DdlError::Timeout(TimeoutKind::Statement)));

    assert_eq!(txn.state_tag(), TxnStateTag::Active);
    assert_eq!(txn.depth(), before_depth);
    assert_eq!(txn.usage_pending().write_byte, before_usage.write_byte);
    assert_eq!(
      txn.usage_pending().storage_byte_delta,
      before_usage.storage_byte_delta
    );
    assert_eq!(
      overlay_index_key_count(&txn, meta.phys_table_id, index_id)?,
      0
    );

    txn.commit().await?;
    let committed = load_table(
      &base_kv,
      ORG_ID,
      DB_ID,
      SCHEMA_ID,
      106,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("table missing after commit")?;
    assert!(committed.index(index_id).is_none());
    Ok(())
  })
}

#[test]
fn rv36_01_rejects_after_pipelined_flush() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let meta = table_meta(107, 107_000);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    insert_row(&store, &mut txn, 1, "flushed@example.com")?;
    txn.flush_chunk().await?;
    assert!(txn.is_flushed());

    let abort = AbortSource::new().token();
    let index_id = IndexId::new(230);
    let err = executor
      .create_index_in_txn(
        &mut txn,
        TxnIndexReq {
          meta: &meta,
          index: IndexMeta::new(
            index_id,
            "idx_flushed",
            FIRST_USER_OID + 230,
            vec![ColId::new(2)],
          ),
          handle_col: ColId::new(1),
          batch: 16,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await
      .err()
      .ok_or("pipelined flush must reject in-txn index backfill")?;
    assert!(matches!(err, DdlError::Unsupported(_)));
    assert_eq!(
      overlay_index_key_count(&txn, meta.phys_table_id, index_id)?,
      0
    );
    txn.commit().await?;
    Ok(())
  })
}

#[test]
fn rv36_01_si_writer_committed_before_create_index_call_conflicts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let meta = table_meta(108, 108_000);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut seed = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    seed.set_write_xid(FIRST_NORMAL_TXID)?;
    insert_row(&store, &mut seed, 1, "one@example.com")?;
    seed.commit().await?;

    // Transaction A opens under default RepeatableRead before Transaction B writes.
    let mut txn_a = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn_a.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    insert_row(&store, &mut txn_a, 10, "outer_a@example.com")?;
    let before_usage = txn_a.usage_pending();

    // Transaction B commits row 2 after A's snapshot start_ts, before A calls create_index_in_txn.
    let mut txn_b = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn_b.set_write_xid(FIRST_NORMAL_TXID + 2)?;
    insert_row(&store, &mut txn_b, 2, "two@example.com")?;
    txn_b.commit().await?;

    let index_id = IndexId::new(240);
    let abort = AbortSource::new().token();
    let err = executor
      .create_index_in_txn(
        &mut txn_a,
        TxnIndexReq {
          meta: &meta,
          index: IndexMeta::new(
            index_id,
            "idx_prior_writer",
            FIRST_USER_OID + 240,
            vec![ColId::new(2)],
          ),
          handle_col: ColId::new(1),
          batch: 16,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await
      .err()
      .ok_or("create_index_in_txn must reject stale SI snapshot missing prior committed row")?;
    assert_eq!(err.sqlstate(), "40001");
    assert_eq!(txn_a.state_tag(), TxnStateTag::Active);
    assert_eq!(txn_a.usage_pending().write_byte, before_usage.write_byte);
    assert_eq!(
      overlay_index_key_count(&txn_a, meta.phys_table_id, index_id)?,
      0
    );

    txn_a.commit().await?;
    let committed = load_table(&kv, ORG_ID, DB_ID, SCHEMA_ID, 108, TimeoutBudget::empty())
      .await?
      .ok_or("table missing")?;
    assert!(committed.index(index_id).is_none());
    Ok(())
  })
}
