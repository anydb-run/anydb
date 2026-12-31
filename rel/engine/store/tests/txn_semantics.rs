//! Isolation, lock-strength, savepoint, retry and assertion semantics.

use anydb_base::{
  ColId, DatabaseId, IndexId, LockStrength, LockWait, OrgId, OwnedDatum, RoleId, SchemaId, TableId,
  TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::KvErr;
use anydb_spi_type::SqlType;
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, TxnStateTag, row_prefix};
use hio::MockRuntime;
use ordkey::prefix_end;

type TestResult = Result<(), Error>;
type TxnResult = Result<SqlTxn<ScopedMemKvStore>, Error>;

async fn assert_shared_lock(
  cluster: &MockKvCluster,
  txn: &SqlTxn<ScopedMemKvStore>,
  key: &[u8],
) -> TestResult {
  assert_eq!(txn.held_lock_shared(key), Some(true));
  let mut other = begin(cluster, SqlTxnCfg::new().pessimistic()).await?;
  other
    .lock_key_li(&[key.to_vec()], LockStrength::Share, LockWait::NoWait)
    .await?;
  let _ = other.rollback().await;
  let mut writer = begin(cluster, SqlTxnCfg::new().pessimistic()).await?;
  let res = writer
    .lock_key_li(&[key.to_vec()], LockStrength::Update, LockWait::NoWait)
    .await;
  let _ = writer.rollback().await;
  assert!(matches!(res, Err(Error::LockUnavailable(_))), "{res:?}");
  Ok(())
}

async fn assert_exclusive_lock(
  cluster: &MockKvCluster,
  txn: &SqlTxn<ScopedMemKvStore>,
  key: &[u8],
) -> TestResult {
  assert_eq!(txn.held_lock_shared(key), Some(false));
  let mut other = begin(cluster, SqlTxnCfg::new().pessimistic()).await?;
  let res = other
    .lock_key_li(&[key.to_vec()], LockStrength::Share, LockWait::NoWait)
    .await;
  let _ = other.rollback().await;
  assert!(matches!(res, Err(Error::LockUnavailable(_))), "{res:?}");
  Ok(())
}

async fn assert_unlocked(cluster: &MockKvCluster, key: &[u8]) -> TestResult {
  let mut other = begin(cluster, SqlTxnCfg::new().pessimistic()).await?;
  other
    .lock_key_li(&[key.to_vec()], LockStrength::Update, LockWait::NoWait)
    .await?;
  other.rollback().await
}

const PHYS_TABLE_ID: i64 = 4096;

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: PHYS_TABLE_ID,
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

fn unique_meta() -> TableMeta {
  let mut meta = table_meta();
  let mut index = IndexMeta::new(
    IndexId::new(7),
    "uq_name",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  );
  index.unique = true;
  meta.index_li.push(index);
  meta
}

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn null_row(id: i64) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Null),
  ]
}

async fn begin(cluster: &MockKvCluster, cfg: SqlTxnCfg) -> TxnResult {
  let store = cluster.scoped_by_name("anydb")?;
  let mut txn = SqlTxn::begin(store, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

fn serial_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

#[test]
fn pessimistic_serializable_rejects_write_skew() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut left = begin(&cluster, cfg.clone()).await?;
    let mut right = begin(&cluster, cfg).await?;
    for key in [b"row-1".as_slice(), b"row-2"] {
      left.get(key).await?;
      right.get(key).await?;
    }
    left.put(b"row-2", b"left")?;
    right.put(b"row-1", b"right")?;
    left.commit().await?;
    let err = right
      .commit()
      .await
      .err()
      .ok_or(Error::Unsupported("expected write skew"))?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(matches!(err, Error::Serialization(_)));
    Ok(())
  }))
}

#[test]
fn savepoint_restores_outer_shared_lock_after_exclusive_upgrade() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Share,
        LockWait::Block,
      )
      .await?;
    assert_shared_lock(&cluster, &txn, b"shared-key").await?;

    txn.savepoint("upgrade")?;
    txn
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_exclusive_lock(&cluster, &txn, b"shared-key").await?;

    let report = txn.rollback_to_savepoint("upgrade").await?;
    assert_eq!(report.released_lock_n, 1);
    assert_eq!(txn.first_locked_depth(b"shared-key"), Some(0));
    assert_shared_lock(&cluster, &txn, b"shared-key").await?;

    txn.put(b"payload", b"v")?;
    txn.commit().await?;
    Ok(())
  }))
}

#[test]
fn shared_relock_keeps_outer_exclusive_lock_after_inner_upgrade() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    // Storage never downgrades an exclusive lock, so this shared re-lock must
    // not change the local mode of the outer key.
    txn
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Share,
        LockWait::Block,
      )
      .await?;
    txn.savepoint("inner")?;
    txn
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    let report = txn.rollback_to_savepoint("inner").await?;
    // The outer exclusive lock survives, so nothing is released or downgraded.
    assert_eq!(report.released_lock_n, 0);
    assert_eq!(txn.first_locked_depth(b"outer-key"), Some(0));
    assert_exclusive_lock(&cluster, &txn, b"outer-key").await?;
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn inner_shared_relock_keeps_the_upgrade_and_downgrades_on_rollback() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Share,
        LockWait::Block,
      )
      .await?;
    txn.savepoint("inner")?;
    txn
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    // The shared re-lock after an upgrade must not be recorded as a downgrade,
    // otherwise the rollback cannot restore the outer shared strength.
    txn
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Share,
        LockWait::Block,
      )
      .await?;
    let report = txn.rollback_to_savepoint("inner").await?;
    assert_eq!(report.released_lock_n, 1);
    assert_eq!(txn.first_locked_depth(b"outer-key"), Some(0));
    assert_shared_lock(&cluster, &txn, b"outer-key").await?;
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn released_inner_savepoint_keeps_outer_exclusive_lock() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new().pessimistic();
    let mut txn = begin(&cluster, cfg.clone()).await?;
    txn
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    txn.savepoint("s1")?;
    // A shared re-lock inside the subtransaction must not downgrade the undo
    // log entry that carries the outer exclusive mode.
    txn
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Share,
        LockWait::Block,
      )
      .await?;
    txn.release_savepoint("s1")?;
    txn.savepoint("s2")?;
    txn
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    let report = txn.rollback_to_savepoint("s2").await?;
    // The outer exclusive lock survives, so nothing is released or downgraded.
    assert_eq!(report.released_lock_n, 0);
    assert_eq!(txn.first_locked_depth(b"outer-key"), Some(0));
    assert_exclusive_lock(&cluster, &txn, b"outer-key").await?;

    // The preserved lock still excludes a concurrent `FOR UPDATE`.
    let mut other = begin(&cluster, cfg).await?;
    let err = other
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await
      .err()
      .ok_or(Error::Unsupported("expected exclusive conflict"))?;
    assert_eq!(err.sqlstate(), "55P03");
    other.rollback().await?;
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn failed_outer_key_relock_blocks_innermost_savepoint_rollback() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new().pessimistic();
    let mut owner = begin(&cluster, cfg.clone()).await?;
    let mut other = begin(&cluster, cfg).await?;
    for txn in [&mut owner, &mut other] {
      txn
        .lock_key_li(
          &[b"shared-key".to_vec()],
          LockStrength::Share,
          LockWait::Block,
        )
        .await?;
    }
    owner.savepoint("inner")?;
    // The failed upgrade re-locks an outer key, which may release it even
    // though the client-side lock set still lists it.
    let err = owner
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await
      .err()
      .ok_or(Error::Unsupported("expected lock failure"))?;
    assert_eq!(err.sqlstate(), "55P03");
    assert_eq!(owner.state_tag(), TxnStateTag::Failed);
    let err = owner
      .rollback_to_savepoint("inner")
      .await
      .err()
      .ok_or(Error::Unsupported("expected lost outer lock"))?;
    assert_eq!(err.sqlstate(), "40001");
    assert_eq!(owner.state_tag(), TxnStateTag::Failed);
    assert_eq!(owner.first_locked_depth(b"shared-key"), Some(0));
    owner.rollback().await?;
    other.rollback().await?;
    Ok(())
  }))
}

#[test]
fn failed_outer_key_relock_blocks_outer_savepoint_rollback() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new().pessimistic();
    let mut owner = begin(&cluster, cfg.clone()).await?;
    let mut other = begin(&cluster, cfg).await?;
    for txn in [&mut owner, &mut other] {
      txn
        .lock_key_li(
          &[b"shared-key".to_vec()],
          LockStrength::Share,
          LockWait::Block,
        )
        .await?;
    }
    owner.savepoint("outer")?;
    owner.savepoint("inner")?;
    let err = owner
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await
      .err()
      .ok_or(Error::Unsupported("expected lock failure"))?;
    assert_eq!(err.sqlstate(), "55P03");
    // Rolling back an outer savepoint while the current depth is deeper must
    // still observe the lost outer lock.
    let err = owner
      .rollback_to_savepoint("outer")
      .await
      .err()
      .ok_or(Error::Unsupported("expected lost outer lock"))?;
    assert_eq!(err.sqlstate(), "40001");
    assert_eq!(owner.depth(), 2);
    assert_eq!(owner.state_tag(), TxnStateTag::Failed);
    owner.rollback().await?;
    other.rollback().await?;
    Ok(())
  }))
}

#[test]
fn rollback_past_outer_lock_clears_lost_flag() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new().pessimistic();
    let mut owner = begin(&cluster, cfg.clone()).await?;
    let mut other = begin(&cluster, cfg).await?;
    // The only pessimistic lock is acquired inside `s1` (depth 1), so no
    // depth-0 lock exists.
    owner.savepoint("s1")?;
    owner
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Share,
        LockWait::Block,
      )
      .await?;
    other
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Share,
        LockWait::Block,
      )
      .await?;
    owner.savepoint("s2")?;
    // Re-locking an outer key fails and records a potential outer lock loss.
    let err = owner
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await
      .err()
      .ok_or(Error::Unsupported("expected lock failure"))?;
    assert_eq!(err.sqlstate(), "55P03");

    // Rolling back to `s1` drops every lock, so the recorded loss is stale.
    owner.rollback_to_savepoint("s1").await?;
    assert_eq!(owner.state_tag(), TxnStateTag::Active);
    assert_eq!(owner.first_locked_depth(b"shared-key"), None);

    owner
      .lock_key_li(
        &[b"new-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    owner.savepoint("s3")?;
    owner
      .lock_key_li(
        &[b"inner-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    let report = owner.rollback_to_savepoint("s3").await?;
    assert_eq!(report.released_lock_n, 1);
    assert_eq!(owner.first_locked_depth(b"inner-key"), None);
    assert_eq!(owner.first_locked_depth(b"new-key"), Some(1));
    assert_eq!(owner.state_tag(), TxnStateTag::Active);
    owner.rollback().await?;
    other.rollback().await?;
    Ok(())
  }))
}

#[test]
fn read_error_marks_the_transaction_failed() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new().with_isolation(IsolationLevel::ReadCommitted);
    let mut txn = begin(&cluster, cfg).await?;
    let err = txn
      .scan_reverse(b"a", b"", 10)
      .await
      .err()
      .ok_or(Error::Unsupported("expected read failure"))?;
    assert_eq!(err.sqlstate(), "0A000");
    assert_eq!(txn.state_tag(), TxnStateTag::Failed);
    // A failed read rejects later statements, mirroring the snapshot path.
    let err = txn
      .get(b"a")
      .await
      .err()
      .ok_or(Error::Unsupported("expected failed transaction"))?;
    assert_eq!(err.sqlstate(), "25P02");
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn savepoint_rollback_releases_each_key_once() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn
      .lock_key_li(
        &[b"outer-a".to_vec(), b"outer-b".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    txn.savepoint("s")?;
    for _ in 0..3 {
      txn
        .lock_key_li(
          &[b"inner-a".to_vec(), b"inner-b".to_vec()],
          LockStrength::Update,
          LockWait::Block,
        )
        .await?;
    }
    let report = txn.rollback_to_savepoint("s").await?;
    assert_eq!(report.released_lock_n, 2);
    assert_eq!(txn.first_locked_depth(b"outer-a"), Some(0));
    assert_eq!(txn.first_locked_depth(b"outer-b"), Some(0));
    assert_eq!(txn.first_locked_depth(b"inner-a"), None);
    assert_exclusive_lock(&cluster, &txn, b"outer-a").await?;
    assert_unlocked(&cluster, b"inner-a").await?;
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn read_committed_refreshes_after_repeated_commits() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    assert!(SqlTxnCfg::new().enable_rc_check_ts);
    let cfg = SqlTxnCfg::new()
      .with_isolation(IsolationLevel::ReadCommitted)
      .with_rc_check_ts(true);
    let mut reader = begin(&cluster, cfg).await?;
    for round in 0..3_u8 {
      let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
      writer.put(b"hot", &[round])?;
      writer.commit().await?;
      // Every new statement refreshes its snapshot to the latest commit.
      let value = reader.get(b"hot").await?;
      assert_eq!(value, Some(vec![round]));
    }
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn read_committed_scan_pages_share_one_statement_snapshot() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    for index in 0..2_100_u32 {
      writer.put(format!("p{index:04}").as_bytes(), b"old")?;
    }
    writer.commit().await?;

    let cfg = SqlTxnCfg::new()
      .with_isolation(IsolationLevel::ReadCommitted)
      .with_rc_check_ts(true);
    let mut reader = begin(&cluster, cfg).await?;
    reader.begin_stmt_snapshot().await?;
    let first = reader.scan(b"p", b"q", 3_000).await?;
    assert_eq!(first.len(), 2_100);

    // A commit inside the same statement must not tear the second page sweep.
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    writer.put(b"p9999", b"late")?;
    writer.commit().await?;
    let pinned = reader.scan(b"p", b"q", 3_000).await?;
    assert_eq!(pinned.len(), 2_100);
    assert!(pinned.iter().all(|(key, _)| key.as_slice() != b"p9999"));

    reader.end_stmt_snapshot().await;
    let refreshed = reader.scan(b"p", b"q", 3_000).await?;
    assert_eq!(refreshed.len(), 2_101);
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn insert_asserts_not_exist_on_row_and_unique_index() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(unique_meta(), ColId::new(1))?;

    let mut first = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut first, &Handle::Int(1), &row(1, "u"))?;
    first.commit().await?;

    // A second row with the same unique value must be rejected.
    let mut duplicate_index = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut duplicate_index, &Handle::Int(2), &row(2, "u"))?;
    let err = duplicate_index
      .commit()
      .await
      .err()
      .ok_or(Error::Unsupported("expected unique conflict"))?;
    assert_eq!(err.sqlstate(), "23505");
    assert!(matches!(err, Error::Kv(KvErr::AlreadyExists)), "{err:?}");
    duplicate_index.rollback().await?;

    // The primary row key itself is protected as well.
    let mut duplicate_row = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut duplicate_row, &Handle::Int(1), &row(1, "other"))?;
    let err = duplicate_row
      .commit()
      .await
      .err()
      .ok_or(Error::Unsupported("expected row conflict"))?;
    assert_eq!(err.sqlstate(), "23505");
    assert!(matches!(err, Error::Kv(KvErr::AlreadyExists)), "{err:?}");
    duplicate_row.rollback().await?;
    Ok(())
  }))
}

#[test]
fn null_unique_index_entries_stay_non_conflicting() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = unique_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    for id in [3_i64, 4] {
      let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
      store.insert(&mut txn, &Handle::Int(id), &null_row(id))?;
      txn.commit().await?;
    }
    // Both rows and their NULL unique index entries must coexist on read-back.
    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let pair_li = store
      .scan(&mut reader, None, None, 10, &[ColId::new(1), ColId::new(2)])
      .await?;
    let index_li = store
      .scan_index(&mut reader, &meta.index_li[0], (None, None), 10, false)
      .await?;
    reader.rollback().await?;
    let row_li = pair_li
      .into_iter()
      .map(|(_, col_li)| col_li)
      .collect::<Vec<_>>();
    assert_eq!(row_li, vec![null_row(3), null_row(4)]);
    assert_eq!(index_li.len(), 2);
    Ok(())
  }))
}

#[test]
fn direct_serializable_scan_tracks_the_table_epoch() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let begin_key = row_prefix(PHYS_TABLE_ID);
    let end_key = prefix_end(&begin_key).ok_or(Error::Unsupported("missing upper bound"))?;
    let mut reader = begin(&cluster, serial_cfg()).await?;
    // Under r19k2, serializable user-table scans require explicit descriptor scope.
    let err = reader
      .scan(&begin_key, &end_key, 100)
      .await
      .expect_err("unscoped serializable user-table scan must fail");
    assert!(matches!(err, Error::Unsupported(_)));
    let mut reader2 = begin(&cluster, serial_cfg()).await?;
    let empty = store
      .scan(&mut reader2, None, None, 100, &[ColId::new(1)])
      .await?;
    assert!(empty.is_empty());

    let mut writer = begin(&cluster, serial_cfg()).await?;
    store.insert(&mut writer, &Handle::Int(1), &row(1, "alpha"))?;
    writer.commit().await?;

    let err = reader2
      .commit()
      .await
      .err()
      .ok_or(Error::Unsupported("expected predicate conflict"))?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  }))
}

#[test]
fn base_depth_write_keeps_no_undo_log_across_a_savepoint() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    txn.put(b"base", b"outer")?;
    txn.savepoint("inner")?;
    txn.put(b"base", b"inner")?;
    txn.put(b"only-inner", b"v")?;
    txn.release_savepoint("inner")?;
    // Releasing retags the subtransaction write onto the base depth; the
    // base entry itself keeps depth zero and is never cloned into an undo log.
    let entry_li = txn
      .overlay()
      .and_then(|overlay| overlay.get(b"base".as_slice()))
      .ok_or(Error::CorruptRow("missing base key"))?;
    let last = entry_li
      .last()
      .ok_or(Error::CorruptRow("empty base stack"))?;
    assert_eq!(last.depth, 0);
    assert_eq!(last.value.as_deref(), Some(b"inner".as_slice()));
    assert_eq!(
      txn
        .overlay()
        .and_then(|overlay| overlay.get(b"only-inner".as_slice()))
        .and_then(|stack| stack.last())
        .map(|entry| entry.depth),
      Some(0)
    );
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn rc_range_scan_over_own_lock_reads_the_leader() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::ReadCommitted)
      .with_rc_check_ts(true);
    let mut txn = begin(&cluster, cfg).await?;
    txn.put(b"locked", b"mine")?;
    txn
      .get_for_update(b"locked", LockStrength::Update, LockWait::Block)
      .await?;

    let pair_li = txn.scan(b"locked", b"lockee", 10).await?;
    assert_eq!(pair_li, vec![(b"locked".to_vec(), b"mine".to_vec())]);

    let pair_li = txn.scan(b"other", b"other.", 10).await?;
    assert!(pair_li.is_empty());
    txn.rollback().await?;
    Ok(())
  }))
}
