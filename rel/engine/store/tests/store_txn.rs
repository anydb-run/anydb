//! Transaction-level store behaviour: savepoint, locking, SSI and pipelined
//! DML.

use std::{
  error,
  time::{Duration, Instant},
};

use anydb_base::{ColId, IndexId, LockStrength, LockWait, OwnedDatum, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, IndexMeta, TableMeta};
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{CdcCursor, CdcSource, KvErr};
use anydb_store::{
  Error, IsolationLevel, ScanScope, SqlTxn, SqlTxnCfg, TableStore, TxnDdlPolicy, TxnStateTag,
  row_prefix,
};
use hio::MockRuntime;
use ordkey::prefix_end;

mod support;

use support::{TestResult, begin, table_meta};

fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

fn indexed_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.index_li.push(IndexMeta::new(
    IndexId::new(7),
    "idx",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  ));
  meta
}

fn unique_meta() -> TableMeta {
  let mut meta = indexed_meta();
  meta.index_li[0].unique = true;
  meta
}

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

#[test]
fn savepoint_rolls_back_only_new_lock_and_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn
      .lock_key_li(&[b"row-a".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(txn.first_locked_depth(b"row-a"), Some(0));
    txn.savepoint("s1")?;
    txn
      .lock_key_li(&[b"row-b".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(txn.first_locked_depth(b"row-b"), Some(1));
    txn.put(b"row-a", b"a-new")?;
    txn.put(b"row-b", b"b-new")?;
    txn.notify(b"payload".to_vec())?;
    assert_eq!(cluster.store().active_lock_cnt(), 2);

    let mut probe = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    assert!(
      probe
        .lock_key_li(&[b"row-b".to_vec()], LockStrength::Update, LockWait::NoWait)
        .await
        .is_err()
    );
    probe.rollback().await?;

    let report = txn.rollback_to_savepoint("s1").await?;
    assert_eq!(report.released_lock_n, 1);
    assert_eq!(report.removed_write_n, 2);
    assert_eq!(report.removed_notice_n, 1);
    assert_eq!(txn.state_tag(), TxnStateTag::Active);
    assert_eq!(txn.first_locked_depth(b"row-a"), Some(0));
    assert_eq!(txn.first_locked_depth(b"row-b"), None);
    assert_eq!(cluster.store().active_lock_cnt(), 1);

    let mut probe2 = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    assert!(
      probe2
        .lock_key_li(&[b"row-a".to_vec()], LockStrength::Update, LockWait::NoWait)
        .await
        .is_err()
    );
    probe2.rollback().await?;

    let mut probe3 = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    probe3
      .lock_key_li(&[b"row-b".to_vec()], LockStrength::Update, LockWait::NoWait)
      .await?;
    probe3.rollback().await?;

    assert!(txn.notice_li().is_empty());
    assert!(txn.overlay().is_none_or(|overlay| overlay.is_empty()));
    txn.rollback().await?;
    assert_eq!(cluster.store().active_lock_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn release_savepoint_merges_lock_into_parent_depth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn.savepoint("s1")?;
    txn
      .lock_key_li(&[b"row-c".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(txn.first_locked_depth(b"row-c"), Some(1));
    txn.release_savepoint("s1")?;
    assert_eq!(txn.depth(), 0);
    assert_eq!(txn.first_locked_depth(b"row-c"), Some(0));
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn failed_state_rejects_everything_but_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn.savepoint("s1")?;
    txn.put(b"k", b"v")?;
    txn.mark_failed();
    assert_eq!(txn.state_tag(), TxnStateTag::Failed);
    assert_eq!(txn.state_tag().as_char(), 'E');
    let err = txn.get(b"k").await.err().ok_or("expected failure")?;
    assert_eq!(err.sqlstate(), "25P02");
    let err = txn.put(b"k", b"v2").err().ok_or("expected failure")?;
    assert_eq!(err.sqlstate(), "25P02");
    txn.rollback_to_savepoint("s1").await?;
    assert_eq!(txn.state_tag(), TxnStateTag::Active);
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn nowait_skip_locked_and_for_share_upgrade() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut holder = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    holder
      .lock_key_li(&[b"row-1".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;

    let mut waiter = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let err = waiter
      .lock_key_li(&[b"row-1".to_vec()], LockStrength::Update, LockWait::NoWait)
      .await
      .err()
      .ok_or("expected a lock error")?;
    assert_eq!(err.sqlstate(), "55P03");
    waiter.rollback().await?;

    let mut skipper = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let acquired = skipper
      .lock_key_li(
        &[b"row-1".to_vec(), b"row-2".to_vec()],
        LockStrength::Update,
        LockWait::SkipLocked,
      )
      .await?;
    assert_eq!(acquired, vec![b"row-2".to_vec()]);
    assert_eq!(skipper.first_locked_depth(b"row-1"), None);
    assert_eq!(skipper.first_locked_depth(b"row-2"), Some(0));
    // Both `holder` (`row-1`) and `skipper` (`row-2`) own exactly one key lock.
    assert_eq!(cluster.store().active_lock_cnt(), 2);
    let mut probe = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    assert!(
      probe
        .lock_key_li(&[b"row-2".to_vec()], LockStrength::Update, LockWait::NoWait)
        .await
        .is_err()
    );
    probe.rollback().await?;

    let mut sharer = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let acquired = sharer
      .lock_key_li(&[b"row-3".to_vec()], LockStrength::Share, LockWait::Block)
      .await?;
    assert_eq!(acquired, vec![b"row-3".to_vec()]);
    assert_eq!(sharer.first_locked_depth(b"row-3"), Some(0));
    sharer.rollback().await?;
    skipper.rollback().await?;
    holder.rollback().await?;
    Ok(())
  }))
}

#[test]
fn for_share_locks_coexist_and_exclude_for_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut left = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let mut right = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    left
      .lock_key_li(&[b"share-1".to_vec()], LockStrength::Share, LockWait::Block)
      .await?;
    right
      .lock_key_li(
        &[b"share-1".to_vec()],
        LockStrength::KeyShare,
        LockWait::Block,
      )
      .await?;
    // Shared locks coexist, so both holders block exclusive locking until both roll back.
    assert_eq!(cluster.store().active_lock_cnt(), 1);

    let mut writer = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let err = writer
      .lock_key_li(
        &[b"share-1".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await
      .err()
      .ok_or("FOR UPDATE must conflict with shared holders")?;
    assert_eq!(err.sqlstate(), "55P03");

    left.rollback().await?;
    assert_eq!(cluster.store().active_lock_cnt(), 1);
    assert!(
      writer
        .lock_key_li(
          &[b"share-1".to_vec()],
          LockStrength::Update,
          LockWait::NoWait,
        )
        .await
        .is_err()
    );
    right.rollback().await?;
    assert_eq!(cluster.store().active_lock_cnt(), 0);
    // Once every shared holder is gone, the exclusive lock succeeds.
    let mut writer = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    writer
      .lock_key_li(
        &[b"share-1".to_vec()],
        LockStrength::NoKeyUpdate,
        LockWait::NoWait,
      )
      .await?;
    writer.rollback().await?;
    Ok(())
  }))
}

#[test]
fn point_write_skew_passes_rr_and_fails_serializable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let rr = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::RepeatableRead);
    let mut left = begin(&cluster, rr.clone()).await?;
    let mut right = begin(&cluster, rr.clone()).await?;
    left.get(b"row-1").await?;
    left.get(b"row-2").await?;
    right.get(b"row-1").await?;
    right.get(b"row-2").await?;
    left.put(b"row-2", b"left")?;
    right.put(b"row-1", b"right")?;
    left.commit().await?;
    right.commit().await?;

    let cluster = MockKvCluster::new();
    let serial = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut left = begin(&cluster, serial.clone()).await?;
    let mut right = begin(&cluster, serial.clone()).await?;
    left.get(b"row-1").await?;
    left.get(b"row-2").await?;
    right.get(b"row-1").await?;
    right.get(b"row-2").await?;
    left.put(b"row-2", b"left")?;
    right.put(b"row-1", b"right")?;
    left.commit().await?;
    let err = right.commit().await.err().ok_or("expected write skew")?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(matches!(err, Error::Serialization(_)));
    Ok(())
  }))
}

#[test]
fn predicate_epoch_rejects_serializable_range_write_skew() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    for isolation in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
      let cluster = MockKvCluster::new();
      let store = TableStore::new(table_meta(), ColId::new(1))?;
      let cfg = SqlTxnCfg::new().optimistic().with_isolation(isolation);
      let projection = [ColId::new(1)];
      let mut left = begin(&cluster, cfg.clone()).await?;
      let mut right = begin(&cluster, cfg.clone()).await?;
      store.scan(&mut left, None, None, 100, &projection).await?;
      store.scan(&mut right, None, None, 100, &projection).await?;
      store.insert(&mut left, &Handle::Int(1), &row_a())?;
      store.insert(
        &mut right,
        &Handle::Int(2),
        &[
          (ColId::new(1), OwnedDatum::Int8(2)),
          (ColId::new(2), OwnedDatum::Text("beta".into())),
        ],
      )?;
      left.commit().await?;
      let outcome = right.commit().await;
      if isolation.is_serializable() {
        let err = outcome.err().ok_or("expected predicate conflict")?;
        assert_eq!(err.sqlstate(), "40001");
      } else {
        outcome?;
      }
    }
    Ok(())
  }))
}

#[test]
fn mode_b_unsigned_handle_scan_tracks_the_table_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    // A common handle can start with `0x04`; scanning that prefix must track
    // the table range epoch and catch intersecting writes without falsely
    // conflicting on a disjoint handle like `Handle::Int(1)`.
    let mut begin_key = row_prefix(4096);
    begin_key.extend_from_slice(&[0x04, 0, 0, 0, 0, 0, 0, 0, 77]);
    let end_key = prefix_end(&begin_key).ok_or("missing upper bound")?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let mut disjoint_reader = begin(&cluster, cfg.clone()).await?;
    let hit_li = disjoint_reader
      .scan_in_scope(
        ScanScope::Table {
          phys_table_id: 4096,
        },
        (&begin_key, &end_key),
        10,
        false,
      )
      .await?;
    assert!(hit_li.is_empty());
    let mut disjoint_writer = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut disjoint_writer, &Handle::Int(1), &row_a())?;
    disjoint_writer.commit().await?;
    disjoint_reader.commit().await?;

    let mut reader = begin(&cluster, cfg.clone()).await?;
    let hit_li = reader
      .scan_in_scope(
        ScanScope::Table {
          phys_table_id: 4096,
        },
        (&begin_key, &end_key),
        10,
        false,
      )
      .await?;
    assert!(hit_li.is_empty());

    let mut writer = begin(&cluster, cfg).await?;
    let mut intersecting_key = begin_key.clone();
    intersecting_key.push(b'k');
    writer.put(&intersecting_key, b"v")?;
    writer.note_table_write(4096, &intersecting_key);
    writer.commit().await?;

    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected predicate conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  }))
}

#[test]
fn txn_source_marks_replication_and_pipelined_flush_blocks_savepoint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new().optimistic().with_txn_source(1);
    assert_eq!(cfg.txn_source, 1);
    assert_eq!(SqlTxnCfg::new().with_txn_source(0x100).txn_source, 0x100);
    assert_eq!(
      SqlTxnCfg::new().with_txn_source(u64::MAX).txn_source,
      u64::MAX
    );
    let mut txn = begin(&cluster, cfg.clone()).await?;
    txn.put(b"repl", b"value")?;
    txn.commit().await?;
    let scoped = cluster.scoped_by_name("anydb")?;
    let page = scoped.poll_cdc(CdcCursor::ZERO, 16, None).await?;
    assert!(
      page
        .event_li
        .iter()
        .any(|ev| ev.key == b"repl" && ev.txn_source == 1)
    );

    let cluster = MockKvCluster::new();
    let mut bulk = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    for index in 0..5_u8 {
      bulk.put(&[b'k', index], &[index])?;
    }
    assert_eq!(bulk.flush_chunk().await?, 5);
    assert!(bulk.is_flushed());
    bulk.savepoint("late")?;
    let err = bulk
      .rollback_to_savepoint("late")
      .await
      .err()
      .ok_or("expected")?;
    assert_eq!(err.sqlstate(), "0A000");
    assert_eq!(bulk.state_tag(), TxnStateTag::Failed);
    bulk.rollback().await?;

    let mut committed = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    for index in 0..3_u8 {
      committed.put(&[b'c', index], &[index])?;
    }
    assert_eq!(committed.flush_chunk().await?, 3);
    committed.commit().await?;

    let cfg = SqlTxnCfg::new().pessimistic();
    let mut locked = begin(&cluster, cfg.clone()).await?;
    locked
      .lock_key_li(&[b"k0".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    locked.put(b"k1", b"x")?;
    let err = locked.flush_chunk().await.err().ok_or("expected")?;
    assert_eq!(err.sqlstate(), "0A000");
    locked.rollback().await?;
    Ok(())
  }))
}

#[test]
fn timeout_budget_maps_every_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let past = Instant::now() - Duration::from_millis(5);
    let case_li = [
      (TimeoutBudget::new(Some(past), None, None), "57014"),
      (TimeoutBudget::new(None, None, Some(past)), "55P03"),
      (TimeoutBudget::new(None, Some(past), None), "25P04"),
    ];
    for (budget, code) in case_li {
      let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
      txn.set_budget(budget);
      let err = txn.get(b"k").await.err().ok_or("expected timeout")?;
      assert_eq!(err.sqlstate(), code);
    }
    let cfg = SqlTxnCfg::new().with_idle_deadline(Some(past));
    let mut txn = begin(&cluster, cfg.clone()).await?;
    let err = txn.get(b"k").await.err().ok_or("expected idle timeout")?;
    assert_eq!(err.sqlstate(), "25P03");
    // A zero-copy default config leaves TSO-driven transactions untouched.
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    txn.put(b"k", b"v")?;
    txn.commit().await?;
    Ok(())
  }))
}

#[test]
fn scan_index_serializable_rejects_predicate_write_skew() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = indexed_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let serial = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut reader = begin(&cluster, serial.clone()).await?;
    let scanned = store
      .scan_index(&mut reader, &meta.index_li[0], (None, None), 100, false)
      .await?;
    assert!(scanned.is_empty());

    let mut writer = begin(&cluster, serial.clone()).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;
    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected predicate conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  }))
}

#[test]
fn lock_and_fetch_and_rc_check_ts_mode() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    writer.put(b"k1", b"v1")?;
    writer.put(b"k2", b"v2")?;
    writer.commit().await?;

    let mut locker = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let locked_val_li = locker
      .batch_get_for_update(
        &[b"k1".to_vec(), b"k2".to_vec(), b"missing".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_eq!(
      locked_val_li,
      vec![Some(b"v1".to_vec()), Some(b"v2".to_vec()), None]
    );
    locker.rollback().await?;

    let rc_cfg = SqlTxnCfg::new()
      .with_isolation(IsolationLevel::ReadCommitted)
      .with_rc_check_ts(true);
    let rc_txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, rc_cfg).await?;
    assert_eq!(rc_txn.isolation(), IsolationLevel::ReadCommitted);
    assert!(rc_txn.is_autocommit_read_pristine());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn read_committed_refreshes_each_statement_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let projection = [ColId::new(1), ColId::new(2)];
    // `RcCheckTs` deliberately retries with a newer timestamp when a commit
    // lands after the snapshot, so the pinned-statement assertions run with
    // the plain leader read.
    let cfg = SqlTxnCfg::new()
      .with_isolation(IsolationLevel::ReadCommitted)
      .with_rc_check_ts(false);
    let mut reader = begin(&cluster, cfg.clone()).await?;

    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;
    // The reader started before this commit and must still see it.
    assert!(
      store
        .get(&mut reader, &Handle::Int(1), &projection)
        .await?
        .is_some()
    );

    reader.begin_stmt_snapshot().await?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store
      .update(
        &mut writer,
        &Handle::Int(1),
        &[
          (ColId::new(1), OwnedDatum::Int8(1)),
          (ColId::new(2), OwnedDatum::Text("beta".into())),
        ],
      )
      .await?;
    writer.commit().await?;
    let pinned = store
      .get(&mut reader, &Handle::Int(1), &projection)
      .await?
      .ok_or("missing pinned row")?;
    assert_eq!(pinned[1].1, OwnedDatum::Text("alpha".into()));
    reader.end_stmt_snapshot().await;
    let refreshed = store
      .get(&mut reader, &Handle::Int(1), &projection)
      .await?
      .ok_or("missing refreshed row")?;
    assert_eq!(refreshed[1].1, OwnedDatum::Text("beta".into()));
    reader.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn read_only_serializable_point_and_range_commit_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut point = begin(&cluster, cfg.clone()).await?;
    point.get(b"row-1").await?;
    let outcome = point.commit().await?;
    assert_eq!(outcome.commit_ts, point.start_ts());

    let mut range = begin(&cluster, cfg.clone()).await?;
    range.scan(b"row", b"row~", 10).await?;
    let outcome = range.commit().await?;
    assert_eq!(outcome.commit_ts, range.start_ts());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn implicit_ddl_commit_restarts_and_returns_the_outcome() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    txn.put(b"pending", b"value")?;
    txn.notify(b"payload".to_vec())?;
    let outcome = txn
      .ddl_pre_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?
      .ok_or("missing pre-commit outcome")?;
    assert_eq!(outcome.notice_li.len(), 1);
    assert_eq!(txn.state_tag(), TxnStateTag::Active);
    // The restarted transaction accepts the DDL write and commits it.
    txn.put(b"ddl", b"x")?;
    let outcome = txn
      .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?
      .ok_or("missing post-commit outcome")?;
    assert!(outcome.commit_ts > 0);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);

    let mut pg = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(
      pg.ddl_pre_commit(TxnDdlPolicy::Transactional)
        .await?
        .is_none()
    );
    pg.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn unique_update_cannot_overwrite_another_rows_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(unique_meta(), ColId::new(1))?;
    {
      let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
      store.insert(&mut seed, &Handle::Int(1), &row(1, "alpha"))?;
      store.insert(&mut seed, &Handle::Int(2), &row(2, "beta"))?;
      seed.commit().await?;
    }
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    store
      .update(&mut txn, &Handle::Int(2), &row(2, "alpha"))
      .await?;
    let err = txn
      .commit()
      .await
      .expect_err("a unique value owned by another row must reject the update");
    assert!(matches!(err, Error::Kv(KvErr::AlreadyExists)), "{err:?}");
    assert_eq!(err.sqlstate(), "23505");
    Ok(())
  }))
}
