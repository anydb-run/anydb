use core::slice::from_ref;
use std::{cell::Cell, rc::Rc};

use anydb_base::{ColId, LockStrength, LockWait, OwnedDatum};
use anydb_catalog::FIRST_NORMAL_TXID;
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, TxnStateTag};
use hio::MockRuntime;

use super::*;

#[test]
fn batch_get_for_update_isolation_reveals_or_rejects_newer_commit() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let key = b"iso-key".to_vec();
    let mut seeder = begin(&cluster, SqlTxnCfg::new()).await?;
    seeder.put(&key, b"old")?;
    seeder.commit().await?;

    let rc_cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::ReadCommitted);
    let mut rc = begin(&cluster, rc_cfg).await?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    writer.put(&key, b"new")?;
    writer.commit().await?;
    let value_li = rc
      .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(value_li, vec![Some(b"new".to_vec())]);
    rc.rollback().await?;

    for isolation in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
      let cfg = SqlTxnCfg::new().pessimistic().with_isolation(isolation);
      let mut reader = begin(&cluster, cfg).await?;
      let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
      let next_val = format!("newer-{isolation:?}");
      writer.put(&key, next_val.as_bytes())?;
      writer.commit().await?;
      let err = err_of(
        reader
          .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::Block)
          .await,
        "repeatable read and serializable must reject a newer commit",
      )?;
      assert_eq!(err.sqlstate(), "40001");
      assert_eq!(reader.state_tag(), TxnStateTag::Failed);
      reader.rollback().await?;
    }
    Ok(())
  }))
}

#[test]
fn serializable_skip_locked_commits_without_read_set_pollution() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut owner = begin(&cluster, cfg.clone()).await?;
    owner
      .get_for_update(&key_1, LockStrength::Update, LockWait::Block)
      .await?;
    owner.put(&key_1, b"updated")?;

    let mut reader = begin(&cluster, cfg).await?;
    let value_li = reader
      .batch_get_for_update(
        &[key_1.clone(), key_2.clone()],
        LockStrength::Update,
        LockWait::SkipLocked,
      )
      .await?;
    assert!(value_li[0].is_none(), "the owned key must be skipped");
    let free_raw = value_li[1]
      .as_deref()
      .ok_or(Error::Unsupported("the free key must be locked"))?;
    let free_aad = anydb_tuple::RowKeyAad::new(reader.keyspace_id(), &key_2);
    assert_eq!(
      store.decode(free_raw, &projection(), free_aad)?,
      row(2, "beta")
    );

    owner.commit().await?;
    reader.commit().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_shared_strengths_coexist() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let key = b"share-key".to_vec();
    let mut first = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let mut second = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    first
      .batch_get_for_update(from_ref(&key), LockStrength::Share, LockWait::Block)
      .await?;
    second
      .batch_get_for_update(from_ref(&key), LockStrength::KeyShare, LockWait::Block)
      .await?;
    assert_eq!(cluster.store().active_lock_cnt(), 1);

    let mut writer = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let err = err_of(
      writer
        .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::NoWait)
        .await,
      "an exclusive lock must conflict with shared holders",
    )?;
    assert_eq!(err.sqlstate(), "55P03");
    assert_eq!(writer.state_tag(), TxnStateTag::Failed);
    writer.rollback().await?;
    first.rollback().await?;
    second.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_savepoint_releases_inner_locks() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let outer = b"outer-batch".to_vec();
    let inner_1 = b"inner-batch-1".to_vec();
    let inner_2 = b"inner-batch-2".to_vec();
    txn
      .batch_get_for_update(from_ref(&outer), LockStrength::Update, LockWait::Block)
      .await?;
    txn.savepoint("s")?;
    txn
      .batch_get_for_update(
        &[inner_1.clone(), inner_2.clone()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    let report = txn.rollback_to_savepoint("s").await?;
    assert_eq!(report.released_lock_n, 2);
    assert_eq!(txn.first_locked_depth(&outer), Some(0));
    assert_eq!(txn.first_locked_depth(&inner_1), None);
    assert_eq!(txn.first_locked_depth(&inner_2), None);
    assert_key_locked(&cluster, &outer, true).await?;
    assert_key_locked(&cluster, &inner_1, false).await?;
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn failed_inner_batch_marks_the_outer_lock_lost() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new().pessimistic();
    let key = b"share-outer".to_vec();
    let mut owner = begin(&cluster, cfg.clone()).await?;
    let mut other = begin(&cluster, cfg).await?;
    owner
      .batch_get_for_update(from_ref(&key), LockStrength::Share, LockWait::Block)
      .await?;
    other
      .batch_get_for_update(from_ref(&key), LockStrength::Share, LockWait::Block)
      .await?;
    owner.savepoint("inner")?;
    let err = err_of(
      owner
        .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::NoWait)
        .await,
      "expected an upgrade conflict",
    )?;
    assert_eq!(err.sqlstate(), "55P03");
    assert_eq!(owner.state_tag(), TxnStateTag::Failed);
    let err = err_of(
      owner.rollback_to_savepoint("inner").await,
      "expected a lost outer lock",
    )?;
    assert_eq!(err.sqlstate(), "40001");
    owner.rollback().await?;
    other.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_skip_locked_bisects_a_wide_batch() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let key_li: Vec<Vec<u8>> = (0..6_u8)
      .map(|index| format!("bisect-{index}").into_bytes())
      .collect();
    let mut seeder = begin(&cluster, SqlTxnCfg::new()).await?;
    for (index, key) in key_li.iter().enumerate() {
      seeder.put(key, &[u8::try_from(index).unwrap_or(0)])?;
    }
    seeder.commit().await?;

    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    for key in [&key_li[1], &key_li[4]] {
      owner
        .get_for_update(key, LockStrength::Update, LockWait::Block)
        .await?;
    }
    let mut reader = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let value_li = reader
      .batch_get_for_update(&key_li, LockStrength::Update, LockWait::SkipLocked)
      .await?;
    assert_eq!(value_li.len(), key_li.len());
    assert!(value_li[1].is_none() && value_li[4].is_none());
    for index in [0, 2, 3, 5] {
      assert_eq!(
        value_li[index].as_deref(),
        Some([u8::try_from(index).unwrap_or(0)].as_slice()),
        "key {index} must be fetched"
      );
    }
    assert_eq!(cluster.store().active_lock_cnt(), 6);
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_row_li_locks_rows_in_one_call() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_li = vec![
      store.row_key(&Handle::Int(1)),
      store.row_key(&Handle::Int(2)),
    ];
    let lock_calls = Rc::new(Cell::new(0));
    let counting = CountingLockStore {
      inner: cluster.scoped_by_name("anydb")?,
      lock_calls: Rc::clone(&lock_calls),
    };
    let mut txn = SqlTxn::begin(counting, SqlTxnCfg::new().pessimistic()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let before = lock_calls.get();
    let value_li = txn
      .batch_get_for_update_row_li(&key_li, LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(lock_calls.get() - before, 1);
    assert_eq!(value_li.len(), 2);
    assert_eq!(cluster.store().active_lock_cnt(), 2);
    let raw = value_li[0]
      .as_deref()
      .ok_or(Error::Unsupported("missing row"))?;
    let raw_2 = value_li[1]
      .as_deref()
      .ok_or(Error::Unsupported("missing second row"))?;
    assert_eq!(
      store.decode(
        raw,
        &projection(),
        anydb_tuple::RowKeyAad::new(txn.keyspace_id(), &key_li[0]),
      )?,
      row(1, "alpha")
    );
    assert_eq!(
      store.decode(
        raw_2,
        &projection(),
        anydb_tuple::RowKeyAad::new(txn.keyspace_id(), &key_li[1]),
      )?,
      row(2, "beta")
    );
    let before = lock_calls.get();
    let updated = store
      .update_with_old(&mut txn, &Handle::Int(1), &row(1, "changed"), Some(raw))
      .await?;
    assert!(updated);
    assert_eq!(lock_calls.get(), before);
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn table_store_batch_get_for_update_decodes_rows() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let row_li = store
      .batch_get_for_update(&mut txn, &[Handle::Int(2), Handle::Int(7)], &projection())
      .await?;
    assert_eq!(row_li.len(), 2);
    let Some(found) = row_li[0].as_ref() else {
      return Err(Error::Unsupported("the existing row must be returned"));
    };
    assert_eq!(found[1].1, OwnedDatum::Text("beta".into()));
    assert!(row_li[1].is_none());
    txn.rollback().await?;
    Ok(())
  }))
}
