use core::slice::from_ref;
use std::time::Duration;

use anydb_base::{
  ColId, LockStrength, LockWait, OwnedDatum, TimeoutBudget, TimeoutKind, now_instant,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_store::{Error, SqlTxnCfg, TableStore, TxnStateTag};
use hio::MockRuntime;
use hio_exec::{sleep, try_now_ms};

use super::*;

#[test]
fn batch_get_for_update_locks_and_returns_committed_rows() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let key_li = vec![
      store.row_key(&Handle::Int(1)),
      store.row_key(&Handle::Int(2)),
    ];
    let value_li = txn
      .batch_get_for_update(&key_li, LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(value_li.len(), 2);
    for (idx, (id, name)) in [(1, "alpha"), (2, "beta")].iter().enumerate() {
      let raw = value_li[idx]
        .as_deref()
        .ok_or(Error::Unsupported("locked row must be returned"))?;
      let aad = anydb_tuple::RowKeyAad::new(txn.keyspace_id(), &key_li[idx]);
      assert_eq!(store.decode(raw, &projection(), aad)?, row(*id, name));
    }
    for key in &key_li {
      assert_key_locked(&cluster, key, true).await?;
      assert_eq!(txn.first_locked_depth(key), Some(0));
    }
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_returns_missing_and_overlay_values() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    store.insert(&mut txn, &Handle::Int(1), &row(1, "alpha"))?;
    let key_li = vec![
      store.row_key(&Handle::Int(1)),
      store.row_key(&Handle::Int(9)),
    ];
    let value_li = txn
      .batch_get_for_update(&key_li, LockStrength::Update, LockWait::Block)
      .await?;
    let Some(raw) = value_li[0].as_deref() else {
      return Err(Error::Unsupported("the overlay row must be returned"));
    };
    let decoded = store.decode(
      raw,
      &projection(),
      anydb_tuple::RowKeyAad::new(txn.keyspace_id(), &key_li[0]),
    )?;
    assert_eq!(decoded[1].1, OwnedDatum::Text("alpha".into()));
    assert!(value_li[1].is_none());
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_skips_a_locked_key() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    owner
      .get_for_update(&key_1, LockStrength::Update, LockWait::Block)
      .await?;
    let mut reader = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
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
    assert_eq!(reader.first_locked_depth(&key_2), Some(0));
    assert_eq!(reader.first_locked_depth(&key_1), None);
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_empty_input_respects_txn_state() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let mut active = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let empty = active
      .batch_get_for_update(&[], LockStrength::Update, LockWait::Block)
      .await?;
    assert!(empty.is_empty());

    let key = store.row_key(&Handle::Int(1));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key, LockStrength::Update, LockWait::Block)
      .await?;
    active
      .get_for_update(&key, LockStrength::Update, LockWait::NoWait)
      .await
      .err()
      .ok_or(Error::Unsupported("expected lock conflict"))?;
    assert_eq!(active.state_tag(), TxnStateTag::Failed);
    let err = err_of(
      active
        .batch_get_for_update(&[], LockStrength::Update, LockWait::Block)
        .await,
      "a failed transaction must reject an empty batch",
    )?;
    assert_eq!(err.sqlstate(), "25P02");

    let mut idle = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    idle.rollback().await?;
    let err = err_of(
      idle
        .batch_get_for_update(&[], LockStrength::Update, LockWait::Block)
        .await,
      "an idle transaction must reject an empty batch",
    )?;
    assert_eq!(err.sqlstate(), "25001");

    active.rollback().await?;
    owner.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_deduplicates_repeated_keys() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let value_li = txn
      .batch_get_for_update(
        &[key_1.clone(), key_1.clone(), key_2.clone()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_eq!(value_li.len(), 3);
    assert_eq!(value_li[0], value_li[1]);
    let raw_1 = value_li[0]
      .as_deref()
      .ok_or(Error::Unsupported("missing row 1"))?;
    let raw_2 = value_li[2]
      .as_deref()
      .ok_or(Error::Unsupported("missing row 2"))?;
    assert_eq!(
      store.decode(
        raw_1,
        &projection(),
        anydb_tuple::RowKeyAad::new(txn.keyspace_id(), &key_1),
      )?,
      row(1, "alpha")
    );
    assert_eq!(
      store.decode(
        raw_2,
        &projection(),
        anydb_tuple::RowKeyAad::new(txn.keyspace_id(), &key_2),
      )?,
      row(2, "beta")
    );
    assert_eq!(cluster.store().active_lock_cnt(), 2);
    txn.rollback().await?;

    let mut overlay_txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    overlay_txn.put(&key_1, b"pending")?;
    let value_li = overlay_txn
      .batch_get_for_update(
        &[key_1.clone(), key_1.clone(), key_1],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_eq!(value_li, vec![Some(b"pending".to_vec()); 3]);
    assert_eq!(cluster.store().active_lock_cnt(), 1);
    overlay_txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_deduplicates_skip_locked_keys() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key_1, LockStrength::Update, LockWait::Block)
      .await?;
    let mut reader = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let value_li = reader
      .batch_get_for_update(
        &[key_1.clone(), key_1, key_2.clone(), key_2.clone()],
        LockStrength::Update,
        LockWait::SkipLocked,
      )
      .await?;
    assert_eq!(value_li.len(), 4);
    assert!(value_li[0].is_none() && value_li[1].is_none());
    assert_eq!(value_li[2], value_li[3]);
    let raw_2 = value_li[2]
      .as_deref()
      .ok_or(Error::Unsupported("missing row 2"))?;
    assert_eq!(
      store.decode(
        raw_2,
        &projection(),
        anydb_tuple::RowKeyAad::new(reader.keyspace_id(), &key_2),
      )?,
      row(2, "beta")
    );
    assert_eq!(cluster.store().active_lock_cnt(), 2);
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_overlay_delete_returns_none_and_locks() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key = store.row_key(&Handle::Int(1));
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn.delete(&key)?;
    let value_li = txn
      .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(value_li, vec![None]);
    assert_key_locked(&cluster, &key, true).await?;
    assert_eq!(txn.first_locked_depth(&key), Some(0));
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_no_wait_conflict_leaves_no_partial_lock() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key_1, LockStrength::Update, LockWait::Block)
      .await?;
    let mut reader = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let err = err_of(
      reader
        .batch_get_for_update(
          &[key_2.clone(), key_1.clone()],
          LockStrength::Update,
          LockWait::NoWait,
        )
        .await,
      "expected a no-wait conflict",
    )?;
    assert_eq!(err.sqlstate(), "55P03");
    assert_eq!(reader.state_tag(), TxnStateTag::Failed);
    assert_key_locked(&cluster, &key_2, false).await?;
    assert_key_locked(&cluster, &key_1, true).await?;
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_for_update_block_times_out() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key = store.row_key(&Handle::Int(1));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key, LockStrength::Update, LockWait::Block)
      .await?;
    let cfg = SqlTxnCfg::new().pessimistic().with_lock_wait_ms(20);
    let mut reader = begin(&cluster, cfg).await?;
    let err = err_of(
      reader
        .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::Block)
        .await,
      "expected a lock wait timeout",
    )?;
    assert_eq!(err.sqlstate(), "55P03");
    assert_eq!(err.timeout_kind(), Some(TimeoutKind::Lock));
    assert_eq!(reader.state_tag(), TxnStateTag::Failed);
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  }))
}

#[test]
fn lock_wait_timeout_follows_the_executor_virtual_clock() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    // Move the virtual clock a full second ahead of the host anchor so a lock
    // deadline read from the host clock would already be stale.
    let _ = now_instant();
    sleep(Duration::from_millis(1_000)).await;
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key = store.row_key(&Handle::Int(1));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key, LockStrength::Update, LockWait::Block)
      .await?;
    let lock_wait_ms = 40;
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_lock_wait_ms(lock_wait_ms);
    let mut reader = begin(&cluster, cfg).await?;
    let started_ms = try_now_ms().map_err(|_| Error::Unsupported("mock clock"))?;
    let err = err_of(
      reader
        .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::Block)
        .await,
      "expected a lock wait timeout",
    )?;
    let elapsed_ms = try_now_ms()
      .map_err(|_| Error::Unsupported("mock clock"))?
      .saturating_sub(started_ms);
    assert_eq!(err.timeout_kind(), Some(TimeoutKind::Lock));
    assert!(
      elapsed_ms >= lock_wait_ms,
      "the lock wait must expire on the executor virtual clock, elapsed {elapsed_ms} ms"
    );
    assert!(
      elapsed_ms <= lock_wait_ms + 200,
      "the lock wait must expire near its budget, elapsed {elapsed_ms} ms"
    );
    assert_eq!(reader.state_tag(), TxnStateTag::Failed);
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  }))
}

#[test]
fn elapsed_explicit_lock_deadline_fails_in_the_virtual_clock_domain() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    // Advance the virtual clock before resolving an explicit lock deadline so
    // host wall time cannot substitute for the executor timeline.
    let _ = now_instant();
    sleep(Duration::from_millis(1_000)).await;
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key = store.row_key(&Handle::Int(1));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key, LockStrength::Update, LockWait::Block)
      .await?;
    let mut reader = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    reader.set_budget(TimeoutBudget::empty().with_lock_deadline(Some(now_instant())));
    let err = err_of(
      reader
        .get_for_update(&key, LockStrength::Update, LockWait::Block)
        .await,
      "expected an elapsed lock deadline",
    )?;
    assert_eq!(err.timeout_kind(), Some(TimeoutKind::Lock));
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  }))
}
