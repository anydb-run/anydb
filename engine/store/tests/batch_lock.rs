//! Batched pessimistic reads: `batch_get_for_update` on the transaction and
//! the table store.
#![cfg(feature = "mock")]

use anydb_base::{ColId, LockStrength, LockWait, OwnedDatum};
use anydb_index::Handle;
use anydb_kv::MockCluster;
use anydb_store::{SqlTxnCfg, TableStore};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, row_a, table_meta};

fn projection() -> Vec<ColId> {
  vec![ColId::new(1), ColId::new(2)]
}

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

async fn seed(cluster: &MockCluster, store: &TableStore) -> TestResult {
  let mut txn = begin(cluster, SqlTxnCfg::new()).await?;
  store.insert(&mut txn, &Handle::Int(1), &row_a())?;
  store.insert(&mut txn, &Handle::Int(2), &row(2, "beta"))?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn batch_get_for_update_locks_and_returns_committed_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let codec = cluster.codec("anydb")?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let key_li = vec![
      store.row_key(&Handle::Int(1)),
      store.row_key(&Handle::Int(2)),
    ];
    let value_li = txn
      .batch_get_for_update(&key_li, LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(value_li.len(), 2);
    assert!(value_li[0].is_some() && value_li[1].is_some());
    let start_ts = txn.start_ts();
    for key in &key_li {
      assert_eq!(cluster.lock_owner(&codec.pack_key(key)), Some(start_ts));
    }
    assert_eq!(txn.first_locked_depth(&key_li[0]), Some(0));
    assert_eq!(txn.first_locked_depth(&key_li[1]), Some(0));
    Ok(())
  })
}

#[test]
fn batch_get_for_update_returns_missing_and_overlay_values() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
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
      return Err("the overlay row must be returned".into());
    };
    let decoded = store.decode(raw, &projection())?;
    assert_eq!(decoded[1].1, OwnedDatum::Text("alpha".into()));
    assert!(value_li[1].is_none());
    Ok(())
  })
}

#[test]
fn batch_get_for_update_skips_a_locked_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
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
    assert!(value_li[1].is_some(), "the free key must be locked");
    assert_eq!(reader.first_locked_depth(&key_2), Some(0));
    Ok(())
  })
}

#[test]
fn table_store_batch_get_for_update_decodes_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let row_li = store
      .batch_get_for_update(&mut txn, &[Handle::Int(2), Handle::Int(7)], &projection())
      .await?;
    assert_eq!(row_li.len(), 2);
    let Some(found) = row_li[0].as_ref() else {
      return Err("the existing row must be returned".into());
    };
    assert_eq!(found[1].1, OwnedDatum::Text("beta".into()));
    assert!(row_li[1].is_none());
    Ok(())
  })
}
