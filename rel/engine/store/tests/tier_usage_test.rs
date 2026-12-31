//! Tier write guards and exact per-object storage usage accounting.
use std::error;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RawUsageDelta, RoleId, SchemaId, StorageTier,
  TableId, TierPolicy, TierWritePolicy,
};
use anydb_catalog::{
  ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_index::{Handle, IndexEntry, IndexSpec, Row};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{Error, SqlTxn, SqlTxnCfg, TableStore, encode_table_row_xmin_with_cap};
use anydb_tuple::RowKeyAad;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const OWNER: Option<u64> = Some(101);

fn table_meta(policy: TierPolicy) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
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
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: policy,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

fn row_b() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (
      ColId::new(2),
      OwnedDatum::Text("a longer replacement value".into()),
    ),
  ]
}

async fn begin(cluster: &MockKvCluster) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let store = cluster.scoped_by_name("anydb")?;
  let mut txn = SqlTxn::begin(store, SqlTxnCfg::new().with_owner(OWNER)).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

fn row_byte(row: &[(ColId, OwnedDatum)]) -> Result<u64, Box<dyn error::Error>> {
  let store = TableStore::new(table_meta(TierPolicy::HOT_ONLY), ColId::new(1))?;
  let key = store.row_key(&Handle::Int(1));
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let len =
    encode_table_row_xmin_with_cap(store.row_schema(), row, FIRST_NORMAL_TXID, aad, 0)?.len();
  Ok(u64::try_from(key.len() + len)?)
}

fn row_key_byte() -> Result<u64, Box<dyn error::Error>> {
  let store = TableStore::new(table_meta(TierPolicy::HOT_ONLY), ColId::new(1))?;
  Ok(u64::try_from(store.row_key(&Handle::Int(1)).len())?)
}

fn index_entry(meta: &TableMeta, name: &str) -> Result<IndexEntry, Box<dyn error::Error>> {
  let index = meta.index_li.first().ok_or("index is missing")?;
  let spec = IndexSpec::from_meta(meta.org_id, meta.phys_table_id, index, None, None)?;
  let handle = Handle::Int(1);
  let row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(1))
    .with_field(ColId::new(2), OwnedDatum::Text(name.into()));
  spec
    .entry(&row, &handle)?
    .ok_or_else(|| "entry is missing".into())
}

fn index_entry_byte(meta: &TableMeta, name: &str) -> Result<u64, Box<dyn error::Error>> {
  let entry = index_entry(meta, name)?;
  let byte = entry.key.len() + entry.value.len();
  Ok(u64::try_from(byte)?)
}

fn index_entry_key_byte(meta: &TableMeta, name: &str) -> Result<u64, Box<dyn error::Error>> {
  let entry = index_entry(meta, name)?;
  Ok(u64::try_from(entry.key.len())?)
}

#[test]
fn cold_and_read_only_tiers_reject_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    for policy in [
      TierPolicy {
        tier: StorageTier::Cold,
        ..TierPolicy::HOT_ONLY
      },
      TierPolicy {
        write_policy: TierWritePolicy::ReadOnly,
        ..TierPolicy::HOT_ONLY
      },
    ] {
      let store = TableStore::new(table_meta(policy), ColId::new(1))?;
      let mut txn = begin(&cluster).await?;
      assert!(matches!(
        store.insert(&mut txn, &Handle::Int(1), &row_a()),
        Err(Error::ReadOnlyTier)
      ));
      assert!(matches!(
        store.update(&mut txn, &Handle::Int(1), &row_a()).await,
        Err(Error::ReadOnlyTier)
      ));
      assert!(matches!(
        store.delete(&mut txn, &Handle::Int(1)).await,
        Err(Error::ReadOnlyTier)
      ));
    }
    Ok(())
  }))
}

#[test]
fn usage_tracks_row_and_savepoint_lifecycle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(TierPolicy::HOT_ONLY), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    let handle = Handle::Int(1);

    store.insert(&mut txn, &handle, &row_a())?;
    let insert_byte = row_byte(&row_a())?;
    let inserted =
      RawUsageDelta::new(0, 1, i64::try_from(insert_byte)?).with_io_byte(0, insert_byte);
    assert_eq!(txn.usage_pending(), inserted);

    txn.savepoint("s1")?;
    store.update(&mut txn, &handle, &row_b()).await?;
    let update_byte = row_byte(&row_b())?;
    let updated = RawUsageDelta::new(0, 2, i64::try_from(update_byte)?)
      .with_io_byte(0, insert_byte + update_byte);
    assert_eq!(txn.usage_pending(), updated);

    txn.rollback_to_savepoint("s1").await?;
    assert_eq!(txn.usage_pending(), inserted);

    let outcome = txn.commit().await?;
    assert_eq!(outcome.usage, inserted);
    assert_eq!(txn.usage_pending(), RawUsageDelta::default());
    Ok(())
  }))
}

#[test]
fn savepoint_release_merges_object_transitions_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(TierPolicy::HOT_ONLY), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    let handle = Handle::Int(1);

    store.insert(&mut txn, &handle, &row_a())?;
    let insert_byte = row_byte(&row_a())?;
    txn.savepoint("s1")?;
    store.update(&mut txn, &handle, &row_b()).await?;
    txn.release_savepoint("s1")?;
    let update_byte = row_byte(&row_b())?;
    let merged = RawUsageDelta::new(0, 2, i64::try_from(update_byte)?)
      .with_io_byte(0, insert_byte + update_byte);
    assert_eq!(txn.usage_pending(), merged);
    assert_eq!(txn.commit().await?.usage, merged);
    Ok(())
  }))
}

#[test]
fn update_index_bytes_keep_exact_holder_and_object_boundaries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta(TierPolicy::HOT_ONLY);
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "idx_name",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    let handle = Handle::Int(1);
    let insert_byte = row_byte(&row_a())? + index_entry_byte(&meta, "alpha")?;
    let update_byte = row_byte(&row_b())? + index_entry_byte(&meta, "a longer replacement value")?;

    store.insert(&mut txn, &handle, &row_a())?;
    let inserted =
      RawUsageDelta::new(0, 1, i64::try_from(insert_byte)?).with_io_byte(0, insert_byte);
    assert_eq!(txn.usage_pending(), inserted);

    txn.savepoint("s1")?;
    store.update(&mut txn, &handle, &row_b()).await?;
    let update_write_byte = row_byte(&row_b())?
      + index_entry_key_byte(&meta, "alpha")?
      + index_entry_byte(&meta, "a longer replacement value")?;
    let updated = RawUsageDelta::new(0, 2, i64::try_from(update_byte)?)
      .with_io_byte(0, insert_byte + update_write_byte);
    assert_eq!(txn.usage_pending(), updated);

    txn.rollback_to_savepoint("s1").await?;
    assert_eq!(txn.usage_pending(), inserted);
    Ok(())
  }))
}

#[test]
fn update_include_value_keeps_exact_holder_bytes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta(TierPolicy::HOT_ONLY);
    let mut index = IndexMeta::new(
      IndexId::new(8),
      "idx_include",
      FIRST_USER_OID + 21,
      vec![ColId::new(1)],
    );
    // The index key stays on column 1, so changing column 2 only rewrites the
    // INCLUDE value of the same entry.
    index.include_col_li = vec![ColId::new(2)];
    meta.index_li.push(index);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    let handle = Handle::Int(1);
    let insert_byte = row_byte(&row_a())? + index_entry_byte(&meta, "alpha")?;
    let update_byte = row_byte(&row_b())? + index_entry_byte(&meta, "a longer replacement value")?;

    store.insert(&mut txn, &handle, &row_a())?;
    txn.savepoint("s1")?;
    store.update(&mut txn, &handle, &row_b()).await?;
    assert_eq!(
      txn.usage_pending(),
      RawUsageDelta::new(0, 2, i64::try_from(update_byte)?).with_io_byte(
        0,
        insert_byte + row_byte(&row_b())? + index_entry_byte(&meta, "a longer replacement value")?
      )
    );
    assert_eq!(
      insert_byte,
      row_byte(&row_a())? + index_entry_byte(&meta, "alpha")?
    );
    Ok(())
  }))
}

#[test]
fn delete_emits_exact_before_holder_including_index_bytes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta(TierPolicy::HOT_ONLY);
    meta.index_li.push(IndexMeta::new(
      IndexId::new(9),
      "idx_name",
      FIRST_USER_OID + 22,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    let handle = Handle::Int(1);
    let insert_byte = row_byte(&row_a())? + index_entry_byte(&meta, "alpha")?;

    store.insert(&mut txn, &handle, &row_a())?;
    assert!(store.delete(&mut txn, &handle).await?);
    let delete_write = row_key_byte()? + index_entry_key_byte(&meta, "alpha")?;
    assert_eq!(
      txn.usage_pending(),
      RawUsageDelta::new(0, 2, 0).with_io_byte(0, insert_byte + delete_write)
    );
    assert!(insert_byte > 0);
    Ok(())
  }))
}

#[test]
fn backfill_adds_exact_entry_bytes_to_row_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let base = TableStore::new(table_meta(TierPolicy::HOT_ONLY), ColId::new(1))?;
    let mut meta = table_meta(TierPolicy::HOT_ONLY);
    meta.index_li.push(IndexMeta::new(
      IndexId::new(10),
      "idx_name",
      FIRST_USER_OID + 23,
      vec![ColId::new(2)],
    ));
    let indexed = TableStore::new(meta.clone(), ColId::new(1))?;
    let spec = indexed.prepare_backfill(&meta.index_li[0])?;
    let mut txn = begin(&cluster).await?;
    let handle = Handle::Int(1);
    let raw_byte = row_byte(&row_a())?;
    let entry_byte = index_entry_byte(&meta, "alpha")?;

    base.insert(&mut txn, &handle, &row_a())?;
    let projection = spec.referenced_col_li();
    let row = row_a();
    let value_li = projection
      .iter()
      .map(|col_id| {
        row
          .iter()
          .find_map(|(cid, value)| (cid == col_id).then(|| value.clone()))
          .unwrap_or(OwnedDatum::Null)
      })
      .collect();
    indexed
      .backfill_index_page(
        &mut txn,
        &spec,
        &projection,
        vec![(handle.clone(), value_li)],
      )
      .await?;
    assert_eq!(
      txn.usage_pending(),
      RawUsageDelta::new(0, 1, i64::try_from(raw_byte + entry_byte)?)
        .with_io_byte(0, raw_byte + entry_byte)
    );
    Ok(())
  }))
}

#[test]
fn rollback_discards_all_usage() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(TierPolicy::HOT_ONLY), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    assert!(!txn.usage_pending().is_zero());
    txn.rollback().await?;
    assert!(txn.usage_pending().is_zero());
    Ok(())
  }))
}

#[test]
fn scalar_usage_folds_same_depth_and_discards_rolled_back_depth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(TierPolicy::HOT_ONLY), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    let handle = Handle::Int(1);
    store.insert(&mut txn, &handle, &row_a())?;
    txn.savepoint("s1")?;
    store.update(&mut txn, &handle, &row_b()).await?;
    let with_inner = txn.usage_pending();
    assert_eq!(with_inner.write_row_cnt, 2);
    txn.rollback_to_savepoint("s1").await?;
    let outer = txn.usage_pending();
    assert_eq!(outer.write_row_cnt, 1);
    assert_eq!(
      outer.storage_byte_delta,
      i64::try_from(row_byte(&row_a())?)?
    );
    txn.rollback().await?;
    assert!(txn.usage_pending().is_zero());
    Ok(())
  }))
}
