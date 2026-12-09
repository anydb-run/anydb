//! Tier write guards and savepoint-safe logical byte accounting.

use std::error;

use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, SqlType, StorageTier, TableId,
  TenantId, TierPolicy, TierWritePolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta};
use anydb_index::{Handle, IndexSpec, Row};
use anydb_kv::{KvBackend, MockCluster, MockTiKvClient};
use anydb_store::{Error, SqlTxn, SqlTxnCfg, TableStore, TxnUsageBuf, UsageDelta, encode_row_xmin};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta(policy: TierPolicy) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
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

async fn begin(cluster: &MockCluster) -> Result<SqlTxn, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(
    SqlTxn::begin(
      KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec)),
      SqlTxnCfg::new(),
    )
    .await?,
  )
}

#[test]
fn cold_and_read_only_tiers_reject_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
        store.put_row(&mut txn, &Handle::Int(1), &row_a()),
        Err(Error::ReadOnlyTier)
      ));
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
  })
}

#[test]
fn usage_tracks_row_and_savepoint_lifecycle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(TierPolicy::HOT_ONLY), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;

    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    let inserted = txn.usage_pending();
    let xmin = u32::try_from(txn.start_ts() & u64::from(u32::MAX))
      .unwrap_or(u32::MAX)
      .max(1);
    let raw_len = i64::try_from(encode_row_xmin(&row_a(), xmin)?.len())?;
    assert_eq!(inserted.logical_byte_delta, raw_len);
    assert_eq!(inserted.row_write_cnt, 1);

    txn.savepoint("s1")?;
    store.update(&mut txn, &Handle::Int(1), &row_b()).await?;
    let updated = txn.usage_pending();
    let new_len = i64::try_from(encode_row_xmin(&row_b(), xmin)?.len())?;
    assert_eq!(updated.logical_byte_delta, new_len);
    assert_eq!(updated.row_write_cnt, 2);

    txn.rollback_to_savepoint("s1").await?;
    assert_eq!(txn.usage_pending(), inserted);

    let outcome = txn.commit().await?;
    assert_eq!(outcome.usage, inserted);
    assert_eq!(txn.usage_pending(), UsageDelta::default());
    Ok(())
  })
}

#[test]
fn update_index_byte_delta_charges_each_entry_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta(TierPolicy::HOT_ONLY);
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "idx_name",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    let inserted = txn.usage_pending();
    assert_eq!(inserted.index_byte_delta, index_entry_len(&meta, "alpha")?);

    txn.savepoint("s1")?;
    store.update(&mut txn, &Handle::Int(1), &row_b()).await?;
    // The running total is the new entry alone: the insert added the old
    // entry, and the update must replace exactly that one.
    assert_eq!(
      txn.usage_pending().index_byte_delta,
      index_entry_len(&meta, "a longer replacement value")?
    );
    txn.rollback_to_savepoint("s1").await?;
    assert_eq!(txn.usage_pending(), inserted);
    Ok(())
  })
}

#[test]
fn update_include_value_charges_only_the_difference() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.savepoint("s1")?;
    store.update(&mut txn, &Handle::Int(1), &row_b()).await?;
    assert_eq!(
      txn.usage_pending().index_byte_delta,
      index_entry_len(&meta, "a longer replacement value")?
    );
    Ok(())
  })
}

/// Encoded key and value bytes of the row that carries `name`.
fn index_entry_len(meta: &TableMeta, name: &str) -> Result<i64, Box<dyn error::Error>> {
  let index = meta.index_li.first().ok_or("index is missing")?;
  let spec = IndexSpec::from_meta(
    meta.tenant_id,
    meta.phys_table_id,
    meta.scope_id,
    index,
    None,
    None,
  )?;
  let handle = Handle::Int(1);
  let row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(1))
    .with_field(ColId::new(2), OwnedDatum::Text(name.into()));
  let entry = spec.entry(&row, &handle)?.ok_or("entry is missing")?;
  Ok(i64::try_from(entry.key.len() + entry.value.len())?)
}

#[test]
fn rollback_discards_all_usage() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(TierPolicy::HOT_ONLY), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    assert!(!txn.usage_pending().is_zero());
    txn.rollback().await?;
    assert!(txn.usage_pending().is_zero());
    Ok(())
  })
}

#[test]
fn usage_buffer_release_and_discard_match_savepoint_depth() {
  let mut buf = TxnUsageBuf::new();
  let outer = UsageDelta {
    logical_byte_delta: 10,
    index_byte_delta: 2,
    row_write_cnt: 1,
  };
  let inner = UsageDelta {
    logical_byte_delta: 5,
    index_byte_delta: 1,
    row_write_cnt: 1,
  };
  buf.record(0, outer);
  buf.record(2, inner);
  assert_eq!(
    buf.pending(),
    UsageDelta {
      logical_byte_delta: 15,
      index_byte_delta: 3,
      row_write_cnt: 2,
    }
  );
  buf.release_to(2, 1);
  assert_eq!(buf.pending().logical_byte_delta, 15);
  buf.discard_from(1);
  assert_eq!(buf.pending(), outer);
  assert_eq!(buf.len(), 1);
  assert_eq!(buf.commit(), outer);
  assert!(buf.is_empty());
}
