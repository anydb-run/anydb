//! Sharded serializable predicate epochs.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_index::Handle;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{
  Error, IsolationLevel, SSI_EPOCH_BUCKET_CNT, SqlTxn, SqlTxnCfg, TableStore, ssi_epoch_bucket,
  ssi_epoch_bucket_key_li,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Physical table id shared by every fixture table.
const PHYS_TABLE_ID: i64 = 1024;

fn table_meta() -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: PHYS_TABLE_ID,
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
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn begin(cluster: &MockCluster, cfg: SqlTxnCfg) -> Result<SqlTxn<MockTiKvClient>, Error> {
  let codec = cluster.codec("anydb")?;
  SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), cfg).await
}

/// Two-column row for primary key `id`.
fn row(id: i64) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(format!("row-{id}").into())),
  ]
}

/// Serializable configuration shared by the fixture transactions.
fn serializable() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

/// Bucket of a handle's row key under `store`.
fn bucket_of(store: &TableStore, id: i64) -> u16 {
  ssi_epoch_bucket(&store.row_key(&Handle::Int(id)))
}

/// Two handles whose row keys hash to different epoch buckets.
fn pick_disjoint_handle_li(store: &TableStore) -> Option<(i64, i64)> {
  let mut first: Option<(i64, u16)> = None;
  for id in 1..=i64::from(SSI_EPOCH_BUCKET_CNT) * 2 {
    let bucket = bucket_of(store, id);
    match first {
      None => first = Some((id, bucket)),
      Some((first_id, first_bucket)) if first_bucket != bucket => return Some((first_id, id)),
      Some(_) => {}
    }
  }
  None
}

/// One handle per epoch bucket, indexed by bucket number.
fn pick_bucket_handle_li(store: &TableStore) -> Option<Vec<i64>> {
  let mut slot_li = vec![0_i64; usize::from(SSI_EPOCH_BUCKET_CNT)];
  let mut found = 0usize;
  for id in 1..=100_000_i64 {
    let bucket = usize::from(bucket_of(store, id));
    if let Some(slot) = slot_li.get_mut(bucket)
      && *slot == 0
    {
      *slot = id;
      found += 1;
      if found == slot_li.len() {
        return Some(slot_li);
      }
    }
  }
  None
}

/// Two distinct handles whose row keys hash to the same epoch bucket.
fn pick_same_bucket_handle_li(store: &TableStore) -> Option<(i64, i64)> {
  let mut seen_li = vec![None; usize::from(SSI_EPOCH_BUCKET_CNT)];
  for id in 1..=100_000_i64 {
    let bucket = usize::from(bucket_of(store, id));
    match seen_li.get(bucket).copied().flatten() {
      Some(first) => return Some((first, id)),
      None => {
        if let Some(slot) = seen_li.get_mut(bucket) {
          *slot = Some(id);
        }
      }
    }
  }
  None
}

#[test]
fn disjoint_serializable_writes_use_different_epoch_buckets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let (left_id, right_id) =
      pick_disjoint_handle_li(&store).ok_or("no two handles hash to different epoch buckets")?;
    let cfg = serializable();
    let mut left = begin(&cluster, cfg.clone()).await?;
    let mut right = begin(&cluster, cfg).await?;
    // Neither transaction reads, so the only shared write is the predicate
    // epoch: with one table-wide key every pair of disjoint writers collides
    // there, which is what the buckets remove.
    store.insert(&mut left, &Handle::Int(left_id), &row(left_id))?;
    store.insert(&mut right, &Handle::Int(right_id), &row(right_id))?;
    left.commit().await?;
    right
      .commit()
      .await
      .map_err(|err| format!("disjoint rows must not share one epoch bucket: {err}"))?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let projection = [ColId::new(1)];
    for id in [left_id, right_id] {
      let got = store
        .get(&mut reader, &Handle::Int(id), &projection)
        .await?
        .ok_or("a committed serializable insert must be readable")?;
      assert_eq!(got[0].1, OwnedDatum::Int8(id));
    }
    Ok(())
  })
}

#[test]
fn one_writer_per_bucket_commits_without_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let id_li = pick_bucket_handle_li(&store).ok_or("some epoch bucket has no reachable handle")?;
    assert_eq!(id_li.len(), usize::from(SSI_EPOCH_BUCKET_CNT));
    let cfg = serializable();
    // Keep every writer open so all of them reach commit while the others are
    // still uncommitted: only the shared epoch key could make them conflict.
    let mut txn_li = Vec::with_capacity(id_li.len());
    for &id in &id_li {
      let mut txn = begin(&cluster, cfg.clone()).await?;
      store.insert(&mut txn, &Handle::Int(id), &row(id))?;
      txn_li.push(txn);
    }
    for (bucket, txn) in txn_li.iter_mut().enumerate() {
      txn.commit().await.map_err(|err| {
        format!("writer on bucket {bucket} conflicted with a disjoint writer: {err}")
      })?;
    }

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let projection = [ColId::new(1)];
    for &id in &id_li {
      assert!(
        store
          .get(&mut reader, &Handle::Int(id), &projection)
          .await?
          .is_some(),
        "bucket writer {id} must be committed"
      );
    }
    Ok(())
  })
}

#[test]
fn writers_of_one_bucket_still_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let (left_id, right_id) =
      pick_same_bucket_handle_li(&store).ok_or("no two handles hash to the same epoch bucket")?;
    let cfg = serializable();
    let mut left = begin(&cluster, cfg.clone()).await?;
    let mut right = begin(&cluster, cfg).await?;
    store.insert(&mut left, &Handle::Int(left_id), &row(left_id))?;
    store.insert(&mut right, &Handle::Int(right_id), &row(right_id))?;
    left.commit().await?;
    let err = right
      .commit()
      .await
      .err()
      .ok_or("writers of one epoch bucket must collide")?;
    assert!(
      matches!(err, Error::Kv(_) | Error::Serialization(_)),
      "unexpected failure: {err}"
    );
    Ok(())
  })
}

#[test]
fn phantom_in_a_non_zero_bucket_conflicts_with_a_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let victim = (1..=100_000_i64)
      .find(|id| bucket_of(&store, *id) != 0)
      .ok_or("every handle hashes to bucket zero")?;
    let cfg = serializable();
    let mut reader = begin(&cluster, cfg.clone()).await?;
    let projection = [ColId::new(1), ColId::new(2)];
    assert!(
      store
        .scan(&mut reader, None, None, 10, &projection)
        .await?
        .is_empty()
    );

    let mut writer = begin(&cluster, cfg).await?;
    store.insert(&mut writer, &Handle::Int(victim), &row(victim))?;
    writer.commit().await?;

    // The phantom landed outside bucket zero, so a scan that only validated
    // bucket zero would miss it.
    let err = reader
      .commit()
      .await
      .err()
      .ok_or("a scan must observe a phantom in a non-zero bucket")?;
    assert!(
      matches!(err, Error::Serialization(_)),
      "unexpected failure: {err}"
    );
    Ok(())
  })
}

#[test]
fn point_read_skips_the_predicate_epoch_and_still_detects_a_phantom() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable();
    let mut reader = begin(&cluster, cfg.clone()).await?;
    let projection = [ColId::new(1), ColId::new(2)];
    // A primary-key equality probe costs no coordination read at all.
    assert!(
      store
        .get(&mut reader, &Handle::Int(7), &projection)
        .await?
        .is_none()
    );
    assert_eq!(reader.epoch_read_key_li().count(), 0);

    let mut writer = begin(&cluster, cfg).await?;
    store.insert(&mut writer, &Handle::Int(7), &row(7))?;
    writer.commit().await?;

    // The row key itself is in the read set, so the point read still detects
    // the insert without a predicate epoch.
    let err = reader
      .commit()
      .await
      .err()
      .ok_or("a point read must detect an insert into its own key")?;
    assert!(
      matches!(err, Error::Serialization(_)),
      "unexpected failure: {err}"
    );
    Ok(())
  })
}

#[test]
fn scan_tracks_only_the_resolved_scope_buckets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let projection = [ColId::new(1), ColId::new(2)];
    let scope_li = [None, Some(ScopeId::new(9))];
    for scope_id in scope_li {
      let mut meta = table_meta();
      meta.scope_id = scope_id;
      let store = TableStore::new(meta, ColId::new(1))?;
      let mut txn = begin(&cluster, serializable()).await?;
      assert!(
        store
          .scan(&mut txn, None, None, 10, &projection)
          .await?
          .is_empty()
      );
      let expected_li: Vec<Vec<u8>> = ssi_epoch_bucket_key_li(PHYS_TABLE_ID, scope_id).collect();
      let tracked_li: Vec<Vec<u8>> = txn.epoch_read_key_li().map(<[u8]>::to_vec).collect();
      assert_eq!(tracked_li.len(), expected_li.len());
      for key in &expected_li {
        assert!(
          tracked_li.contains(key),
          "scan missed one of its own buckets"
        );
      }
      // The other scope shape cannot receive a write of this table, so a scan
      // that locks it would only burn locks and 1PC capacity.
      let other_scope = match scope_id {
        Some(_) => None,
        None => Some(ScopeId::new(9)),
      };
      for key in ssi_epoch_bucket_key_li(PHYS_TABLE_ID, other_scope) {
        assert!(
          !tracked_li.contains(&key),
          "scan tracked an epoch bucket outside its resolved scope"
        );
      }
      txn.rollback().await?;
    }
    Ok(())
  })
}
