//! Catalog namespace, allocator, cache and CDC invalidation behaviour.

use core::num::NonZeroU32;
use std::{error, time::Instant};

use anydb_base::{
  BoundedLru, ColId, DatabaseId, EngineKind, IndexId, KeyBound, LeaseOwnerId, OrgId, OwnedDatum,
  RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, CatalogCache, CatalogInvalidation, ColumnMeta, ConstraintMeta, DatabaseMeta, Error,
  FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, GcLease, GeneratedKind, IndexMeta, IndexState,
  MetaObject, MetaStream, ObjHeader, ReplicaIdentity, SchemaState, TableKey, TableMeta, db_key,
  is_meta_key, is_user_oid, obj_key, oid_key, parse_obj_key,
};
use anydb_kv::{CdcEvent, CdcOp, unsafe_destroy_range};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tuple::{encode_i64, encode_scope_datum, scope_range};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta(
  org: u64,
  db: u64,
  schema: u64,
  table: u64,
  phys: i64,
  scope: Option<u64>,
) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(schema),
    table_id: TableId::new(table),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: phys,
    scope_id: scope.map(ScopeId::new),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: table,
    identity_col: Some(ColId::new(1)),
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_key(phys: i64, scope: Option<u64>, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(phys));
  key.extend_from_slice(b"_r");
  if let Some(scope) = scope {
    key.extend_from_slice(&encode_scope_datum(scope));
  }
  key.extend_from_slice(handle);
  key
}

#[test]
fn mode_a_scope_never_overlap_and_drop_only_one_scope() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let phys = FIRST_USER_PHYS_TABLE_ID;
    let scope_a = 11;
    let scope_b = 12;

    let range_a = scope_range(phys, scope_a);
    let range_b = scope_range(phys, scope_b);
    match (&range_a.end, &range_b.begin) {
      (KeyBound::Excluded(end_a), KeyBound::Included(begin_b)) => {
        assert!(end_a.as_slice() <= begin_b.as_slice());
      }
      _ => return Err(Error::CorruptKey),
    }

    let key_a = row_key(phys, Some(scope_a), b"pk");
    let key_b = row_key(phys, Some(scope_b), b"pk");
    let (begin_a, end_a) = match (&range_a.begin, &range_a.end) {
      (KeyBound::Included(begin), KeyBound::Excluded(end)) => (begin.clone(), end.clone()),
      _ => return Err(Error::CorruptKey),
    };
    assert!(key_a.as_slice() >= begin_a.as_slice() && key_a.as_slice() < end_a.as_slice());
    assert!(key_b.as_slice() < begin_a.as_slice() || key_b.as_slice() >= end_a.as_slice());

    let physical_a = codec.pack_key(&key_a);
    let physical_b = codec.pack_key(&key_b);
    let ts = cluster.tso_one();
    cluster.commit_write(
      vec![
        (physical_a.clone(), Some(b"a".to_vec())),
        (physical_b.clone(), Some(b"b".to_vec())),
      ],
      ts,
      ts + 1,
      0,
    );

    unsafe_destroy_range(
      &kv,
      &begin_a,
      &end_a,
      FIRST_USER_PHYS_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;

    let resident = cluster.key_li();
    assert!(!resident.contains(&physical_a));
    assert!(resident.contains(&physical_b));
    Ok::<(), anydb_catalog::Error>(())
  })?;
  Ok(())
}

#[test]
fn oid_and_object_key_keep_the_bootstrap_reservation() -> TestResult {
  assert!(!is_user_oid(0));
  assert!(!is_user_oid(16_383));
  assert!(is_user_oid(16_384));
  let oid = oid_key(5, 6, FIRST_USER_OID);
  assert!(oid.starts_with(b"t"));
  assert!(is_meta_key(&oid));
  assert!(db_key(5, 6) != db_key(5, 7));
  let obj = obj_key(5, 6, 7, 8);
  assert_eq!(parse_obj_key(&obj), Some((5, 6, 7, 8)));
  assert!(obj_key(5, 6, 7, 9) != obj);
  assert!(is_meta_key(&anydb_org::org_role_key(
    OrgId::new(1),
    EngineKind::Pg,
    RoleId::new(1),
  )));
  assert!(is_meta_key(&anydb_org::org_key(OrgId::new(1))));
  assert!(!is_meta_key(&row_key(FIRST_USER_PHYS_TABLE_ID, None, b"x")));
  Ok(())
}

#[test]
fn bounded_lru_evicts_the_least_recent_entry() -> TestResult {
  let lru = BoundedLru::new(3)?;
  lru.insert(1_u64, 10_u64);
  lru.insert(2, 20);
  lru.insert(3, 30);
  assert_eq!(lru.get(&1), Some(10));
  let evicted = lru.insert(4, 40);
  assert_eq!(evicted, Some((2, 20)));
  assert!(lru.contains(&1));
  assert!(!lru.contains(&2));
  assert_eq!(lru.len(), 3);
  assert_eq!(lru.slot_cnt(), 3);
  assert_eq!(lru.peek(&1), Some(10));
  assert_eq!(lru.remove(&3), Some(30));
  assert_eq!(lru.len(), 2);
  Ok(())
}

#[test]
fn gc_lease_round_trip_and_expire() -> TestResult {
  let lease = GcLease {
    owner_id: LeaseOwnerId::new([3; 16]),
    lease_epoch: 41,
    expire_ts_ms: 1_000,
  };
  assert_eq!(GcLease::decode(&lease.encode()).ok(), Some(lease));
  assert!(lease.is_live(999));
  assert!(!lease.is_live(1_000));
  // A trailing byte is corruption, not a prefix to ignore.
  let mut raw = lease.encode().to_vec();
  raw.push(0);
  assert!(GcLease::decode(&raw).is_err());
  Ok(())
}

#[test]
fn one_pc_prewrite_skips_the_redundant_commit_rpc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(true);
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec))?;
    catalog
      .put_raw(b"catalog-key", b"catalog-value", TimeoutBudget::empty())
      .await?;
    assert_eq!(cluster.commit_call_cnt(), 0);
    assert_eq!(cluster.prewrite_call_cnt(), 1);
    assert_eq!(
      catalog
        .get_raw(b"catalog-key", TimeoutBudget::empty())
        .await?,
      Some(b"catalog-value".to_vec())
    );
    Ok(())
  })
}

#[test]
fn gc_lease_acquire_and_renew_reject_a_stale_owner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster, codec))?;
    let owner_a = LeaseOwnerId::new([1; 16]);
    let owner_b = LeaseOwnerId::new([2; 16]);
    let first = catalog
      .acquire_gc_lease(9, owner_a, 5, 60_000, TimeoutBudget::empty())
      .await?
      .ok_or(Error::CorruptValue)?;
    assert_eq!(first.owner_id, owner_a);
    assert_eq!(first.lease_epoch, 5);
    // A second core must not steal a live lease owned by another nonce.
    assert!(
      catalog
        .acquire_gc_lease(9, owner_b, 6, 60_000, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(
      catalog.get_gc_lease(9, TimeoutBudget::empty()).await?,
      Some(first)
    );
    // A stale epoch cannot renew the lease.
    assert!(
      catalog
        .renew_gc_lease(
          9,
          owner_a,
          first.lease_epoch + 1,
          60_000,
          TimeoutBudget::empty()
        )
        .await?
        .is_none()
    );
    let renewed = catalog
      .renew_gc_lease(
        9,
        owner_a,
        first.lease_epoch,
        60_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or(Error::CorruptValue)?;
    assert_eq!(renewed.lease_epoch, first.lease_epoch);
    assert!(renewed.is_live(0));
    assert!(
      catalog
        .release_gc_lease(9, owner_a, renewed.lease_epoch, TimeoutBudget::empty())
        .await?
    );
    assert!(
      catalog
        .get_gc_lease(9, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok(())
  })
}

#[test]
fn gc_lease_cas_loses_after_a_competing_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster, codec))?;
    // Both cores observe an empty lease, then the first one wins.
    assert!(
      catalog
        .get_gc_lease(9, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    let competitor = catalog
      .acquire_gc_lease(
        9,
        LeaseOwnerId::new([3; 16]),
        7,
        60_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or(Error::CorruptValue)?;
    assert!(
      catalog
        .acquire_gc_lease(
          9,
          LeaseOwnerId::new([4; 16]),
          7,
          60_000,
          TimeoutBudget::empty()
        )
        .await?
        .is_none()
    );
    assert_eq!(
      catalog.get_gc_lease(9, TimeoutBudget::empty()).await?,
      Some(competitor)
    );
    Ok(())
  })
}

#[test]
fn reclaim_returns_half_the_slot_to_the_executor() -> TestResult {
  let lru = BoundedLru::new(8)?;
  for id in 1..=8_u64 {
    lru.insert(id, id);
  }
  assert_eq!(lru.len(), 8);
  lru.reclaim();
  assert_eq!(lru.len(), 4);
  assert!(lru.contains(&8));
  assert!(!lru.contains(&1));
  Ok(())
}

#[test]
fn invalidation_evicts_only_the_target_table() -> TestResult {
  let cache = CatalogCache::new(8)?;
  let first = table_meta(1, 2, 3, 4, 1024, None);
  let second = table_meta(1, 2, 3, 5, 1025, None);
  cache.put(first.clone());
  cache.put(second.clone());
  assert!(
    cache
      .get(TableKey::new(
        OrgId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        TableId::new(4)
      ))
      .is_some()
  );

  let msg = CatalogInvalidation::Table {
    org_id: 1,
    db_id: 2,
    schema_id: 3,
    table_id: 4,
    new_epoch: 9,
  };
  let evicted = cache.apply_invalidation(msg);
  assert!(evicted.is_some());
  assert!(
    cache
      .get(TableKey::new(
        OrgId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        TableId::new(4)
      ))
      .is_none()
  );
  assert!(
    cache
      .get(TableKey::new(
        OrgId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        TableId::new(5)
      ))
      .is_some()
  );
  Ok(())
}

#[test]
fn cdc_meta_stream_project_table_event_into_invalidation() -> TestResult {
  let key = obj_key(7, 9, 3, 11);
  let header = ObjHeader {
    table_version: 5,
    catalog_epoch: 12,
  };
  let event = CdcEvent {
    start_ts: 100,
    commit_ts: 101,
    op: CdcOp::Insert,
    key: key.clone(),
    value: header.encode().to_vec(),
    old_value: None,
    txn_source: 0,
  };
  let msg = MetaStream::invalidation(&event).ok_or("event was not projected")?;
  assert_eq!(
    msg,
    CatalogInvalidation::Table {
      org_id: 7,
      db_id: 9,
      schema_id: 3,
      table_id: 11,
      new_epoch: 12,
    }
  );
  let range = MetaStream::range();
  match (&range.begin, &range.end) {
    (KeyBound::Included(begin), KeyBound::Excluded(end)) => {
      assert!(key.as_slice() >= begin.as_slice() && key.as_slice() < end.as_slice());
      assert!(is_meta_key(begin));
      assert!(!is_meta_key(end));
    }
    _ => return Err("unexpected meta stream bounds".into()),
  }
  let foreign = CdcEvent {
    key: row_key(FIRST_USER_PHYS_TABLE_ID, None, b"pk"),
    ..event
  };
  assert!(MetaStream::invalidation(&foreign).is_none());
  Ok(())
}

#[test]
fn catalog_roundtrip_full_table_and_typed_meta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let catalog = Catalog::new(kv)?;

    let org = OrgId::new(7);
    let db_meta = DatabaseMeta {
      pg_oid: 20_000,
      db_id: DatabaseId::new(9),
      owner_role_id: RoleId::new(1),
      name: "orders_db".into(),
      datlocale: "en_US".into(),
      datlocprovider: 'c',
      encoding: 6,
      collate: "en_US.utf8".into(),
      ctype: "en_US.utf8".into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
      phys_extent_li: Vec::new(),
      phys_alloc_cursor: 0,
    };
    catalog
      .register_database(org, &db_meta, None, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      catalog
        .get_database(org, DatabaseId::new(9), TimeoutBudget::empty())
        .await?,
      Some(db_meta)
    );

    catalog
      .register_schema(
        &MetaObject {
          org_id: org,
          db_id: DatabaseId::new(9),
          schema_id: SchemaId::new(3),
          object_id: 3,
          name: "public".into(),
          pg_oid: 0,
          version: 1,
          payload: Vec::new(),
        },
        TimeoutBudget::empty(),
      )
      .await?;

    let lease = catalog
      .acquire_gc_lease(
        3,
        LeaseOwnerId::new([2; 16]),
        5,
        60_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or(Error::CorruptValue)?;
    assert_eq!(
      catalog.get_gc_lease(3, TimeoutBudget::empty()).await?,
      Some(lease)
    );

    let mut meta = table_meta(7, 9, 3, 11, 2048, None);
    meta.name = "orders".into();
    meta.pg_oid = FIRST_USER_OID + 1;
    meta.temporary = true;
    meta.unlogged = true;
    meta.replica_identity = ReplicaIdentity::Full;
    meta.relallfrozen = 17;
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta {
        col_id: ColId::new(2),
        name: "qty".into(),
        pg_type: SqlType::Int4,
        elem_type: None,
        typmod: -1,
        not_null: true,
        default_val: Some(OwnedDatum::Int4(5)),
        missing_val: Some(OwnedDatum::Int4(5)),
        attgenerated: GeneratedKind::Stored,
        dropped: false,
        enum_type_oid: None,
        state: SchemaState::Public,
        has_non_finite_numeric: false,
      },
    ];
    meta.constraint_li = vec![ConstraintMeta::not_null(
      "orders_qty_nn",
      NonZeroU32::new(FIRST_USER_OID + 10).expect("non-zero OID"),
      vec![ColId::new(2)],
    )];
    meta.rls = true;
    meta.force_rls = true;
    meta.owner = RoleId::new(7);
    let mut index = IndexMeta::new(
      IndexId::new(4),
      "orders_qty",
      FIRST_USER_OID + 2,
      vec![ColId::new(2)],
    );
    index.include_col_li = vec![ColId::new(1)];
    index.unique = true;
    index.nulls_not_distinct = true;
    index.expr_raw = Some(vec![1, 2, 3]);
    index.pred_raw = Some(vec![9]);
    index.state = IndexState::WriteReorg;
    meta.index_li = vec![index];

    catalog
      .register_table(&meta, 42, TimeoutBudget::empty())
      .await?;
    let loaded = catalog
      .get_table_rc(
        org,
        DatabaseId::new(9),
        SchemaId::new(3),
        TableId::new(11),
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or(Error::CorruptKey)?;
    assert_eq!(*loaded, meta);

    catalog.cache().clear();
    let loaded = catalog
      .get_table_rc(
        org,
        DatabaseId::new(9),
        SchemaId::new(3),
        TableId::new(11),
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or(Error::CorruptKey)?;
    assert_eq!(*loaded, meta);

    let raw = catalog
      .get_raw(&obj_key(7, 9, 3, 11), TimeoutBudget::empty())
      .await?
      .ok_or(Error::CorruptKey)?;
    let header = ObjHeader::decode(&raw)?;
    assert_eq!(header.catalog_epoch, 42);
    assert_eq!(header.table_version, meta.table_version);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn catalog_reject_invalid_table_bound() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let catalog = Catalog::new(kv)?;

    let mut meta = table_meta(1, 1, 1, 1, 1024, Some(0));
    assert!(matches!(
      catalog
        .register_table(&meta, 1, TimeoutBudget::empty())
        .await,
      Err(Error::InvalidTable { .. })
    ));

    meta.scope_id = None;
    meta.phys_table_id = 1;
    assert!(matches!(
      catalog
        .register_table(&meta, 1, TimeoutBudget::empty())
        .await,
      Err(Error::InvalidTable { .. })
    ));

    meta.phys_table_id = 1024;
    meta.column_li[0].col_id = ColId::new(0);
    assert!(matches!(
      catalog
        .register_table(&meta, 1, TimeoutBudget::empty())
        .await,
      Err(Error::InvalidTable { .. })
    ));

    meta.column_li[0].col_id = ColId::new(1);
    meta.pg_oid = 16_383;
    assert!(matches!(
      catalog
        .register_table(&meta, 1, TimeoutBudget::empty())
        .await,
      Err(Error::ReservedOid { .. })
    ));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn mode_b_dedicated_and_mode_a_shared_table_metadata_validate() -> TestResult {
  let shared = table_meta(1, 2, 3, 4, 1024, Some(77));
  assert!(shared.is_shared());
  assert_eq!(shared.scope_id, Some(ScopeId::new(77)));
  let dedicated = table_meta(1, 2, 3, 5, 2048, None);
  assert!(!dedicated.is_shared());
  let index = IndexMeta::new(IndexId::new(1), "idx", FIRST_USER_OID, vec![ColId::new(1)]);
  assert_eq!(index.key_col_li.len(), 1);
  Ok(())
}
