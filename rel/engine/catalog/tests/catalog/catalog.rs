//! Catalog namespace, allocator, cache and CDC invalidation behaviour.

use core::num::NonZeroU32;
use std::error;

use anydb_base::{
  ColId, DatabaseId, IndexId, KeyBound, LeaseOwnerId, OrgId, OwnedDatum, RoleId, SchemaId, TableId,
  TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, CatalogCache, CatalogInvalidation, ColumnMeta, ConstraintMeta, DatabaseMeta, Error,
  FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, GcLease, GeneratedKind, IndexMeta, MetaObject,
  MetaStream, ObjHeader, ReplicaIdentity, SchemaState, TableKey, TableMeta, db_key, is_meta_key,
  is_user_oid, obj_key, oid_key, parse_obj_key, table_prefix_with,
};
use anydb_spi_kv::{CdcEvent, CdcOp};
use anydb_spi_rel::IndexState;
use anydb_spi_type::{EngineId, SqlType};
use hio::MockRuntime;
use hlc_clock::HlcTs;

use super::support::TestCluster;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta(org: u64, db: u64, schema: u64, table: u64, phys: i64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(schema),
    table_id: TableId::new(table),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: phys,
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

fn row_key(phys: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = table_prefix_with(phys, handle.len());
  key.extend_from_slice(handle);
  key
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
  let mut org_role_key = table_prefix_with(18, 18);
  org_role_key.extend_from_slice(&1_u64.to_be_bytes());
  org_role_key.push(b'r');
  org_role_key.push(EngineId::PG.get() as u8);
  org_role_key.extend_from_slice(&1_u64.to_be_bytes());
  assert!(is_meta_key(&org_role_key));
  let mut org_key = table_prefix_with(16, 9);
  org_key.push(b'r');
  org_key.extend_from_slice(&1_u64.to_be_bytes());
  assert!(is_meta_key(&org_key));
  assert!(!is_meta_key(&row_key(FIRST_USER_PHYS_TABLE_ID, b"x")));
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
  assert!(matches!(GcLease::decode(&raw), Err(Error::CorruptValue)));
  Ok(())
}

#[test]
fn single_key_put_uses_one_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(cluster.store()?)?;
    cluster.reset_counts();
    catalog
      .put_raw(b"catalog-key", b"catalog-value", TimeoutBudget::empty())
      .await?;
    assert_eq!(cluster.begin_cnt(), 1);
    assert_eq!(cluster.commit_cnt(), 1);
    assert_eq!(
      catalog
        .get_raw(b"catalog-key", TimeoutBudget::empty())
        .await?,
      Some(b"catalog-value".to_vec())
    );
    Ok(())
  }))
}

#[test]
fn gc_lease_acquire_and_renew_reject_a_stale_owner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(cluster.store()?)?;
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
  }))
}

#[test]
fn gc_lease_cas_loses_after_a_competing_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(cluster.store()?)?;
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
  }))
}

#[test]
fn reclaim_returns_half_the_slot_to_the_executor() -> TestResult {
  let cache = CatalogCache::new(8)?;
  for id in 1..=8_u64 {
    cache.put(table_meta(1, 2, 3, id, 4096 + id as i64));
  }
  assert_eq!(cache.len(), 8);
  cache.reclaim();
  assert_eq!(cache.len(), 4);
  assert!(
    cache
      .get(TableKey::new(
        OrgId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        TableId::new(8),
      ))
      .is_some()
  );
  assert!(
    cache
      .get(TableKey::new(
        OrgId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        TableId::new(1),
      ))
      .is_none()
  );
  Ok(())
}

#[test]
fn invalidation_evicts_only_the_target_table() -> TestResult {
  let cache = CatalogCache::new(8)?;
  let first = table_meta(1, 2, 3, 4, 4096);
  let second = table_meta(1, 2, 3, 5, 4097);
  cache.put(first.clone());
  cache.put(second.clone());
  assert_eq!(
    cache
      .get(TableKey::new(
        OrgId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        TableId::new(4)
      ))
      .map(|meta| meta.table_id),
    Some(TableId::new(4))
  );

  let msg = CatalogInvalidation::Table {
    org_id: 1,
    db_id: 2,
    schema_id: 3,
    table_id: 4,
    new_epoch: 9,
  };
  let evicted = cache.apply_invalidation(msg);
  assert_eq!(
    evicted.map(|cached| cached.meta.table_id),
    Some(TableId::new(4))
  );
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
  assert_eq!(
    cache
      .get(TableKey::new(
        OrgId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        TableId::new(5)
      ))
      .map(|meta| meta.table_id),
    Some(TableId::new(5))
  );
  Ok(())
}

#[test]
fn cdc_meta_stream_project_table_event_into_invalidation() -> TestResult {
  let key = obj_key(7, 9, 3, 11);
  let header = ObjHeader::new(5, 12);
  let event = CdcEvent {
    start_ts: HlcTs::new(101, 0),
    commit_ts: HlcTs::new(101, 0),
    seq: 1,
    txn_source: 0,
    op: CdcOp::Put,
    key: key.clone(),
    val: Some(header.encode().to_vec()),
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
    key: row_key(FIRST_USER_PHYS_TABLE_ID, b"pk"),
    ..event
  };
  assert!(MetaStream::invalidation(&foreign).is_none());
  Ok(())
}

#[test]
fn catalog_roundtrip_full_table_and_typed_meta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let kv = cluster.store()?;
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

    let mut meta = table_meta(7, 9, 3, 11, 5120);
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
  }))?;
  Ok(())
}

#[test]
fn catalog_reject_invalid_table_bound() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let kv = cluster.store()?;
    let catalog = Catalog::new(kv)?;

    let mut meta = table_meta(1, 1, 1, 1, 4096);
    meta.phys_table_id = 1;
    assert!(matches!(
      catalog
        .register_table(&meta, 1, TimeoutBudget::empty())
        .await,
      Err(Error::InvalidTable { .. })
    ));

    meta.phys_table_id = 4096;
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
  }))?;
  Ok(())
}

#[test]
fn gv10_16_catalog_rejects_swapped_table_descriptor_under_another_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let kv = cluster.store()?;
    let catalog = Catalog::new(kv)?;

    let org = OrgId::new(7);
    let db = DatabaseId::new(9);
    let schema = SchemaId::new(3);
    let target_schema = SchemaId::new(4);
    let db_meta = DatabaseMeta {
      pg_oid: 20_000,
      db_id: db,
      owner_role_id: RoleId::new(1),
      name: "aad_db".into(),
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
    for (sid, name) in [(schema, "public"), (target_schema, "archive")] {
      catalog
        .register_schema(
          &MetaObject {
            org_id: org,
            db_id: db,
            schema_id: sid,
            object_id: sid.get(),
            name: name.into(),
            pg_oid: 0,
            version: 1,
            payload: Vec::new(),
          },
          TimeoutBudget::empty(),
        )
        .await?;
    }

    let mut tbl_a = table_meta(org.get(), db.get(), schema.get(), 11, 5120);
    tbl_a.name = "tbl_a".into();
    tbl_a.pg_oid = FIRST_USER_OID + 1;
    let mut tbl_b = table_meta(org.get(), db.get(), schema.get(), 12, 5121);
    tbl_b.name = "tbl_b".into();
    tbl_b.pg_oid = FIRST_USER_OID + 2;

    catalog
      .register_table(&tbl_a, 1, TimeoutBudget::empty())
      .await?;
    catalog
      .register_table(&tbl_b, 1, TimeoutBudget::empty())
      .await?;

    // Overwrite tbl_b's object key with tbl_a's valid encoded frame (swapped payload).
    let raw_a = catalog
      .get_raw(
        &obj_key(org.get(), db.get(), schema.get(), tbl_a.table_id.get()),
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or(Error::CorruptKey)?;
    catalog
      .put_raw(
        &obj_key(org.get(), db.get(), schema.get(), tbl_b.table_id.get()),
        &raw_a,
        TimeoutBudget::empty(),
      )
      .await?;
    catalog.cache().clear();

    assert!(matches!(
      catalog
        .get_table_by_name(org, db, schema, "tbl_b", TimeoutBudget::empty())
        .await,
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      catalog.list_table_li(org, db, TimeoutBudget::empty()).await,
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      catalog
        .list_table_with_ext_li(org, db, TimeoutBudget::empty())
        .await,
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      catalog.backup_catalog_scan(TimeoutBudget::empty()).await,
      Err(Error::CorruptValue)
    ));

    let mut moved_b = tbl_b.clone();
    moved_b.schema_id = target_schema;
    moved_b.table_version += 1;
    assert!(matches!(
      catalog
        .move_table_with_ext(
          schema,
          &moved_b,
          2,
          &Default::default(),
          TimeoutBudget::empty()
        )
        .await,
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      catalog
        .delete_table(
          TableKey::new(org, db, schema, tbl_b.table_id),
          tbl_b.pg_oid,
          TimeoutBudget::empty()
        )
        .await,
      Err(Error::CorruptValue)
    ));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}
