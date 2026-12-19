//! Single-snapshot database deletion, coordination leases and cache fencing.
use std::error;

use anydb_base::{
  ColId, DatabaseId, LeaseOwnerId, NodeId, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId,
  TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, CancelAuth, CancelReason, CancelSignal, Catalog,
  CatalogCache, CatalogInvalidation, ColumnMeta, DatabaseMeta, DdlLease, FIRST_USER_OID,
  MAX_CANCEL_SECRET_LEN, MetaKind, MetaObject, NodeLease, PgTableExt, ReplicaIdentity, SchemaDiff,
  SchemaDiffKind, SchemaVer, SubLease, TableExt, TableExtList, TableKey, TableMeta, enum_key,
  ext_key, obj_key, oid_key, policy_key, pub_key, repl_slot_key, repl_snapshot_key,
  schema_diff_key, schema_key, schema_ver_key, seq_key, sub_key, trigger_key, view_key,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn catalog(cluster: &MockCluster) -> TestResult2<Catalog<MockTiKvClient>> {
  Ok(Catalog::new(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))?)
}

type TestResult2<T> = Result<T, Box<dyn error::Error>>;

fn public_schema(org_id: OrgId, db_id: DatabaseId, schema_id: SchemaId) -> MetaObject {
  MetaObject {
    org_id,
    db_id,
    schema_id,
    object_id: schema_id.get(),
    name: "public".into(),
    pg_oid: 0,
    version: 1,
    payload: Vec::new(),
  }
}

fn database_meta() -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID,
    db_id: DatabaseId::new(2),
    owner_role_id: RoleId::new(1),
    name: "app".into(),
    datlocale: "C".into(),
    datlocprovider: 'c',
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
  }
}

fn table_meta(pg_oid: u32) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid,
    phys_table_id: 2048,
    scope_id: Some(ScopeId::new(9)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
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

#[test]
fn delete_database_removes_every_namespace_row_in_one_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    catalog
      .register_database(
        OrgId::new(1),
        &database_meta(),
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    catalog
      .register_schema(
        &public_schema(OrgId::new(1), DatabaseId::new(2), SchemaId::new(3)),
        TimeoutBudget::empty(),
      )
      .await?;
    catalog
      .register_table(&table_meta(FIRST_USER_OID + 1), 1, TimeoutBudget::empty())
      .await?;
    let schema_row = schema_key(1, 2, 3);
    let extra_obj = obj_key(1, 2, 3, 5);
    let extra_oid = oid_key(1, 2, FIRST_USER_OID + 2);
    let ver_row = schema_ver_key(1, 2);
    let diff_row = schema_diff_key(1, 2, 9);
    let diff = SchemaDiff {
      version: 9,
      kind: SchemaDiffKind::Create,
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(2),
      schema_id: SchemaId::new(3),
      old_schema_id: None,
      table_id: TableId::new(4),
      old_table_id: None,
      payload: Vec::new(),
    }
    .encode()?;
    catalog
      .put_raw(&schema_row, b"schema", TimeoutBudget::empty())
      .await?;
    catalog
      .put_raw(&extra_obj, b"obj", TimeoutBudget::empty())
      .await?;
    catalog
      .put_raw(&extra_oid, b"oid", TimeoutBudget::empty())
      .await?;
    catalog
      .put_raw(&ver_row, b"ver", TimeoutBudget::empty())
      .await?;
    catalog
      .put_raw(&diff_row, &diff, TimeoutBudget::empty())
      .await?;
    let object_key_li = [
      view_key(1, 2, 3, 4),
      seq_key(1, 2, 3, 4),
      enum_key(1, 2, 3, 4),
      policy_key(1, 2, 3, 4),
      trigger_key(1, 2, 3, 4),
      pub_key(1, 2, 3, 4),
      sub_key(1, 2, 3, 4),
      ext_key(1, 2, 3, 4),
    ];
    for key in &object_key_li {
      catalog
        .put_raw(key, b"object", TimeoutBudget::empty())
        .await?;
    }
    let repl_key_li = [repl_slot_key(1, 2, 9), repl_snapshot_key(1, 2, 9)];
    for key in &repl_key_li {
      catalog
        .put_raw(key, b"replication", TimeoutBudget::empty())
        .await?;
    }

    catalog
      .delete_database(OrgId::new(1), DatabaseId::new(2), TimeoutBudget::empty())
      .await?;

    assert!(
      catalog
        .get_database(OrgId::new(1), DatabaseId::new(2), TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert!(
      catalog
        .list_table_li(OrgId::new(1), DatabaseId::new(2), TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    let mut gone_li = vec![schema_row, extra_obj, extra_oid, diff_row, ver_row];
    gone_li.extend(object_key_li);
    gone_li.extend(repl_key_li);
    for key in gone_li {
      assert!(
        catalog
          .get_raw(&key, TimeoutBudget::empty())
          .await?
          .is_none()
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn reserved_database_zero_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let mut meta = database_meta();
    meta.db_id = DatabaseId::new(0);
    assert!(
      catalog
        .register_database(OrgId::new(1), &meta, None, TimeoutBudget::empty())
        .await
        .is_err()
    );
    assert!(
      catalog
        .get_database(OrgId::new(1), DatabaseId::new(0), TimeoutBudget::empty())
        .await
        .is_err()
    );
    assert!(
      catalog
        .delete_database(OrgId::new(1), DatabaseId::new(0), TimeoutBudget::empty())
        .await
        .is_err()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn non_pg_table_skips_the_reverse_oid_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    catalog
      .register_database(
        OrgId::new(1),
        &database_meta(),
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    catalog
      .register_schema(
        &public_schema(OrgId::new(1), DatabaseId::new(2), SchemaId::new(3)),
        TimeoutBudget::empty(),
      )
      .await?;
    let meta = table_meta(0);
    catalog
      .register_table_with_ext(&meta, 1, &TableExtList::default(), TimeoutBudget::empty())
      .await?;
    assert!(
      catalog
        .get_table_rc(
          OrgId::new(1),
          DatabaseId::new(2),
          SchemaId::new(3),
          TableId::new(4),
          TimeoutBudget::empty()
        )
        .await?
        .is_some()
    );
    // No OID is defined, so no reverse row may exist.
    assert!(
      catalog
        .lookup_oid(1, 2, 0, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn node_lease_and_schema_diff_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let owner = LeaseOwnerId::new([7; 16]);
    let template = NodeLease {
      node_id: NodeId::new(7).ok_or("node id")?,
      owner_id: owner,
      expire_ts_ms: 0,
      applied_schema_ver: 42,
      oldest_active_start_ts: 99,
    };
    let lease = catalog
      .acquire_node_lease(template, 60_000, TimeoutBudget::empty())
      .await?
      .ok_or("node lease must be acquired")?;
    assert_eq!(lease.node_id.get(), 7);
    assert_eq!(lease.applied_schema_ver, 42);
    assert_eq!(lease.oldest_active_start_ts, 99);
    assert_eq!(
      catalog.get_node_lease(7, TimeoutBudget::empty()).await?,
      Some(lease)
    );
    assert_eq!(
      catalog.list_node_lease_li(TimeoutBudget::empty()).await?,
      vec![lease]
    );
    assert!(
      catalog
        .release_node_lease(7, owner, TimeoutBudget::empty())
        .await?
    );
    assert!(
      catalog
        .get_node_lease(7, TimeoutBudget::empty())
        .await?
        .is_none()
    );

    let ver = SchemaVer {
      version: 5,
      updated_ts_ms: 123,
    };
    // The fence row is seeded through the raw entry; only the reads stay on
    // the typed API, so no bypass of the publish path is exercised here.
    catalog
      .put_raw(
        &schema_ver_key(OrgId::new(1).get(), DatabaseId::new(2).get()),
        &ver.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(
      catalog
        .get_schema_ver(OrgId::new(1), DatabaseId::new(2), TimeoutBudget::empty())
        .await?,
      Some(ver)
    );

    let diff = SchemaDiff {
      version: 5,
      kind: SchemaDiffKind::Create,
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(2),
      schema_id: SchemaId::new(3),
      old_schema_id: None,
      table_id: TableId::new(4),
      old_table_id: None,
      payload: vec![1, 2, 3],
    };
    catalog
      .put_raw(
        &schema_diff_key(diff.org_id.get(), diff.db_id.get(), diff.version),
        &diff.encode()?,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(
      catalog.list_schema_diff_li(TimeoutBudget::empty()).await?,
      vec![diff]
    );

    let ddl = catalog
      .acquire_ddl_shard_lease(
        3,
        DdlLease {
          owner_id: owner,
          lease_epoch: 0,
          expire_ts_ms: 0,
          job_id: 11,
        },
        60_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("ddl lease must be acquired")?;
    assert_eq!(ddl.job_id, 11);
    assert_eq!(ddl.lease_epoch, 1);
    assert_eq!(
      catalog
        .get_ddl_shard_lease(3, TimeoutBudget::empty())
        .await?,
      Some(ddl)
    );
    assert!(
      catalog
        .release_ddl_shard_lease(3, owner, ddl.lease_epoch, TimeoutBudget::empty())
        .await?
    );

    let advisory = catalog
      .acquire_advisory_lock(
        1,
        2,
        AdvisoryLock {
          owner_id: owner,
          expire_ts_ms: 0,
          kind: AdvisoryKind::Big,
          lock_id: 77,
        },
        60_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("advisory lock must be acquired")?;
    assert_eq!(advisory.lock_id, 77);
    assert_eq!(
      catalog
        .get_advisory_lock(
          1,
          2,
          AdvisoryLockId::new(AdvisoryKind::Big, 77),
          TimeoutBudget::empty()
        )
        .await?,
      Some(advisory)
    );
    assert!(
      catalog
        .release_advisory_lock(
          1,
          2,
          AdvisoryLockId::new(AdvisoryKind::Big, 77),
          owner,
          TimeoutBudget::empty()
        )
        .await?
    );

    let sub = catalog
      .acquire_sub_lease(
        1,
        2,
        SubLease {
          owner_id: owner,
          expire_ts_ms: 0,
          slot_id: 5,
        },
        60_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("subscription lease must be acquired")?;
    assert_eq!(sub.slot_id, 5);
    assert_eq!(
      catalog
        .get_sub_lease(1, 2, 5, TimeoutBudget::empty())
        .await?,
      Some(sub)
    );
    assert!(
      catalog
        .release_sub_lease(1, 2, 5, owner, TimeoutBudget::empty())
        .await?
    );

    let signal = CancelSignal {
      origin_id: LeaseOwnerId::new([11; 16]),
      expire_ts_ms: 5_000,
      pid: 88,
      reason: CancelReason::Cancel,
      auth: CancelAuth::wire_secret(&[7; MAX_CANCEL_SECRET_LEN]).ok_or("wire secret")?,
    };
    catalog
      .put_cancel_signal(7, 88, &signal, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      catalog
        .get_cancel_signal(7, 88, TimeoutBudget::empty())
        .await?,
      Some(signal)
    );
    assert!(signal.admits(88, Some(&[7; MAX_CANCEL_SECRET_LEN])));
    assert!(!signal.admits(88, Some(&[8; MAX_CANCEL_SECRET_LEN])));
    assert!(!signal.admits(89, Some(&[7; MAX_CANCEL_SECRET_LEN])));
    // Empty and over-long secrets are rejected instead of being padded.
    assert!(CancelAuth::wire_secret(&[]).is_none());
    assert!(CancelAuth::wire_secret(&[1; MAX_CANCEL_SECRET_LEN + 1]).is_none());
    // A trailing zero is part of the secret, not padding.
    let one = CancelAuth::wire_secret(&[1]).ok_or("one-byte secret")?;
    let two = CancelAuth::wire_secret(&[1, 0]).ok_or("two-byte secret")?;
    assert_ne!(one, two);
    assert!(!one.verify(&[1, 0]));
    assert!(two.verify(&[1, 0]));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn clear_all_invalidation_empties_the_whole_cache() -> TestResult {
  let cache = CatalogCache::new(8)?;
  cache.put(table_meta(FIRST_USER_OID));
  let mut other = table_meta(FIRST_USER_OID + 1);
  other.table_id = TableId::new(5);
  cache.put(other);
  assert_eq!(cache.len(), 2);
  let key = TableKey::new(
    OrgId::new(1),
    DatabaseId::new(2),
    SchemaId::new(3),
    TableId::new(4),
  );
  assert!(cache.get(key).is_some());
  let msg = CatalogInvalidation::All {
    new_epoch: u64::MAX,
  };
  assert!(msg.is_clear_all());
  assert!(cache.apply_invalidation(msg).is_none());
  assert!(cache.is_empty());
  Ok(())
}

#[test]
fn table_upsert_move_delete_and_db_scan_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let src_schema = SchemaId::new(3);
    let dst_schema = SchemaId::new(8);
    catalog
      .register_database(org_id, &database_meta(), None, budget)
      .await?;
    for (sid, sname) in [(src_schema, "s_src"), (dst_schema, "s_dst")] {
      catalog
        .put_schema(
          &MetaObject {
            org_id,
            db_id,
            schema_id: sid,
            object_id: sid.get(),
            name: sname.into(),
            pg_oid: 0,
            version: 1,
            payload: vec![1],
          },
          budget,
        )
        .await?;
    }

    let mut meta = table_meta(FIRST_USER_OID + 10);
    let ext_v1 = TableExtList::new(vec![TableExt::Pg(PgTableExt {
      reloption_raw: b"v1".to_vec(),
      toast_rel_id: 0,
    })]);
    catalog
      .register_table_with_ext(&meta, 1, &ext_v1, budget)
      .await?;

    meta.table_version = 2;
    let ext_v2 = TableExtList::new(vec![TableExt::Pg(PgTableExt {
      reloption_raw: b"v2".to_vec(),
      toast_rel_id: 0,
    })]);
    catalog
      .put_table_with_ext(&meta, 2, &ext_v2, budget)
      .await?;
    let loaded = catalog
      .list_table_with_ext_li(org_id, db_id, budget)
      .await?;
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].0.table_version, 2);
    assert_eq!(
      loaded[0].1.pg().map(|pg| pg.reloption_raw.as_slice()),
      Some(b"v2".as_slice())
    );

    meta.schema_id = dst_schema;
    meta.table_version = 3;
    catalog
      .move_table_with_ext(src_schema, &meta, 3, &ext_v2, budget)
      .await?;
    assert!(
      catalog
        .get_table_rc(org_id, db_id, src_schema, meta.table_id, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_table_rc(org_id, db_id, dst_schema, meta.table_id, budget)
        .await?
        .is_some()
    );
    assert_eq!(
      catalog
        .lookup_oid(org_id.get(), db_id.get(), meta.pg_oid, budget)
        .await?,
      Some(obj_key(
        org_id.get(),
        db_id.get(),
        dst_schema.get(),
        meta.table_id.get()
      ))
    );

    for (sid, oid_num, vname) in [(src_schema, 101_u64, "v_a"), (dst_schema, 102_u64, "v_b")] {
      catalog
        .put_view(
          &MetaObject {
            org_id,
            db_id,
            schema_id: sid,
            object_id: oid_num,
            name: vname.into(),
            pg_oid: 0,
            version: 1,
            payload: vec![9],
          },
          budget,
        )
        .await?;
    }
    let view_li = catalog
      .list_meta_object_db_li(MetaKind::View, org_id, db_id, budget)
      .await?;
    assert_eq!(view_li.len(), 2);

    catalog
      .delete_table(
        TableKey::new(org_id, db_id, dst_schema, meta.table_id),
        meta.pg_oid,
        budget,
      )
      .await?;
    assert!(
      catalog
        .get_table_rc(org_id, db_id, dst_schema, meta.table_id, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .lookup_oid(org_id.get(), db_id.get(), meta.pg_oid, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .list_table_with_ext_li(org_id, db_id, budget)
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k5c_lease_state_machine_consistent_across_kinds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let owner_a = LeaseOwnerId::new([1; 16]);
    let owner_b = LeaseOwnerId::new([2; 16]);
    let ttl_ms = 60_000;

    let gc = catalog
      .acquire_gc_lease(9, owner_a, 5, ttl_ms, budget)
      .await?
      .ok_or("gc lease must be acquired")?;
    assert_eq!(gc.lease_epoch, 5);
    assert!(
      catalog
        .acquire_gc_lease(9, owner_b, 6, ttl_ms, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .renew_gc_lease(9, owner_b, gc.lease_epoch, ttl_ms, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .renew_gc_lease(9, owner_a, gc.lease_epoch + 1, ttl_ms, budget)
        .await?
        .is_none()
    );
    let gc_next = catalog
      .renew_gc_lease(9, owner_a, gc.lease_epoch, ttl_ms, budget)
      .await?
      .ok_or("gc lease must renew")?;
    assert_eq!(gc_next.lease_epoch, gc.lease_epoch);
    assert!(
      !catalog
        .release_gc_lease(9, owner_b, gc.lease_epoch, budget)
        .await?
    );
    assert!(
      !catalog
        .release_gc_lease(9, owner_a, gc.lease_epoch + 1, budget)
        .await?
    );
    assert!(
      catalog
        .release_gc_lease(9, owner_a, gc.lease_epoch, budget)
        .await?
    );
    assert!(catalog.get_gc_lease(9, budget).await?.is_none());

    let node_id = NodeId::new(7).ok_or("node id")?;
    let node_template = NodeLease {
      node_id,
      owner_id: owner_a,
      expire_ts_ms: 0,
      applied_schema_ver: 1,
      oldest_active_start_ts: 2,
    };
    let node = catalog
      .acquire_node_lease(node_template, ttl_ms, budget)
      .await?
      .ok_or("node lease must be acquired")?;
    assert_eq!(node.applied_schema_ver, 1);
    assert!(
      catalog
        .acquire_node_lease(
          NodeLease {
            owner_id: owner_b,
            ..node_template
          },
          ttl_ms,
          budget
        )
        .await?
        .is_none()
    );
    let node_next = catalog
      .renew_node_lease(
        NodeLease {
          owner_id: owner_a,
          applied_schema_ver: 3,
          oldest_active_start_ts: 4,
          ..node_template
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("node lease must renew")?;
    assert_eq!(node_next.applied_schema_ver, 3);
    assert_eq!(node_next.oldest_active_start_ts, 4);
    assert!(!catalog.release_node_lease(7, owner_b, budget).await?);
    assert!(catalog.release_node_lease(7, owner_a, budget).await?);
    assert!(catalog.get_node_lease(7, budget).await?.is_none());

    let ddl = catalog
      .acquire_ddl_shard_lease(
        3,
        DdlLease {
          owner_id: owner_a,
          lease_epoch: 0,
          expire_ts_ms: 0,
          job_id: 11,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("ddl lease must be acquired")?;
    assert_eq!(ddl.lease_epoch, 1);
    assert!(
      catalog
        .acquire_ddl_shard_lease(
          3,
          DdlLease {
            owner_id: owner_b,
            lease_epoch: 0,
            expire_ts_ms: 0,
            job_id: 11,
          },
          ttl_ms,
          budget
        )
        .await?
        .is_none()
    );
    let ddl_next = catalog
      .renew_ddl_shard_lease(
        3,
        DdlLease {
          owner_id: owner_a,
          lease_epoch: ddl.lease_epoch,
          expire_ts_ms: 0,
          job_id: 12,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("ddl lease must renew")?;
    assert_eq!(ddl_next.lease_epoch, ddl.lease_epoch);
    assert_eq!(ddl_next.job_id, 12);
    assert!(
      catalog
        .renew_ddl_shard_lease(
          3,
          DdlLease {
            owner_id: owner_a,
            lease_epoch: ddl.lease_epoch + 1,
            expire_ts_ms: 0,
            job_id: 12,
          },
          ttl_ms,
          budget
        )
        .await?
        .is_none()
    );
    assert!(
      !catalog
        .release_ddl_shard_lease(3, owner_a, ddl.lease_epoch + 1, budget)
        .await?
    );
    assert!(
      catalog
        .release_ddl_shard_lease(3, owner_a, ddl.lease_epoch, budget)
        .await?
    );
    assert!(catalog.get_ddl_shard_lease(3, budget).await?.is_none());

    let id = AdvisoryLockId::new(AdvisoryKind::Big, 77);
    let advisory_template = AdvisoryLock {
      owner_id: owner_a,
      expire_ts_ms: 0,
      kind: id.kind,
      lock_id: id.value,
    };
    let advisory = catalog
      .acquire_advisory_lock(1, 2, advisory_template, ttl_ms, budget)
      .await?
      .ok_or("advisory lock must be acquired")?;
    assert_eq!(advisory.id(), id);
    assert!(
      catalog
        .acquire_advisory_lock(
          1,
          2,
          AdvisoryLock {
            owner_id: owner_b,
            ..advisory_template
          },
          ttl_ms,
          budget
        )
        .await?
        .is_none()
    );
    let advisory_next = catalog
      .renew_advisory_lock(1, 2, advisory_template, ttl_ms, budget)
      .await?
      .ok_or("advisory lock must renew")?;
    assert_eq!(advisory_next.id(), id);
    assert!(
      !catalog
        .release_advisory_lock(1, 2, id, owner_b, budget)
        .await?
    );
    assert!(
      catalog
        .release_advisory_lock(1, 2, id, owner_a, budget)
        .await?
    );
    assert!(catalog.get_advisory_lock(1, 2, id, budget).await?.is_none());

    let sub_template = SubLease {
      owner_id: owner_a,
      expire_ts_ms: 0,
      slot_id: 5,
    };
    let sub = catalog
      .acquire_sub_lease(1, 2, sub_template, ttl_ms, budget)
      .await?
      .ok_or("sub lease must be acquired")?;
    assert_eq!(sub.slot_id, 5);
    assert!(
      catalog
        .acquire_sub_lease(
          1,
          2,
          SubLease {
            owner_id: owner_b,
            ..sub_template
          },
          ttl_ms,
          budget
        )
        .await?
        .is_none()
    );
    let sub_next = catalog
      .renew_sub_lease(1, 2, sub_template, ttl_ms, budget)
      .await?
      .ok_or("sub lease must renew")?;
    assert_eq!(sub_next.slot_id, 5);
    assert!(!catalog.release_sub_lease(1, 2, 5, owner_b, budget).await?);
    assert!(catalog.release_sub_lease(1, 2, 5, owner_a, budget).await?);
    assert!(catalog.get_sub_lease(1, 2, 5, budget).await?.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
