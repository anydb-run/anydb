//! Single-snapshot database deletion, coordination leases and cache fencing.

use std::error;

use anydb_base::{
  ColId, DatabaseId, LeaseOwnerId, NodeId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId,
  TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, CancelAuth, CancelReason, CancelSignal, Catalog,
  CatalogCache, CatalogInvalidation, ColumnMeta, DatabaseMeta, DdlLease, FIRST_USER_OID,
  MAX_CANCEL_SECRET_LEN, MetaKind, MetaObject, NodeLease, PgTableExt, ReplicaIdentity, SchemaDiff,
  SchemaDiffKind, SchemaVer, SubLease, TableExt, TableExtList, TableKey, TableMeta, TenantMeta,
  enum_key, ext_key, obj_key, oid_key, policy_key, pub_key, repl_slot_key, repl_snapshot_key,
  schema_diff_key, schema_key, schema_ver_key, seq_key, sub_key, trigger_key, view_key,
};
use anydb_kv::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn catalog(cluster: &MockCluster) -> TestResult2<Catalog<MockTiKvClient>> {
  Ok(Catalog::new(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))?)
}

type TestResult2<T> = Result<T, Box<dyn error::Error>>;

fn tenant_meta() -> TenantMeta {
  TenantMeta {
    tenant_id: TenantId::new(1),
    name: "acme".into(),
    catalog_epoch: 1,
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    require_tls: false,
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
  }
}

fn table_meta(pg_oid: u32) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(1),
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
      .register_tenant(&tenant_meta(), TimeoutBudget::empty())
      .await?;
    catalog
      .register_database(TenantId::new(1), &database_meta(), TimeoutBudget::empty())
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
      tenant_id: TenantId::new(1),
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
      .delete_database(TenantId::new(1), DatabaseId::new(2), TimeoutBudget::empty())
      .await?;

    assert!(
      catalog
        .get_database(TenantId::new(1), DatabaseId::new(2), TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert!(
      catalog
        .list_table_li(TenantId::new(1), DatabaseId::new(2), TimeoutBudget::empty())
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
        .register_database(TenantId::new(1), &meta, TimeoutBudget::empty())
        .await
        .is_err()
    );
    assert!(
      catalog
        .get_database(TenantId::new(1), DatabaseId::new(0), TimeoutBudget::empty())
        .await
        .is_err()
    );
    assert!(
      catalog
        .delete_database(TenantId::new(1), DatabaseId::new(0), TimeoutBudget::empty())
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
      .register_database(TenantId::new(1), &database_meta(), TimeoutBudget::empty())
      .await?;
    let meta = table_meta(0);
    catalog
      .register_table_with_ext(&meta, 1, &TableExtList::default(), TimeoutBudget::empty())
      .await?;
    assert!(
      catalog
        .get_table(
          TenantId::new(1),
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
    catalog
      .put_schema_ver(
        TenantId::new(1),
        DatabaseId::new(2),
        ver,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(
      catalog
        .get_schema_ver(TenantId::new(1), DatabaseId::new(2), TimeoutBudget::empty())
        .await?,
      Some(ver)
    );

    let diff = SchemaDiff {
      version: 5,
      kind: SchemaDiffKind::Create,
      tenant_id: TenantId::new(1),
      db_id: DatabaseId::new(2),
      schema_id: SchemaId::new(3),
      old_schema_id: None,
      table_id: TableId::new(4),
      old_table_id: None,
      payload: vec![1, 2, 3],
    };
    catalog
      .put_schema_diff(&diff, TimeoutBudget::empty())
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
      auth: CancelAuth::WireSecret([7; MAX_CANCEL_SECRET_LEN]),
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
    TenantId::new(1),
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
    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::new(2);
    let src_schema = SchemaId::new(3);
    let dst_schema = SchemaId::new(8);
    catalog.register_tenant(&tenant_meta(), budget).await?;
    catalog
      .register_database(tenant_id, &database_meta(), budget)
      .await?;
    for (sid, sname) in [(src_schema, "s_src"), (dst_schema, "s_dst")] {
      catalog
        .put_schema(
          &MetaObject {
            tenant_id,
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
      .list_table_with_ext_li(tenant_id, db_id, budget)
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
        .get_table(tenant_id, db_id, src_schema, meta.table_id, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_table(tenant_id, db_id, dst_schema, meta.table_id, budget)
        .await?
        .is_some()
    );
    assert_eq!(
      catalog
        .lookup_oid(tenant_id.get(), db_id.get(), meta.pg_oid, budget)
        .await?,
      Some(obj_key(
        tenant_id.get(),
        db_id.get(),
        dst_schema.get(),
        meta.table_id.get()
      ))
    );

    for (sid, oid_num, vname) in [(src_schema, 101_u64, "v_a"), (dst_schema, 102_u64, "v_b")] {
      catalog
        .put_view(
          &MetaObject {
            tenant_id,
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
      .list_meta_object_db_li(MetaKind::View, tenant_id, db_id, budget)
      .await?;
    assert_eq!(view_li.len(), 2);

    catalog
      .delete_table(
        TableKey::new(tenant_id, db_id, dst_schema, meta.table_id),
        meta.pg_oid,
        budget,
      )
      .await?;
    assert!(
      catalog
        .get_table(tenant_id, db_id, dst_schema, meta.table_id, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .lookup_oid(tenant_id.get(), db_id.get(), meta.pg_oid, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .list_table_with_ext_li(tenant_id, db_id, budget)
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_bundle_move_and_delete_carry_dependent_meta_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::new(2);
    let src_schema = SchemaId::new(3);
    let dst_schema = SchemaId::new(8);
    catalog.register_tenant(&tenant_meta(), budget).await?;
    catalog
      .register_database(tenant_id, &database_meta(), budget)
      .await?;
    for (sid, sname) in [(src_schema, "s_src"), (dst_schema, "s_dst")] {
      catalog
        .put_schema(
          &MetaObject {
            tenant_id,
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

    let meta = table_meta(FIRST_USER_OID + 20);
    catalog.register_table(&meta, 1, budget).await?;
    let policy = MetaObject {
      tenant_id,
      db_id,
      schema_id: src_schema,
      object_id: 201,
      name: "p".into(),
      pg_oid: 0,
      version: 1,
      payload: vec![7],
    };
    let trigger = MetaObject {
      tenant_id,
      db_id,
      schema_id: src_schema,
      object_id: 202,
      name: "trg".into(),
      pg_oid: 0,
      version: 1,
      payload: vec![8],
    };
    catalog.put_policy(&policy, budget).await?;
    catalog.put_trigger(&trigger, budget).await?;

    let moved_policy = MetaObject {
      schema_id: dst_schema,
      ..policy.clone()
    };
    let moved_trigger = MetaObject {
      schema_id: dst_schema,
      ..trigger.clone()
    };
    let mut moved_meta = meta.clone();
    moved_meta.schema_id = dst_schema;
    catalog
      .move_table_bundle(
        (src_schema, 2),
        &moved_meta,
        &TableExtList::default(),
        &[
          (MetaKind::Policy, moved_policy),
          (MetaKind::Trigger, moved_trigger.clone()),
        ],
        budget,
      )
      .await?;
    assert!(
      catalog
        .list_policy_li(tenant_id, db_id, src_schema, budget)
        .await?
        .is_empty()
    );
    assert_eq!(
      catalog
        .list_policy_li(tenant_id, db_id, dst_schema, budget)
        .await?
        .len(),
      1
    );
    assert_eq!(
      catalog
        .list_trigger_li(tenant_id, db_id, dst_schema, budget)
        .await?
        .len(),
      1
    );

    let third = MetaObject {
      tenant_id,
      db_id,
      schema_id: dst_schema,
      object_id: 203,
      name: "trg2".into(),
      pg_oid: 0,
      version: 1,
      payload: vec![9],
    };
    catalog
      .put_trigger(
        &MetaObject {
          schema_id: src_schema,
          ..third.clone()
        },
        budget,
      )
      .await?;
    catalog
      .move_meta_object(MetaKind::Trigger, src_schema, &third, budget)
      .await?;
    assert!(
      catalog
        .get_trigger(tenant_id, db_id, src_schema, 203, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_trigger(tenant_id, db_id, dst_schema, 203, budget)
        .await?
        .is_some()
    );

    catalog
      .delete_table_bundle(
        TableKey::new(tenant_id, db_id, dst_schema, moved_meta.table_id),
        moved_meta.pg_oid,
        &[
          (MetaKind::Policy, 201),
          (MetaKind::Trigger, 202),
          (MetaKind::Trigger, 203),
        ],
        budget,
      )
      .await?;
    assert!(
      catalog
        .get_table(tenant_id, db_id, dst_schema, moved_meta.table_id, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .lookup_oid(tenant_id.get(), db_id.get(), moved_meta.pg_oid, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_policy(tenant_id, db_id, dst_schema, 201, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_trigger(tenant_id, db_id, dst_schema, 203, budget)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
