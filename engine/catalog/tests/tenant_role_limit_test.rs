//! Tenant-scoped role metadata and the tenant -> database/role limit guard.

use std::error;

use anydb_base::{DatabaseId, RoleId, RoleScope, TenantId, TimeoutCeiling, TimeoutKind};
use anydb_catalog::{
  Catalog, DatabaseMeta, Error, RoleMemberMeta, RoleMeta, TenantMeta, is_meta_key, parse_role_key,
  parse_role_name_key, role_key, role_member_key, role_name_key, role_tenant_prefix,
};
use anydb_kv::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn tenant_meta(tenant: u64, ceiling: TimeoutCeiling, max_conn: u32) -> TenantMeta {
  TenantMeta {
    tenant_id: TenantId::new(tenant),
    name: "tenant".into(),
    catalog_epoch: 1,
    timeout_ceiling: ceiling,
    max_conn,
    require_tls: false,
  }
}

fn db_meta(db: u64, ceiling: TimeoutCeiling, max_conn: u32) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: 20_000 + db as u32,
    db_id: DatabaseId::new(db),
    owner_role_id: RoleId::new(1),
    name: "app".into(),
    datlocale: "C".into(),
    datlocprovider: 'c',
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    timeout_ceiling: ceiling,
    max_conn,
  }
}

fn role_meta(tenant: u64, role: u64, name: &str, ceiling: TimeoutCeiling) -> RoleMeta {
  RoleMeta {
    role_id: RoleId::new(role),
    tenant_id: TenantId::new(tenant),
    pg_oid: 30_000 + role as u32,
    name: name.into(),
    scope: RoleScope::DatabaseScoped,
    allowed_db_id: Some(DatabaseId::new(1)),
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: Some(1_700_000_000_000_000),
    scram_verifier: Some(vec![1, 2, 3, 4]),
    timeout_ceiling: ceiling,
  }
}

#[test]
fn role_keys_isolate_tenants_and_share_the_metadata_stream() {
  let left = role_key(1, 7);
  let right = role_key(2, 7);
  assert_ne!(left, right);
  assert!(is_meta_key(&left));
  assert_eq!(parse_role_key(&left), Some((1, 7)));
  assert_eq!(parse_role_key(&right), Some((2, 7)));

  let name = role_name_key(1, "app");
  assert_ne!(name, role_name_key(2, "app"));
  assert!(is_meta_key(&name));
  assert_eq!(parse_role_name_key(&name), Some((1, "app")));
  assert_eq!(parse_role_key(&name), None);

  let member = role_member_key(1, 7, 9);
  assert_ne!(member, role_key(1, 7));
  assert!(member.starts_with(&role_tenant_prefix(1)));
}

#[test]
fn role_codec_round_trips_every_attribute() -> TestResult {
  let role = role_meta(3, 11, "app", TimeoutCeiling::strict_multi_tenant());
  assert_eq!(RoleMeta::decode(&role.encode()?)?, role);

  let flags = RoleMemberMeta {
    admin_option: true,
    inherit_option: false,
    set_option: true,
  };
  assert_eq!(RoleMemberMeta::decode(&flags.encode())?, flags);
  Ok(())
}

#[test]
fn role_namespace_is_tenant_scoped() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec))?;
    let tenant_a = TenantId::new(1);
    let tenant_b = TenantId::new(2);

    let a = role_meta(1, 1, "app", TimeoutCeiling::default());
    let b = role_meta(2, 2, "app", TimeoutCeiling::default());
    catalog.create_role(&a).await?;
    catalog.create_role(&b).await?;

    // Each tenant owns its own `app`; neither lookup crosses over.
    assert_eq!(
      catalog.get_role_by_name(tenant_a, "app").await?,
      Some(a.clone())
    );
    assert_eq!(
      catalog.get_role_by_name(tenant_b, "app").await?,
      Some(b.clone())
    );
    assert!(
      catalog
        .get_role_by_name(tenant_a, "readonly")
        .await?
        .is_none()
    );
    assert_eq!(catalog.get_role(tenant_a, RoleId::new(2)).await?, None);

    assert_eq!(catalog.list_role_li(tenant_a).await?, vec![a.clone()]);
    assert_eq!(catalog.list_role_li(tenant_b).await?, vec![b.clone()]);

    // Dropping one tenant's role leaves the other untouched.
    catalog.drop_role(tenant_a, RoleId::new(1)).await?;
    assert!(catalog.get_role_by_name(tenant_a, "app").await?.is_none());
    assert_eq!(catalog.get_role_by_name(tenant_b, "app").await?, Some(b));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn duplicate_role_name_in_one_tenant_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec))?;
    let tenant = TenantId::new(1);

    let first = role_meta(1, 1, "app", TimeoutCeiling::default());
    catalog.create_role(&first).await?;
    let second = role_meta(1, 2, "app", TimeoutCeiling::default());
    match catalog.create_role(&second).await {
      Err(error) => {
        assert_eq!(error.sqlstate(), "42710");
        assert!(matches!(error, Error::RoleExists { .. }));
      }
      Ok(()) => panic!("duplicate role name was accepted"),
    }
    // The original name stays bound to the original role.
    assert_eq!(catalog.get_role_by_name(tenant, "app").await?, Some(first));

    // Renaming onto another role's name is rejected as well.
    let mut worker = role_meta(1, 3, "worker", TimeoutCeiling::default());
    catalog.create_role(&worker).await?;
    worker.name = "app".into();
    assert!(matches!(
      catalog.alter_role(&worker).await,
      Err(Error::RoleExists { .. })
    ));
    assert_eq!(
      catalog.get_role_by_name(tenant, "worker").await?,
      Some(role_meta(1, 3, "worker", TimeoutCeiling::default()))
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn role_rename_moves_the_name_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec))?;
    let tenant = TenantId::new(1);

    let role = role_meta(1, 1, "app", TimeoutCeiling::default());
    catalog.create_role(&role).await?;
    let mut renamed = role.clone();
    renamed.name = "worker".into();
    catalog.alter_role(&renamed).await?;

    assert!(catalog.get_role_by_name(tenant, "app").await?.is_none());
    assert_eq!(
      catalog.get_role_by_name(tenant, "worker").await?,
      Some(renamed)
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn list_role_li_reads_seven_byte_role_names() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec))?;
    let tenant = TenantId::new(1);

    // A seven-byte name makes the name-index row exactly as wide as a legacy
    // primary row (`tenant || role_id`), which used to be decoded as a role
    // descriptor and surfaced `Error::CorruptValue`.
    let manager = role_meta(1, 1, "manager", TimeoutCeiling::default());
    let analyst = role_meta(1, 2, "analyst", TimeoutCeiling::default());
    catalog.create_role(&manager).await?;
    catalog.create_role(&analyst).await?;

    assert_eq!(
      catalog.list_role_li(tenant).await?,
      vec![manager.clone(), analyst]
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn alter_role_requires_an_existing_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec))?;
    let tenant = TenantId::new(1);

    let existing = role_meta(1, 1, "app", TimeoutCeiling::default());
    catalog.create_role(&existing).await?;

    // Altering an absent role must fail instead of creating a row and a name
    // index entry out of thin air.
    let ghost = role_meta(1, 99, "ghost", TimeoutCeiling::default());
    assert!(matches!(
      catalog.alter_role(&ghost).await,
      Err(Error::RoleNotFound { .. })
    ));
    assert_eq!(catalog.get_role(tenant, RoleId::new(99)).await?, None);
    assert!(catalog.get_role_by_name(tenant, "ghost").await?.is_none());
    // The existing role's name index is left exactly as it was.
    assert_eq!(
      catalog.get_role_by_name(tenant, "app").await?,
      Some(existing)
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn database_and_role_limits_follow_the_tenant() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec))?;
    let tenant = TenantId::new(1);
    let ceiling = TimeoutCeiling::strict_multi_tenant();
    catalog.update_tenant(&tenant_meta(1, ceiling, 10)).await?;
    assert_eq!(
      catalog.get_tenant(tenant).await?.map(|m| m.max_conn),
      Some(10)
    );

    // A database may tighten but not widen the tenant ceiling.
    let wider = TimeoutCeiling {
      statement_ms: ceiling.statement_ms + 1,
      ..ceiling
    };
    assert!(matches!(
      catalog.update_database(tenant, &db_meta(1, wider, 0)).await,
      Err(Error::LimitExceedsTenant {
        kind: TimeoutKind::Statement,
        ..
      })
    ));
    assert!(matches!(
      catalog
        .update_database(tenant, &db_meta(1, ceiling, 11))
        .await,
      Err(Error::ConnLimitExceedsTenant {
        requested: 11,
        tenant_max: 10
      })
    ));
    let db = db_meta(1, ceiling, 10);
    catalog.update_database(tenant, &db).await?;
    assert_eq!(
      catalog.get_database(tenant, DatabaseId::new(1)).await?,
      Some(db)
    );

    // The same guard applies to role ceilings and connection caps.
    let mut role = app_role(ceiling);
    role.timeout_ceiling.lock_ms = ceiling.lock_ms + 1;
    assert!(matches!(
      catalog.create_role(&role).await,
      Err(Error::LimitExceedsTenant {
        kind: TimeoutKind::Lock,
        ..
      })
    ));
    role.timeout_ceiling = ceiling;
    role.conn_limit = 11;
    assert!(matches!(
      catalog.create_role(&role).await,
      Err(Error::ConnLimitExceedsTenant {
        requested: 11,
        tenant_max: 10
      })
    ));
    role.conn_limit = 10;
    catalog.create_role(&role).await?;
    assert_eq!(catalog.get_role(tenant, role.role_id).await?, Some(role));

    // Both limits surface as insufficient-privilege on the SQL boundary.
    assert_eq!(
      Error::LimitExceedsTenant {
        kind: TimeoutKind::Statement,
        requested_ms: 1,
        tenant_max_ms: 0
      }
      .sqlstate(),
      anydb_base::SQLSTATE_INSUFFICIENT_PRIVILEGE
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn unlimited_tenant_accepts_any_child_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec))?;
    let tenant = TenantId::new(1);
    catalog
      .update_tenant(&tenant_meta(1, TimeoutCeiling::default(), 0))
      .await?;

    let wide = TimeoutCeiling {
      statement_ms: u64::MAX,
      ..TimeoutCeiling::default()
    };
    let db = db_meta(1, wide, 1_000);
    catalog.update_database(tenant, &db).await?;
    assert_eq!(
      catalog.get_database(tenant, DatabaseId::new(1)).await?,
      Some(db)
    );

    let mut role = app_role(wide);
    role.conn_limit = 1_000;
    catalog.create_role(&role).await?;
    assert_eq!(catalog.get_role(tenant, role.role_id).await?, Some(role));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

fn app_role(ceiling: TimeoutCeiling) -> RoleMeta {
  role_meta(1, 1, "app", ceiling)
}
