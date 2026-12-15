//! Tenant-scoped role store and the tenant -> database policy guard.
use std::error;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, RoleId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling, TimeoutKind,
};
use anydb_catalog::{Catalog, DatabaseMeta, Error, TenantPolicy};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tenant::{
  EnabledEngineSet, Error as TenantError, RoleMember, TenantMeta, TenantRole, TiKvTenantStore,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn tenant_meta(tenant: u64, ceiling: TimeoutCeiling, max_conn: u32) -> TenantMeta {
  TenantMeta {
    tenant_id: TenantId::new(tenant),
    name: "tenant".into(),
    timeout_ceiling: ceiling,
    max_conn,
    require_tls: false,
    enabled_engine_set: EnabledEngineSet::ALL,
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
    is_template: false,
    allow_connections: true,
  }
}

fn role_meta(tenant: u64, role: u64, name: &str, ceiling: TimeoutCeiling) -> TenantRole {
  TenantRole {
    user_id: None,
    tenant_id: TenantId::new(tenant),
    role_id: RoleId::new(role),
    engine: EngineKind::Pg,
    pg_oid: 30_000 + role as u32,
    name: name.into(),
    credential: AuthCredential::ScramSha256(vec![1, 2, 3, 4]),
    scope: RoleScope::DatabaseScoped,
    allowed_db_id: Some(DatabaseId::new(1)),
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: Some(1_700_000_000_000_000),
    timeout_ceiling: ceiling,
  }
}

fn store(cluster: &MockCluster) -> Result<TiKvTenantStore<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(TiKvTenantStore::new(MockTiKvClient::new(
    cluster.clone(),
    codec,
  )))
}

async fn seed_tenant_li(
  store: &TiKvTenantStore<MockTiKvClient>,
) -> Result<(), Box<dyn error::Error>> {
  for id in 1..=3 {
    let mut meta = tenant_meta(id, TimeoutCeiling::default(), 16);
    meta.name = format!("tenant{id}").into();
    store.upsert_tenant(&meta, TimeoutBudget::empty()).await?;
  }
  Ok(())
}

#[test]
fn role_codec_round_trip_every_attribute() -> TestResult {
  let role = role_meta(3, 11, "app", TimeoutCeiling::strict_multi_tenant());
  assert_eq!(TenantRole::decode(&role.encode()?)?, role);
  assert_eq!(role.scram_verifier(), Some([1_u8, 2, 3, 4].as_slice()));

  let member = RoleMember {
    tenant_id: TenantId::new(3),
    engine: EngineKind::Pg,
    role_id: RoleId::new(11),
    member_id: RoleId::new(12),
    admin_option: true,
    inherit_option: false,
    set_option: true,
  };
  let flags = member.encode_flag();
  assert_eq!(
    RoleMember::decode_flag(
      member.tenant_id,
      member.engine,
      member.role_id,
      member.member_id,
      &flags,
    )?,
    member
  );
  Ok(())
}

#[test]
fn role_namespace_is_tenant_scoped() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster)?;
    seed_tenant_li(&store).await?;
    let tenant_a = TenantId::new(1);
    let tenant_b = TenantId::new(2);

    let a = role_meta(1, 1, "app", TimeoutCeiling::default());
    let b = role_meta(2, 2, "app", TimeoutCeiling::default());
    store.create_role(&a, TimeoutBudget::empty()).await?;
    store.create_role(&b, TimeoutBudget::empty()).await?;

    // Each tenant owns its own `app`; neither lookup crosses over.
    assert_eq!(
      store
        .get_role_by_name(tenant_a, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(a.clone())
    );
    assert_eq!(
      store
        .get_role_by_name(tenant_b, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(b.clone())
    );
    assert!(
      store
        .get_role_by_name(tenant_a, EngineKind::Pg, "readonly", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(
      store
        .get_role(
          tenant_a,
          EngineKind::Pg,
          RoleId::new(2),
          TimeoutBudget::empty()
        )
        .await?,
      None
    );

    assert_eq!(
      store.list_role_li(tenant_a, TimeoutBudget::empty()).await?,
      vec![a.clone()]
    );
    assert_eq!(
      store.list_role_li(tenant_b, TimeoutBudget::empty()).await?,
      vec![b.clone()]
    );

    // Dropping one tenant's role leaves the other untouched.
    store
      .drop_role(
        tenant_a,
        EngineKind::Pg,
        RoleId::new(1),
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(
      store
        .get_role_by_name(tenant_a, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(
      store
        .get_role_by_name(tenant_b, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(b)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn duplicate_role_name_in_one_tenant_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster)?;
    seed_tenant_li(&store).await?;
    let tenant = TenantId::new(1);

    let first = role_meta(1, 1, "app", TimeoutCeiling::default());
    store.create_role(&first, TimeoutBudget::empty()).await?;
    let second = role_meta(1, 2, "app", TimeoutCeiling::default());
    match store.create_role(&second, TimeoutBudget::empty()).await {
      Err(error) => {
        assert_eq!(error.sqlstate(), "42710");
        assert!(matches!(error, TenantError::RoleExists { .. }));
      }
      Ok(_) => panic!("duplicate role name was accepted"),
    }
    // The original name stays bound to the original role.
    assert_eq!(
      store
        .get_role_by_name(tenant, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(first)
    );

    // Renaming onto another role's name is rejected as well.
    let mut worker = role_meta(1, 3, "worker", TimeoutCeiling::default());
    store.create_role(&worker, TimeoutBudget::empty()).await?;
    worker.name = "app".into();
    assert!(matches!(
      store.alter_role(&worker, TimeoutBudget::empty()).await,
      Err(TenantError::RoleExists { .. })
    ));
    assert_eq!(
      store
        .get_role_by_name(tenant, EngineKind::Pg, "worker", TimeoutBudget::empty())
        .await?,
      Some(role_meta(1, 3, "worker", TimeoutCeiling::default()))
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn role_rename_moves_the_name_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster)?;
    seed_tenant_li(&store).await?;
    let tenant = TenantId::new(1);

    let role = role_meta(1, 1, "app", TimeoutCeiling::default());
    store.create_role(&role, TimeoutBudget::empty()).await?;
    let mut renamed = role.clone();
    renamed.name = "worker".into();
    store.alter_role(&renamed, TimeoutBudget::empty()).await?;

    assert!(
      store
        .get_role_by_name(tenant, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(
      store
        .get_role_by_name(tenant, EngineKind::Pg, "worker", TimeoutBudget::empty())
        .await?,
      Some(renamed)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn list_role_li_reads_seven_byte_role_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster)?;
    seed_tenant_li(&store).await?;
    let tenant = TenantId::new(1);

    // A seven-byte name makes the name-index row exactly as wide as a legacy
    // primary row (`tenant || role_id`), which used to be decoded as a role
    // descriptor and surfaced `Error::CorruptValue`.
    let manager = role_meta(1, 1, "manager", TimeoutCeiling::default());
    let analyst = role_meta(1, 2, "analyst", TimeoutCeiling::default());
    store.create_role(&manager, TimeoutBudget::empty()).await?;
    store.create_role(&analyst, TimeoutBudget::empty()).await?;

    assert_eq!(
      store.list_role_li(tenant, TimeoutBudget::empty()).await?,
      vec![manager.clone(), analyst]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn alter_role_requires_an_existing_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster)?;
    seed_tenant_li(&store).await?;
    let tenant = TenantId::new(1);

    let existing = role_meta(1, 1, "app", TimeoutCeiling::default());
    store.create_role(&existing, TimeoutBudget::empty()).await?;

    // Altering an absent role must fail instead of creating a row and a name
    // index entry out of thin air.
    let ghost = role_meta(1, 99, "ghost", TimeoutCeiling::default());
    assert!(matches!(
      store.alter_role(&ghost, TimeoutBudget::empty()).await,
      Err(TenantError::RoleNotFound { .. })
    ));
    assert_eq!(
      store
        .get_role(
          tenant,
          EngineKind::Pg,
          RoleId::new(99),
          TimeoutBudget::empty()
        )
        .await?,
      None
    );
    assert!(
      store
        .get_role_by_name(tenant, EngineKind::Pg, "ghost", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    // The existing role's name index is left exactly as it was.
    assert_eq!(
      store
        .get_role_by_name(tenant, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(existing)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn database_and_role_limit_follow_the_tenant() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec.clone()))?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec));
    let tenant = TenantId::new(1);
    let ceiling = TimeoutCeiling::strict_multi_tenant();
    let tenant_policy = TenantPolicy::new(ceiling, 10);
    store
      .upsert_tenant(&tenant_meta(1, ceiling, 10), TimeoutBudget::empty())
      .await?;

    // A database may tighten but not widen the tenant ceiling.
    let wider = TimeoutCeiling {
      statement_ms: ceiling.statement_ms + 1,
      ..ceiling
    };
    assert!(matches!(
      catalog
        .update_database(
          tenant,
          &db_meta(1, wider, 0),
          Some(tenant_policy),
          TimeoutBudget::empty()
        )
        .await,
      Err(Error::LimitExceedsTenant {
        kind: TimeoutKind::Statement,
        ..
      })
    ));
    assert!(matches!(
      catalog
        .update_database(
          tenant,
          &db_meta(1, ceiling, 11),
          Some(tenant_policy),
          TimeoutBudget::empty()
        )
        .await,
      Err(Error::ConnLimitExceedsTenant {
        requested: 11,
        tenant_max: 10
      })
    ));
    let db = db_meta(1, ceiling, 10);
    catalog
      .register_database(tenant, &db, Some(tenant_policy), TimeoutBudget::empty())
      .await?;
    assert_eq!(
      catalog
        .get_database(tenant, DatabaseId::new(1), TimeoutBudget::empty())
        .await?,
      Some(db)
    );

    // The same guard applies to role ceilings and connection caps.
    let mut role = role_meta(1, 1, "app", ceiling);
    role.timeout_ceiling.lock_ms = ceiling.lock_ms + 1;
    assert!(matches!(
      store.create_role(&role, TimeoutBudget::empty()).await,
      Err(TenantError::LimitExceedsTenant {
        kind: TimeoutKind::Lock,
        ..
      })
    ));
    role.timeout_ceiling = ceiling;
    role.conn_limit = 11;
    assert!(matches!(
      store.create_role(&role, TimeoutBudget::empty()).await,
      Err(TenantError::ConnLimitExceedsTenant {
        requested: 11,
        tenant_max: 10
      })
    ));
    role.conn_limit = 10;
    store.create_role(&role, TimeoutBudget::empty()).await?;
    assert_eq!(
      store
        .get_role(tenant, EngineKind::Pg, role.role_id, TimeoutBudget::empty())
        .await?,
      Some(role)
    );

    // Both limits surface as insufficient-privilege on the SQL boundary.
    assert_eq!(
      TenantError::LimitExceedsTenant {
        kind: TimeoutKind::Statement,
        requested_ms: 1,
        tenant_max_ms: 0
      }
      .sqlstate(),
      anydb_base::SQLSTATE_INSUFFICIENT_PRIVILEGE
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn unlimited_tenant_accepts_any_child_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec.clone()))?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec));
    let tenant = TenantId::new(1);
    store
      .upsert_tenant(
        &tenant_meta(1, TimeoutCeiling::default(), 0),
        TimeoutBudget::empty(),
      )
      .await?;

    let wide = TimeoutCeiling {
      statement_ms: u64::MAX,
      ..TimeoutCeiling::default()
    };
    let db = db_meta(1, wide, 1_000);
    catalog
      .register_database(tenant, &db, None, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      catalog
        .get_database(tenant, DatabaseId::new(1), TimeoutBudget::empty())
        .await?,
      Some(db)
    );

    let mut role = role_meta(1, 1, "app", wide);
    role.conn_limit = 1_000;
    store.create_role(&role, TimeoutBudget::empty()).await?;
    assert_eq!(
      store
        .get_role(tenant, EngineKind::Pg, role.role_id, TimeoutBudget::empty())
        .await?,
      Some(role)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn membership_edges_are_symmetric_and_dropped_with_the_role() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster)?;
    seed_tenant_li(&store).await?;
    let tenant = TenantId::new(1);
    let alice = role_meta(1, 1, "alice", TimeoutCeiling::default());
    let bob = role_meta(1, 2, "bob", TimeoutCeiling::default());
    store.create_role(&alice, TimeoutBudget::empty()).await?;
    store.create_role(&bob, TimeoutBudget::empty()).await?;
    let member = RoleMember {
      tenant_id: tenant,
      engine: EngineKind::Pg,
      role_id: bob.role_id,
      member_id: alice.role_id,
      admin_option: false,
      inherit_option: true,
      set_option: true,
    };
    store
      .grant_role_member(&member, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      store
        .list_role_member_li(tenant, TimeoutBudget::empty())
        .await?,
      vec![member]
    );

    // Dropping the granted role removes both edge directions.
    store
      .drop_role(tenant, EngineKind::Pg, bob.role_id, TimeoutBudget::empty())
      .await?;
    assert!(
      store
        .list_role_member_li(tenant, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
