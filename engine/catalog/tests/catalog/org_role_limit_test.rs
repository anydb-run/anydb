//! Org-scoped role store and the org -> database policy guard.
use std::error;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
  TimeoutKind,
};
use anydb_catalog::{Catalog, DatabaseMeta, Error, OrgPolicy};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{EnabledEngineSet, Error as OrgError, OrgMeta, OrgRole, RoleMember, TiKvOrgStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn org_meta(org: u64, ceiling: TimeoutCeiling, max_conn: u32) -> OrgMeta {
  OrgMeta {
    org_id: OrgId::new(org),
    name: "org".into(),
    timeout_ceiling: ceiling,
    max_conn,
    require_tls: false,
    suspended: false,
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
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  }
}

fn role_meta(org: u64, role: u64, name: &str, ceiling: TimeoutCeiling) -> OrgRole {
  OrgRole {
    user_id: None,
    org_id: OrgId::new(org),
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

fn store(cluster: &MockCluster) -> Result<TiKvOrgStore<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(TiKvOrgStore::new(MockTiKvClient::new(
    cluster.clone(),
    codec,
  )))
}

async fn seed_org_li(store: &TiKvOrgStore<MockTiKvClient>) -> Result<(), Box<dyn error::Error>> {
  for id in 1..=3 {
    let mut meta = org_meta(id, TimeoutCeiling::default(), 16);
    meta.name = format!("org{id}").into();
    store.upsert_org(&meta, TimeoutBudget::empty()).await?;
  }
  Ok(())
}

#[test]
fn role_codec_round_trip_every_attribute() -> TestResult {
  let role = role_meta(3, 11, "app", TimeoutCeiling::strict_multi_org());
  assert_eq!(OrgRole::decode(&role.encode()?)?, role);
  assert_eq!(role.scram_verifier(), Some([1_u8, 2, 3, 4].as_slice()));

  let member = RoleMember {
    org_id: OrgId::new(3),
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
      member.org_id,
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
fn role_namespace_is_org_scoped() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster)?;
    seed_org_li(&store).await?;
    let org_a = OrgId::new(1);
    let org_b = OrgId::new(2);

    let a = role_meta(1, 1, "app", TimeoutCeiling::default());
    let b = role_meta(2, 2, "app", TimeoutCeiling::default());
    store.create_role(&a, TimeoutBudget::empty()).await?;
    store.create_role(&b, TimeoutBudget::empty()).await?;

    // Each org owns its own `app`; neither lookup crosses over.
    assert_eq!(
      store
        .get_role_by_name(org_a, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(a.clone())
    );
    assert_eq!(
      store
        .get_role_by_name(org_b, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(b.clone())
    );
    assert!(
      store
        .get_role_by_name(org_a, EngineKind::Pg, "readonly", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(
      store
        .get_role(
          org_a,
          EngineKind::Pg,
          RoleId::new(2),
          TimeoutBudget::empty()
        )
        .await?,
      None
    );

    assert_eq!(
      store.list_role_li(org_a, TimeoutBudget::empty()).await?,
      vec![a.clone()]
    );
    assert_eq!(
      store.list_role_li(org_b, TimeoutBudget::empty()).await?,
      vec![b.clone()]
    );

    // Dropping one org's role leaves the other untouched.
    store
      .drop_role(
        org_a,
        EngineKind::Pg,
        RoleId::new(1),
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(
      store
        .get_role_by_name(org_a, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(
      store
        .get_role_by_name(org_b, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(b)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn duplicate_role_name_in_one_org_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster)?;
    seed_org_li(&store).await?;
    let org = OrgId::new(1);

    let first = role_meta(1, 1, "app", TimeoutCeiling::default());
    store.create_role(&first, TimeoutBudget::empty()).await?;
    let second = role_meta(1, 2, "app", TimeoutCeiling::default());
    match store.create_role(&second, TimeoutBudget::empty()).await {
      Err(error) => {
        assert_eq!(error.sqlstate(), "42710");
        assert!(matches!(error, OrgError::RoleExists { .. }));
      }
      Ok(_) => panic!("duplicate role name was accepted"),
    }
    // The original name stays bound to the original role.
    assert_eq!(
      store
        .get_role_by_name(org, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(first)
    );

    // Renaming onto another role's name is rejected as well.
    let mut worker = role_meta(1, 3, "worker", TimeoutCeiling::default());
    store.create_role(&worker, TimeoutBudget::empty()).await?;
    worker.name = "app".into();
    assert!(matches!(
      store.alter_role(&worker, TimeoutBudget::empty()).await,
      Err(OrgError::RoleExists { .. })
    ));
    assert_eq!(
      store
        .get_role_by_name(org, EngineKind::Pg, "worker", TimeoutBudget::empty())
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
    seed_org_li(&store).await?;
    let org = OrgId::new(1);

    let role = role_meta(1, 1, "app", TimeoutCeiling::default());
    store.create_role(&role, TimeoutBudget::empty()).await?;
    let mut renamed = role.clone();
    renamed.name = "worker".into();
    store.alter_role(&renamed, TimeoutBudget::empty()).await?;

    assert!(
      store
        .get_role_by_name(org, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(
      store
        .get_role_by_name(org, EngineKind::Pg, "worker", TimeoutBudget::empty())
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
    seed_org_li(&store).await?;
    let org = OrgId::new(1);

    // A seven-byte name makes the name-index row exactly as wide as a legacy
    // primary row (`org || role_id`), which used to be decoded as a role
    // descriptor and surfaced `Error::CorruptValue`.
    let manager = role_meta(1, 1, "manager", TimeoutCeiling::default());
    let analyst = role_meta(1, 2, "analyst", TimeoutCeiling::default());
    store.create_role(&manager, TimeoutBudget::empty()).await?;
    store.create_role(&analyst, TimeoutBudget::empty()).await?;

    assert_eq!(
      store.list_role_li(org, TimeoutBudget::empty()).await?,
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
    seed_org_li(&store).await?;
    let org = OrgId::new(1);

    let existing = role_meta(1, 1, "app", TimeoutCeiling::default());
    store.create_role(&existing, TimeoutBudget::empty()).await?;

    // Altering an absent role must fail instead of creating a row and a name
    // index entry out of thin air.
    let ghost = role_meta(1, 99, "ghost", TimeoutCeiling::default());
    assert!(matches!(
      store.alter_role(&ghost, TimeoutBudget::empty()).await,
      Err(OrgError::RoleNotFound { .. })
    ));
    assert_eq!(
      store
        .get_role(org, EngineKind::Pg, RoleId::new(99), TimeoutBudget::empty())
        .await?,
      None
    );
    assert!(
      store
        .get_role_by_name(org, EngineKind::Pg, "ghost", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    // The existing role's name index is left exactly as it was.
    assert_eq!(
      store
        .get_role_by_name(org, EngineKind::Pg, "app", TimeoutBudget::empty())
        .await?,
      Some(existing)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn database_and_role_limit_follow_the_org() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec.clone()))?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster.clone(), codec));
    let org = OrgId::new(1);
    let ceiling = TimeoutCeiling::strict_multi_org();
    let org_policy = OrgPolicy::new(ceiling, 10);
    store
      .upsert_org(&org_meta(1, ceiling, 10), TimeoutBudget::empty())
      .await?;

    // A database may tighten but not widen the org ceiling.
    let wider = TimeoutCeiling {
      statement_ms: ceiling.statement_ms + 1,
      ..ceiling
    };
    assert!(matches!(
      catalog
        .update_database(
          org,
          &db_meta(1, wider, 0),
          Some(org_policy),
          TimeoutBudget::empty()
        )
        .await,
      Err(Error::LimitExceedsOrg {
        kind: TimeoutKind::Statement,
        ..
      })
    ));
    assert!(matches!(
      catalog
        .update_database(
          org,
          &db_meta(1, ceiling, 11),
          Some(org_policy),
          TimeoutBudget::empty()
        )
        .await,
      Err(Error::ConnLimitExceedsOrg {
        requested: 11,
        org_max: 10
      })
    ));
    let db = db_meta(1, ceiling, 10);
    catalog
      .register_database(org, &db, Some(org_policy), TimeoutBudget::empty())
      .await?;
    assert_eq!(
      catalog
        .get_database(org, DatabaseId::new(1), TimeoutBudget::empty())
        .await?,
      Some(db)
    );

    // The same guard applies to role ceilings and connection caps.
    let mut role = role_meta(1, 1, "app", ceiling);
    role.timeout_ceiling.lock_ms = ceiling.lock_ms + 1;
    assert!(matches!(
      store.create_role(&role, TimeoutBudget::empty()).await,
      Err(OrgError::LimitExceedsOrg {
        kind: TimeoutKind::Lock,
        ..
      })
    ));
    role.timeout_ceiling = ceiling;
    role.conn_limit = 11;
    assert!(matches!(
      store.create_role(&role, TimeoutBudget::empty()).await,
      Err(OrgError::ConnLimitExceedsOrg {
        requested: 11,
        org_max: 10
      })
    ));
    role.conn_limit = 10;
    store.create_role(&role, TimeoutBudget::empty()).await?;
    assert_eq!(
      store
        .get_role(org, EngineKind::Pg, role.role_id, TimeoutBudget::empty())
        .await?,
      Some(role)
    );

    // Both limits surface as insufficient-privilege on the SQL boundary.
    assert_eq!(
      OrgError::LimitExceedsOrg {
        kind: TimeoutKind::Statement,
        requested_ms: 1,
        org_max_ms: 0
      }
      .sqlstate(),
      anydb_base::SQLSTATE_INSUFFICIENT_PRIVILEGE
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn unlimited_org_accepts_any_child_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec.clone()))?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster.clone(), codec));
    let org = OrgId::new(1);
    store
      .upsert_org(
        &org_meta(1, TimeoutCeiling::default(), 0),
        TimeoutBudget::empty(),
      )
      .await?;

    let wide = TimeoutCeiling {
      statement_ms: u64::MAX,
      ..TimeoutCeiling::default()
    };
    let db = db_meta(1, wide, 1_000);
    catalog
      .register_database(org, &db, None, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      catalog
        .get_database(org, DatabaseId::new(1), TimeoutBudget::empty())
        .await?,
      Some(db)
    );

    let mut role = role_meta(1, 1, "app", wide);
    role.conn_limit = 1_000;
    store.create_role(&role, TimeoutBudget::empty()).await?;
    assert_eq!(
      store
        .get_role(org, EngineKind::Pg, role.role_id, TimeoutBudget::empty())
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
    seed_org_li(&store).await?;
    let org = OrgId::new(1);
    let alice = role_meta(1, 1, "alice", TimeoutCeiling::default());
    let bob = role_meta(1, 2, "bob", TimeoutCeiling::default());
    store.create_role(&alice, TimeoutBudget::empty()).await?;
    store.create_role(&bob, TimeoutBudget::empty()).await?;
    let member = RoleMember {
      org_id: org,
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
        .list_role_member_li(org, TimeoutBudget::empty())
        .await?,
      vec![member]
    );

    // Dropping the granted role removes both edge directions.
    store
      .drop_role(org, EngineKind::Pg, bob.role_id, TimeoutBudget::empty())
      .await?;
    assert!(
      store
        .list_role_member_li(org, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
