//! Explicit user records, login binding, database grants and retirement.

use std::error;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, LeaseOwnerId, RoleId, RoleScope,
  TimeoutBudget, Tso, UserId,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  DbEngine, DbInstall, DbRequest, EngineAllocation, Error, InstallFuture, OrgInvalidation,
  OrgPlane, Result as OrgResult, TiKvOrgStore,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support::{
  login::{login_req, login_snapshot},
  *,
};

type TestResult = Result<(), Box<dyn error::Error>>;

struct Engine(EngineKind);

impl DbEngine for Engine {
  fn kind(&self) -> EngineKind {
    self.0
  }
  fn keyspace_id(&self) -> u32 {
    1
  }
  fn credential(&self, raw: &[u8]) -> OrgResult<AuthCredential> {
    Ok(match self.0 {
      EngineKind::Pg => AuthCredential::ScramSha256(raw.to_vec()),
      _ => AuthCredential::ValkeySha256([7; 32]),
    })
  }
  fn install<'a>(&'a self, _: &'a DbInstall, _: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

async fn resolve_login(
  plane: &OrgPlane<TiKvOrgStore<MockTiKvClient>, TiKvOrgStore<MockTiKvClient>>,
  engine: EngineKind,
  role_name: &str,
  database_name: &str,
) -> Result<anydb_org::AuthLookup, BaseError> {
  let abort = AbortSource::new();
  let token = abort.token();
  plane
    .resolve_auth(
      &login_req(engine, role_name, database_name),
      TimeoutBudget::empty(),
      &token,
    )
    .await
}

#[test]
fn explicit_binding_is_scoped_and_shared_by_sessions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvOrgStore::new(client.clone());
    let budget = TimeoutBudget::empty();
    let snapshot = login_snapshot();
    let org = snapshot.meta.org_id;
    write_snapshot(&client, None, &snapshot, budget).await?;

    // A pure authorization role without a trusted user id stays unbound and
    // must not invent a billing identity from its name.
    let plane = OrgPlane::with_node(
      8,
      store.clone(),
      store.clone(),
      1,
      1,
      LeaseOwnerId::default(),
    )?;
    let unbound = resolve_login(&plane, EngineKind::Pg, "app@acme", "1").await?;
    assert_eq!(unbound.identity.user_id, None);

    let (alice, _) = store.create_user(org, "alice", None, budget).await?;
    assert!(
      store
        .bind_login(org, alice.user_id, EngineKind::Pg, RoleId::new(3), budget)
        .await?
        .is_some()
    );
    // Replaying the same binding is a no-op.
    assert_eq!(
      store
        .bind_login(org, alice.user_id, EngineKind::Pg, RoleId::new(3), budget)
        .await?,
      None
    );
    let lookup = store
      .load_identity("acme", EngineKind::Pg, "app", budget)
      .await?
      .expect("org");
    assert_eq!(lookup.role_li[0].user_id, Some(alice.user_id));
    assert_eq!(lookup.user_li.len(), 1);
    assert_eq!(lookup.user_li[0].user_id, alice.user_id);
    plane.apply_invalidation(OrgInvalidation::org(org, Tso::new(1_000_000)));

    // Two independent authenticated sessions of the same login role observe
    // the same stable user id.
    let first = resolve_login(&plane, EngineKind::Pg, "app@acme", "1").await?;
    let second = resolve_login(&plane, EngineKind::Pg, "app@acme", "1").await?;
    assert_eq!(first.identity.user_id, Some(alice.user_id));
    assert_eq!(second.identity.user_id, Some(alice.user_id));

    // Nonexistent user and cross-organization ids are rejected, never inferred.
    assert!(matches!(
      store
        .bind_login(
          org,
          UserId::new(999),
          EngineKind::Pg,
          RoleId::new(3),
          budget
        )
        .await,
      Err(Error::UserNotFound { .. })
    ));
    let foreign_org = store.ensure_bound_org(3, 99, budget).await?;
    let (foreign, _) = store
      .create_user(foreign_org, "foreign", None, budget)
      .await?;
    assert_ne!(foreign.org_id, org);
    assert!(matches!(
      store
        .bind_login(org, foreign.user_id, EngineKind::Pg, RoleId::new(3), budget)
        .await,
      Err(Error::UserNotFound { .. })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn disabling_one_user_is_isolated_and_org_suspension_is_not_copied() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvOrgStore::new(client.clone());
    let budget = TimeoutBudget::empty();
    let org = store.ensure_bound_org(2, 42, budget).await?;
    store
      .ensure_allocation(&EngineAllocation::new(org, EngineKind::Pg, 1, 0), budget)
      .await?;

    let mut base = login_snapshot().role_li[0].clone();
    base.org_id = org;
    base.user_id = None;
    base.role_id = RoleId::new(3);
    base.name = "admin".into();
    base.scope = RoleScope::OrgAdmin;
    store.create_role(&base, budget).await?;
    let mut guest = base.clone();
    guest.role_id = RoleId::new(4);
    guest.name = "guest".into();
    guest.scope = RoleScope::DatabaseScoped;
    store.create_role(&guest, budget).await?;

    let mut owner_role = base.clone();
    owner_role.role_id = RoleId::new(5);
    owner_role.name = "owner".into();
    owner_role.scope = RoleScope::OrgAdmin;
    store.create_role(&owner_role, budget).await?;

    let (alice, _) = store.create_user(org, "alice", None, budget).await?;
    let (bob, _) = store.create_user(org, "bob", None, budget).await?;
    let (owner, _) = store.create_user(org, "owner", None, budget).await?;
    store
      .bind_login(org, alice.user_id, EngineKind::Pg, RoleId::new(3), budget)
      .await?
      .expect("bind admin");
    store
      .bind_login(org, bob.user_id, EngineKind::Pg, RoleId::new(4), budget)
      .await?
      .expect("bind guest");
    store
      .bind_login(org, owner.user_id, EngineKind::Pg, RoleId::new(5), budget)
      .await?
      .expect("bind owner");

    let plane = OrgPlane::with_node(
      8,
      store.clone(),
      store.clone(),
      1,
      1,
      LeaseOwnerId::default(),
    )?;
    let org_name = format!("org-{}", org.get());
    let admin_req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "admin",
      database_name: "1",
      org_hint: Some(&org_name),
      sni_host: None,
      is_tls: false,
      default_org: None,
    };
    let guest_req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "guest",
      database_name: "1",
      org_hint: Some(&org_name),
      sni_host: None,
      is_tls: false,
      default_org: None,
    };
    let abort = AbortSource::new();
    let token = abort.token();
    let loaded = store
      .load_identity(&org_name, EngineKind::Pg, "admin", budget)
      .await?
      .expect("org");
    assert_eq!(loaded.role_li.len(), 1);
    assert_eq!(loaded.role_li[0].name.as_str(), "admin");
    assert_eq!(loaded.role_li[0].user_id, Some(alice.user_id));
    assert_eq!(loaded.user_li.len(), 1);
    assert!(plane.resolve_auth(&admin_req, budget, &token).await.is_ok());

    let stop_commit = store
      .set_user_disabled(org, alice.user_id, true, budget)
      .await?
      .expect("stop alice");
    plane.apply_invalidation(OrgInvalidation::org(org, stop_commit));
    assert!(matches!(
      plane.resolve_auth(&admin_req, budget, &token).await,
      Err(BaseError::Auth)
    ));
    let guest_lookup = plane.resolve_auth(&guest_req, budget, &token).await?;
    assert_eq!(guest_lookup.identity.user_id, Some(bob.user_id));
    // Owner is now the last active admin and cannot be disabled.
    assert!(matches!(
      store
        .set_user_disabled(org, owner.user_id, true, budget)
        .await,
      Err(Error::LastAdmin)
    ));

    // Organization suspension writes only the organization gate and blocks user writes.
    let (_, suspend_ts) = store.set_org_suspended(2, 42, true, budget).await?;
    assert!(suspend_ts.get() > 0);
    plane.apply_invalidation(OrgInvalidation::org(org, suspend_ts));
    assert!(matches!(
      store.create_user(org, "blocked", None, budget).await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store
        .set_user_disabled(org, bob.user_id, true, budget)
        .await,
      Err(Error::OrgSuspended)
    ));
    assert!(
      plane
        .resolve_auth(&guest_req, budget, &token)
        .await
        .is_err()
    );
    let (_, resume_ts) = store.set_org_suspended(2, 42, false, budget).await?;
    assert!(resume_ts.get() > 0);
    let after_suspend = store
      .get_user(org, alice.user_id, budget)
      .await?
      .expect("alice");
    assert!(after_suspend.disabled);
    plane.apply_invalidation(OrgInvalidation::org(org, resume_ts));
    assert!(matches!(
      plane.resolve_auth(&admin_req, budget, &token).await,
      Err(BaseError::Auth)
    ));
    assert!(plane.resolve_auth(&guest_req, budget, &token).await.is_ok());

    // Resuming the user restores login without touching organization state.
    let resume_commit = store
      .set_user_disabled(org, alice.user_id, false, budget)
      .await?
      .expect("resume alice");
    plane.apply_invalidation(OrgInvalidation::org(org, resume_commit));
    let lookup = plane.resolve_auth(&admin_req, budget, &token).await?;
    assert_eq!(lookup.identity.user_id, Some(alice.user_id));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn grants_and_dedicated_defaults_gate_named_databases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvOrgStore::new(client.clone());
    let budget = TimeoutBudget::empty();
    let org = store.ensure_bound_org(2, 42, budget).await?;
    let vk = Engine(EngineKind::Valkey);
    let req = DbRequest {
      source: 2,
      namespace: 0,
      binding: 42,
      ticket: 1,
    };
    let shop = store
      .create_db(req, &vk, "shop", b"fixture", budget)
      .await?;
    let other = store
      .create_db(
        DbRequest { ticket: 2, ..req },
        &vk,
        "other",
        b"fixture",
        budget,
      )
      .await?;
    assert_ne!(shop.resource.db_id, other.resource.db_id);

    // Provisioning publishes one dedicated default user for each database.
    let default_user = store
      .get_user(org, shop.resource.user_id, budget)
      .await?
      .expect("shop default user");
    assert_eq!(default_user.dedicated_db_id, Some(shop.resource.db_id));
    assert_eq!(
      store
        .get_user(org, other.resource.user_id, budget)
        .await?
        .expect("other default user")
        .dedicated_db_id,
      Some(other.resource.db_id)
    );

    // An ordinary member needs an explicit grant to reach a named database.
    let mut member = login_snapshot().role_li[0].clone();
    member.org_id = org;
    member.role_id = RoleId::new(9);
    member.name = "member".into();
    member.engine = EngineKind::Valkey;
    member.scope = RoleScope::DatabaseScoped;
    member.user_id = None;
    store.create_role(&member, budget).await?;
    let (bob, _) = store.create_user(org, "bob", None, budget).await?;
    store
      .bind_login(org, bob.user_id, EngineKind::Valkey, member.role_id, budget)
      .await?;
    let org_name = format!("org-{}", org.get());
    let plane = OrgPlane::with_node(
      8,
      store.clone(),
      store.clone(),
      1,
      1,
      LeaseOwnerId::default(),
    )?;
    let abort = AbortSource::new();
    let token = abort.token();
    let login = |db: String| {
      let plane = &plane;
      let token = &token;
      let org_name = org_name.clone();
      async move {
        let req = EngineLoginReq {
          engine: EngineKind::Valkey,
          role_name: "member",
          database_name: &db,
          org_hint: Some(&org_name),
          sni_host: None,
          is_tls: false,
          default_org: None,
        };
        plane.resolve_auth(&req, budget, token).await
      }
    };
    assert!(login("0".to_owned()).await.is_ok());
    assert!(matches!(
      login(shop.resource.db_id.get().to_string()).await,
      Err(BaseError::Auth)
    ));

    let grant = store
      .grant_db(org, shop.resource.db_id, bob.user_id, budget)
      .await?
      .expect("grant commit");
    plane.apply_invalidation(OrgInvalidation::org(org, grant));
    assert_eq!(
      store
        .list_db_grant_li(org, shop.resource.db_id, budget)
        .await?,
      vec![bob.user_id]
    );
    assert_eq!(
      store.list_user_grant_li(org, bob.user_id, budget).await?,
      vec![shop.resource.db_id]
    );
    let after = login(shop.resource.db_id.get().to_string()).await?;
    assert!(after.bound_db);
    assert_eq!(after.identity.db_id, shop.resource.db_id);
    assert_eq!(after.identity.user_id, Some(bob.user_id));
    assert!(matches!(
      login(other.resource.db_id.get().to_string()).await,
      Err(BaseError::Auth)
    ));

    // Same transaction replay and reverse-index parity.
    assert_eq!(
      store
        .grant_db(org, shop.resource.db_id, bob.user_id, budget)
        .await?,
      None
    );
    let revoke = store
      .revoke_db(org, shop.resource.db_id, bob.user_id, budget)
      .await?
      .expect("revoke commit");
    assert!(revoke.get() >= grant.get());
    plane.apply_invalidation(OrgInvalidation::org(org, revoke));
    assert!(matches!(
      login(shop.resource.db_id.get().to_string()).await,
      Err(BaseError::Auth)
    ));
    assert_eq!(
      store
        .revoke_db(org, shop.resource.db_id, bob.user_id, budget)
        .await?,
      None
    );
    assert!(
      store
        .list_db_grant_li(org, shop.resource.db_id, budget)
        .await?
        .is_empty()
    );
    assert!(
      store
        .list_user_grant_li(org, bob.user_id, budget)
        .await?
        .is_empty()
    );

    // Missing or foreign targets are explicit errors.
    assert!(matches!(
      store
        .grant_db(org, DatabaseId::new(9999), bob.user_id, budget)
        .await,
      Err(Error::DatabaseNotFound { .. })
    ));
    assert!(matches!(
      store
        .grant_db(org, shop.resource.db_id, UserId::new(9999), budget)
        .await,
      Err(Error::UserNotFound { .. })
    ));
    let foreign_org = store.ensure_bound_org(3, 99, budget).await?;
    let (foreign, _) = store
      .create_user(foreign_org, "foreign", None, budget)
      .await?;
    assert!(matches!(
      store
        .grant_db(org, shop.resource.db_id, foreign.user_id, budget)
        .await,
      Err(Error::UserNotFound { .. })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_requires_transfer_and_never_reuses_user_ids() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvOrgStore::new(client.clone());
    let budget = TimeoutBudget::empty();
    let org = store.ensure_bound_org(2, 42, budget).await?;
    let vk = Engine(EngineKind::Valkey);
    let req = DbRequest {
      source: 2,
      namespace: 0,
      binding: 42,
      ticket: 1,
    };
    let shop = store
      .create_db(req, &vk, "shop", b"fixture", budget)
      .await?;
    assert!(matches!(
      store.delete_user(org, shop.resource.user_id, budget).await,
      Err(Error::UserOwnsResource { .. })
    ));

    let mut member = login_snapshot().role_li[0].clone();
    member.org_id = org;
    member.role_id = RoleId::new(9);
    member.name = "member".into();
    member.engine = EngineKind::Valkey;
    member.user_id = None;
    store.create_role(&member, budget).await?;
    let (bound, _) = store.create_user(org, "bound", None, budget).await?;
    store
      .bind_login(
        org,
        bound.user_id,
        EngineKind::Valkey,
        member.role_id,
        budget,
      )
      .await?;
    assert!(matches!(
      store.delete_user(org, bound.user_id, budget).await,
      Err(Error::UserOwnsResource { .. })
    ));

    let (temp, _) = store.create_user(org, "temporary", None, budget).await?;
    store
      .grant_db(org, shop.resource.db_id, temp.user_id, budget)
      .await?;
    assert!(
      store
        .delete_user(org, temp.user_id, budget)
        .await?
        .is_some()
    );
    assert_eq!(store.get_user(org, temp.user_id, budget).await?, None);
    assert_eq!(
      store.get_user_by_name(org, "temporary", budget).await?,
      None
    );
    assert!(
      store
        .list_user_grant_li(org, temp.user_id, budget)
        .await?
        .is_empty()
    );
    assert!(
      store
        .list_db_grant_li(org, shop.resource.db_id, budget)
        .await?
        .is_empty()
    );
    assert_eq!(store.delete_user(org, temp.user_id, budget).await?, None);

    let (recreated, _) = store.create_user(org, "temporary", None, budget).await?;
    assert_ne!(recreated.user_id, temp.user_id);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
