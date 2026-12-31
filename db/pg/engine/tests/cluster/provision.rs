//! Provisioning and PG role credential helper checks over `MockTenantPlane` and `PgProvision`.

use std::{error, rc::Rc};

use anydb_base::{
  AuthCredential, DatabaseId, OrgId, SchemaId, TimeoutBudget, TimeoutCeiling, now_instant,
};
use anydb_catalog::{FIRST_USER_OID, MetaKind, meta_object_key};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, EngineCtx, PgDbInstall, PgOrgAuth, PgProvision,
  PgRoleMember, auth::try_auth_lookup,
};
use anydb_pg_proto::{SCRAM_DEFAULT_ITERATION, ServerSecret};
use anydb_rel_sys::{GrantRow, TenantRow};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask, TenantMeta, TenantPlaneSpi};
use anydb_spi_type::{EngineId, TenantId};
use hio::MockRuntime;

use crate::{
  auth::login,
  pl_sql::{cell_str, exec_all},
  probe_store::{ProbeFault, ProbeStore},
  support,
};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn role_grants_keep_connect_and_set_independent_across_cache_refresh() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, admin) = engine
      .seed("membership", "main", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let budget = TimeoutBudget::empty();
    let login_spec =
      |name| CreateRoleSpec::login(org_id, db.db_id, name, false, CapMask::from_raw(0), None);
    engine
      .create_database(org_id, "other", admin.role_id)
      .await?;
    let mut group = login_spec("group");
    group.can_login = false;
    group.cap_mask = CapMask::from_raw(CAP_TENANT_ADMIN);
    let group = engine.create_role(group).await?;
    let mut member = login_spec("member");
    member.allowed_db_id = None;
    member.inherit = false;
    let member = engine.create_role(member).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("membership"));
    let can_connect = async || login(&auth, "membership", "member", "main").await.is_ok();
    assert!(!can_connect().await);
    for (inherit_option, set_option) in [(false, true), (true, false), (false, false)] {
      let edge = PgRoleMember {
        org_id,
        role_id: group.role_id,
        member_id: member.role_id,
        grantor_id: admin.role_id,
        admin_option: false,
        inherit_option,
        set_option,
      };
      engine.grant_role_member(&edge, budget).await?;
      assert_eq!(can_connect().await, inherit_option);
      assert!(
        engine
          .list_role_member_li(org_id, budget)
          .await?
          .contains(&edge)
      );
      assert!(
        !engine
          .get_role(org_id, member.role_id, budget)
          .await?
          .ok_or("missing role")?
          .inherit
      );
      assert_eq!(can_connect().await, inherit_option);
      // Database grants can be inherited, not the group's tenant administration flag.
      assert!(login(&auth, "membership", "member", "other").await.is_err());
    }
    engine
      .revoke_role_member(org_id, group.role_id, member.role_id, budget)
      .await?;
    assert!(engine.list_role_member_li(org_id, budget).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn role_updates_preserve_grant_ids_and_independent_database_scopes() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let (org, db, _) = engine
      .seed("grant_scope", "main", "admin", TimeoutCeiling::default())
      .await?;
    let tenant = TenantId::new(org.tenant_id).ok_or("missing tenant")?;
    let org_id = OrgId::new(tenant.get());
    let role = engine
      .create_role(CreateRoleSpec::login(
        org_id,
        db.db_id,
        "reader",
        false,
        CapMask::from_raw(1),
        None,
      ))
      .await?;
    let lookup = async |resource_id| {
      let txn = engine
        .rel_catalog()
        .begin(
          tenant,
          DatabaseId::new(0),
          SchemaId::new(0),
          GrantRow::TABLE,
        )
        .await?;
      let row = GrantRow::lookup(&txn, tenant.get(), resource_id, role.role_id.get()).await?;
      txn.rollback().await?;
      Ok::<_, Box<dyn error::Error>>(row)
    };
    let global = lookup(None).await?.ok_or("missing tenant capability")?;
    let local = lookup(Some(db.db_id.get()))
      .await?
      .ok_or("missing database grant")?;
    assert!(global.grant_id > 0 && local.grant_id > 0);
    assert_ne!(global.grant_id, local.grant_id);
    assert_eq!(
      (global.resource_id, global.grantor_id, local.grantor_id),
      (None, None, None)
    );
    engine.register_role(&role).await?;
    let other = DatabaseId::new(db.db_id.get() + 1);
    let mut second = role.clone();
    second.allowed_db_id = Some(other);
    engine.register_role(&second).await?;
    let extra = lookup(Some(other.get()))
      .await?
      .ok_or("missing second grant")?;
    let mut loaded = engine
      .get_role(org_id, role.role_id, TimeoutBudget::empty())
      .await?
      .ok_or("missing role")?;
    assert_eq!(loaded.cap_mask, role.cap_mask);
    assert!(loaded.allowed_db_id.is_none());
    loaded.can_login = false;
    engine.alter_role(&loaded).await?;
    for grant in [global, local, extra] {
      assert_eq!(lookup(grant.resource_id).await?, Some(grant));
    }
    engine.drop_role(org_id, role.role_id).await?;
    for resource in [None, Some(db.db_id.get()), Some(other.get())] {
      assert!(lookup(resource).await?.is_none());
    }
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pg_provision_install_db_is_idempotent_and_seeds_strict_acl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let org = engine
      .create_org("prov_org", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let role = engine
      .create_role(CreateRoleSpec::login(
        org_id,
        DatabaseId::new(10),
        "owner",
        false,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        None,
      ))
      .await?;
    let prov = PgProvision::new(engine.kv_backend(), engine.probe().keyspace.id());
    let budget = TimeoutBudget::empty();
    let db_id = DatabaseId::new(10);
    prov
      .install_db(
        PgDbInstall {
          org_id,
          db_id,
          role_id: role.role_id,
          physical_name: "app_db",
          ready: false,
        },
        budget,
      )
      .await?;
    // Second run on the same database must be a clean idempotent no-op.
    prov
      .install_db(
        PgDbInstall {
          org_id,
          db_id,
          role_id: role.role_id,
          physical_name: "app_db",
          ready: true,
        },
        budget,
      )
      .await?;

    let db = engine
      .probe()
      .kv
      .get_database(org_id, db_id, budget)
      .await?
      .ok_or("missing installed database")?;
    assert_eq!(db.name.as_str(), "app_db");
    assert_eq!(db.owner_role_id, role.role_id);

    let public = engine
      .probe()
      .kv
      .get_schema(org_id, db_id, SchemaId::new(1), budget)
      .await?
      .ok_or("missing public schema")?;
    assert_eq!(public.name.as_str(), "public");

    let acl_key = meta_object_key(
      MetaKind::Extension.table_id(),
      org_id.get(),
      db_id.get(),
      0,
      u64::MAX,
    );
    let acl_marker = engine.kv_backend().get(&acl_key, None, None).await?;
    assert!(acl_marker.is_some(), "strict ACL marker must be persisted");

    let tenant_id = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    assert!(
      engine
        .tenant_plane()
        .load_tenant(tenant_id)
        .await?
        .is_some_and(|meta| (meta.engine_mask & (1_u64 << EngineId::PG.get())) != 0)
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pg_provision_credential_and_valid_login_helpers() -> TestResult {
  let engine = support::mock_engine(&AnyDbConfig::default())?;
  let prov = PgProvision::new(engine.kv_backend(), engine.probe().keyspace.id());
  let secret = ServerSecret::from_password(b"pw", b"salt", SCRAM_DEFAULT_ITERATION)?;
  let verifier = secret.encode().into_bytes();
  let cred = prov.credential(verifier.as_slice())?;
  assert!(matches!(cred, AuthCredential::ScramSha256(_)));
  assert!(prov.valid_login(&cred));
  assert!(!prov.valid_login(&AuthCredential::None));
  Ok(())
}

// The mock plane is in memory. Reserved installs read the tenant and owner
// together from the system snapshot, including after an engine restart.
pub(super) async fn persist_tenant<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B, MockTenantPlane>,
  org: TenantMeta,
) -> Result<OrgId, Box<dyn error::Error>> {
  let tenant = TenantId::new(org.tenant_id).ok_or("missing tenant")?;
  let mut txn = engine
    .rel_catalog()
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRow::TABLE,
    )
    .await?;
  TenantRow::put(
    &mut txn,
    &TenantRow {
      tenant_id: org.tenant_id,
      parent_id: org.parent_id,
      depth: u8::try_from(org.ancestor_li.len() - 1)?,
      ancestor_path: org.ancestor_li,
      name: org.name,
      route_slug: org.route_slug,
      engine_mask: org.engine_mask,
      epoch: org.epoch,
      ..TenantRow::default()
    },
  )
  .await?;
  txn.commit().await?;
  Ok(OrgId::new(tenant.get()))
}

#[test]
fn reserved_database_matches_owner_and_explicit_login_scope() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, other_db, admin) = engine
      .seed("reserved", "other", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = persist_tenant(&engine, org).await?;
    let db_id = DatabaseId::new(712);
    let budget = TimeoutBudget::empty();
    let mut spec = CreateRoleSpec::login(org_id, db_id, "owner", false, CapMask::from_raw(0), None);
    spec.allowed_db_id = None;
    spec.can_login = false;
    let mut owner = engine.create_role(spec).await?;
    let db = engine
      .ensure_database_with_id(org_id, db_id, "App", owner.role_id, budget)
      .await?;
    assert_eq!(
      (db.db_id, db.owner_role_id, db.name.as_str()),
      (db_id, owner.role_id, "App")
    );
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("reserved"));
    assert!(login(&auth, "reserved", "owner", "App").await.is_err());
    owner.can_login = true;
    engine.alter_role(&owner).await?;
    let identity = login(&auth, "reserved", "owner", "App").await?;
    assert_eq!(identity.db_id.get(), db_id.get());
    assert_eq!(identity.principal_id.get(), owner.role_id.get());
    assert!(!identity.is_superuser);
    assert!(
      login(&auth, "reserved", "owner", &other_db.name)
        .await
        .is_err()
    );
    let stranger = engine
      .create_org("stranger", TimeoutCeiling::default())
      .await?;
    let foreign = persist_tenant(&engine, stranger).await?;
    for (tenant, id, name, role) in [
      (org_id, db_id, "App", admin.role_id),
      (org_id, db_id, "app", owner.role_id),
      (org_id, DatabaseId::new(713), "App", owner.role_id),
      (foreign, db_id, "App", owner.role_id),
      (org_id, DatabaseId::new(0), "zero", owner.role_id),
      (org_id, DatabaseId::new(714), &"x".repeat(64), owner.role_id),
    ] {
      assert!(
        engine
          .ensure_database_with_id(tenant, id, name, role, budget)
          .await
          .is_err()
      );
    }
    assert_eq!(
      engine
        .probe()
        .kv
        .list_database_li(org_id, budget)
        .await?
        .len(),
      2
    );
    assert!(
      engine
        .probe()
        .kv
        .list_database_li(foreign, budget)
        .await?
        .is_empty()
    );
    assert_eq!(
      engine
        .ensure_database_with_id(org_id, db_id, "App", owner.role_id, budget)
        .await?,
      db
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn reserved_database_recovers_after_extension_commit_failure() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let pg = support::resolve_keyspace(&cluster, &cfg)?;
    let sys = cluster.register_keyspace("anydb_sys")?;
    let plane = Rc::new(MockTenantPlane::new());
    let open = || {
      let (pg_store, _) = ProbeStore::new(cluster.scoped(pg.clone()));
      let (sys_store, metric) = ProbeStore::new(cluster.scoped(sys.clone()));
      EngineCtx::from_backends_with_keyspace_and_plane(
        pg_store,
        pg.clone(),
        sys_store,
        sys.clone(),
        Rc::clone(&plane),
        &cfg,
      )
      .map(|engine| (engine, metric))
    };
    let (engine, metric) = open()?;
    let (org, _, owner) = engine
      .seed("resume", "other", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = persist_tenant(&engine, org).await?;
    let db_id = DatabaseId::new(99);
    let budget = TimeoutBudget::empty();
    metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable(
      "extension commit".into(),
    )));
    let err = engine
      .ensure_database_with_id(org_id, db_id, "app", owner.role_id, budget)
      .await
      .unwrap_err();
    assert!(err.to_string().contains("extension commit"), "{err}");
    let installed = engine
      .probe()
      .kv
      .get_database(org_id, db_id, budget)
      .await?
      .ok_or("missing seed")?;
    let (reopened, metric) = open()?;
    assert_eq!(
      reopened
        .ensure_database_with_id(org_id, db_id, "app", owner.role_id, budget)
        .await?,
      installed
    );
    // A completed installation is read-only on subsequent requests.
    metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable(
      "unexpected write".into(),
    )));
    assert_eq!(
      reopened
        .ensure_database_with_id(org_id, db_id, "app", owner.role_id, budget)
        .await?,
      installed
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn create_role_without_preset_allocates_pg_oid_and_propagates_budget() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, admin) = engine
      .seed("gv1_32_org", "main_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    assert!(admin.role_id.get() > u64::from(u32::MAX));
    assert!(admin.pg_oid >= FIRST_USER_OID);

    let auth = try_auth_lookup(org.clone(), db.clone(), admin.clone())
      .map_err(|err| err.to_string())?
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec_all(
      &mut sess,
      "CREATE ROLE app_user LOGIN PASSWORD 'pw'; CREATE ROLE app_reader NOLOGIN;",
    )
    .await?;

    let app_user = engine
      .get_role_by_name(org_id, "app_user", TimeoutBudget::empty())
      .await?
      .ok_or("missing app_user")?;
    let app_reader = engine
      .get_role_by_name(org_id, "app_reader", TimeoutBudget::empty())
      .await?
      .ok_or("missing app_reader")?;
    assert!(app_user.role_id.get() > u64::from(u32::MAX));
    assert!(app_reader.role_id.get() > u64::from(u32::MAX));
    assert_ne!(app_user.role_id, app_reader.role_id);
    assert!(app_user.pg_oid >= FIRST_USER_OID);
    assert!(app_reader.pg_oid >= FIRST_USER_OID);
    assert_ne!(admin.pg_oid, app_user.pg_oid);
    assert_ne!(admin.pg_oid, app_reader.pg_oid);
    assert_ne!(app_user.pg_oid, app_reader.pg_oid);

    assert_eq!(
      cell_str(
        &mut sess,
        "SELECT oid::text FROM pg_roles WHERE rolname = 'app_user'",
      )
      .await?
      .as_deref(),
      Some(app_user.pg_oid.to_string().as_str())
    );
    assert_eq!(
      cell_str(
        &mut sess,
        "SELECT usesysid::text FROM pg_stat_activity WHERE usename = 'admin'",
      )
      .await?
      .as_deref(),
      Some(admin.pg_oid.to_string().as_str())
    );

    let expired = TimeoutBudget::new(Some(now_instant()), None, None);
    assert!(
      engine
        .create_role_budget(
          CreateRoleSpec::login(org_id, db.db_id, "expired_new", false, CapMask::EMPTY, None,),
          expired,
        )
        .await
        .is_err()
    );
    let verifier = ServerSecret::from_password(b"pw", b"salt", SCRAM_DEFAULT_ITERATION)?.encode();
    assert!(
      engine
        .create_role_budget(
          CreateRoleSpec::login(
            org_id,
            db.db_id,
            "app_reader",
            false,
            CapMask::from_raw(1),
            Some(verifier.into_bytes()),
          ),
          expired,
        )
        .await
        .is_err()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
