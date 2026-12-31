//! Provisioning, credential rotation, and database grant checks without legacy admin plane.
use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, RoleId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, PgOrgAuth, PgProvision, engine::seed_id,
};
use anydb_pg_proto::{SCRAM_DEFAULT_ITERATION, ServerSecret, SqlSessionSpi};
use anydb_spi_tenant::CapMask;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::provision::persist_tenant;
use crate::{auth::login, pl_sql::cell_str, support};

#[test]
fn child_database_uses_internal_non_login_owner() -> Result<(), Box<dyn Error>> {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let org = engine.create_org("sh", TimeoutCeiling::default()).await?;
    let org_id = persist_tenant(&engine, org).await?;
    let budget = TimeoutBudget::empty();
    let auth = PgOrgAuth::new(Rc::clone(&engine), None);
    for (idx, name) in [(1_u64, "anydb@sh"), (2_u64, "blog@sh")] {
      let owner_name = format!("_db_owner_{idx}");
      let mut owner_spec = CreateRoleSpec::login(
        org_id,
        DatabaseId::new(1),
        &owner_name,
        false,
        CapMask::EMPTY,
        None,
      );
      owner_spec.allowed_db_id = None;
      owner_spec.can_login = false;
      let owner = engine.create_role_budget(owner_spec, budget).await?;
      let db_id = DatabaseId::new(seed_id(&format!("{}.db", org_id.get()), name));
      let db = engine
        .ensure_database_with_id(org_id, db_id, name, owner.role_id, budget)
        .await?;
      let db_retry = engine
        .ensure_database_with_id(org_id, db_id, name, owner.role_id, budget)
        .await?;
      assert_eq!(db_retry.db_id, db.db_id);
      let role = engine
        .get_role(org_id, owner.role_id, budget)
        .await?
        .ok_or("missing internal owner")?;
      assert!(!role.can_login && role.scram_verifier().is_none());
      assert!(login(&auth, "sh", &role.name, name).await.is_err());
    }
    Ok::<_, Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn users_credentials_and_grants_are_independent_of_provisioning() -> Result<(), Box<dyn Error>> {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, admin_db, _admin_role) = engine
      .seed("acme", "admin_main", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = persist_tenant(&engine, org).await?;
    let budget = TimeoutBudget::empty();
    let prov = PgProvision::new(engine.kv_backend(), engine.probe().keyspace.id());

    let mut owner_spec = CreateRoleSpec::login(
      org_id,
      admin_db.db_id,
      "_acme_owner",
      false,
      CapMask::EMPTY,
      None,
    );
    owner_spec.allowed_db_id = None;
    owner_spec.can_login = false;
    let owner = engine.create_role_budget(owner_spec, budget).await?;

    let mut alice_spec =
      CreateRoleSpec::login(org_id, admin_db.db_id, "alice", false, CapMask::EMPTY, None);
    alice_spec.allowed_db_id = None;
    let mut bob_spec =
      CreateRoleSpec::login(org_id, admin_db.db_id, "bob", false, CapMask::EMPTY, None);
    bob_spec.allowed_db_id = None;
    let alice = engine.create_role_budget(alice_spec, budget).await?;
    let bob = engine.create_role_budget(bob_spec, budget).await?;

    let name = "blog@acme";
    let db_id = DatabaseId::new(seed_id(&format!("{}.db", org_id.get()), name));
    let db_meta = engine
      .ensure_database_with_id(org_id, db_id, name, owner.role_id, budget)
      .await?;

    let auth = PgOrgAuth::new(Rc::clone(&engine), None);
    let first =
      ServerSecret::from_password(b"test", b"admin-test", SCRAM_DEFAULT_ITERATION)?.encode();
    let second =
      ServerSecret::from_password(b"next", b"admin-next", SCRAM_DEFAULT_ITERATION)?.encode();
    let first_cred = prov.credential(first.as_bytes())?;
    let second_cred = prov.credential(second.as_bytes())?;
    assert!(prov.valid_login(&first_cred));
    assert!(prov.valid_login(&second_cred));

    assert!(
      engine
        .get_role(org_id, alice.role_id, budget)
        .await?
        .ok_or("alice")?
        .scram_verifier()
        .is_none()
    );

    let rotate = |role_id: RoleId, verifier: Vec<u8>| {
      let engine = Rc::clone(&engine);
      async move {
        let mut role = engine
          .get_role(org_id, role_id, budget)
          .await?
          .ok_or("missing role")?;
        role.scram_verifier = Some(verifier);
        engine.alter_role_budget(&role, budget).await?;
        Ok::<_, Box<dyn Error>>(())
      }
    };

    rotate(alice.role_id, first.as_bytes().to_vec()).await?;
    rotate(bob.role_id, second.as_bytes().to_vec()).await?;
    assert!(login(&auth, "acme", "alice", name).await.is_err());
    assert!(login(&auth, "acme", "bob", name).await.is_err());

    let admin_session = login(&auth, "acme", "admin", "admin_main").await?;
    let mut admin_sql = EmbedSqlSession::new(Rc::clone(&engine), admin_session);
    let abort = AbortSource::new();
    let token = abort.token();
    admin_sql
      .execute_simple(
        &format!("GRANT CONNECT ON DATABASE \"{name}\" TO alice"),
        budget,
        &token,
      )
      .await
      .map_err(|diag| diag.message.to_string())?;

    let session = login(&auth, "acme", "alice", name).await?;
    assert_eq!(session.db_id.get(), db_meta.db_id.get());
    assert_eq!(session.tenant_id.get(), org_id.get());
    assert_eq!(session.principal_id.get(), alice.role_id.get());
    assert!(login(&auth, "acme", "bob", name).await.is_err());

    let extra_name = "shop@acme";
    let extra_id = DatabaseId::new(seed_id(&format!("{}.db", org_id.get()), extra_name));
    let _extra = engine
      .ensure_database_with_id(org_id, extra_id, extra_name, owner.role_id, budget)
      .await?;
    admin_sql
      .execute_simple(
        &format!("GRANT CONNECT ON DATABASE \"{extra_name}\" TO alice"),
        budget,
        &token,
      )
      .await
      .map_err(|diag| diag.message.to_string())?;

    for database in [name, extra_name] {
      let session = login(&auth, "acme", "alice", database).await?;
      let mut sql = EmbedSqlSession::new(Rc::clone(&engine), session);
      let query = format!("SELECT has_database_privilege('{database}', 'CONNECT')");
      assert_eq!(cell_str(&mut sql, &query).await?.as_deref(), Some("t"));
    }

    let current = engine
      .get_role(org_id, alice.role_id, budget)
      .await?
      .ok_or("alice")?;
    assert!(current.scram_verifier() == Some(first.as_bytes()));
    rotate(alice.role_id, second.as_bytes().to_vec()).await?;
    let current = engine
      .get_role(org_id, alice.role_id, budget)
      .await?
      .ok_or("alice")?;
    assert!(current.scram_verifier() == Some(second.as_bytes()));

    admin_sql
      .execute_simple(
        &format!("GRANT CONNECT ON DATABASE \"{name}\" TO bob"),
        budget,
        &token,
      )
      .await
      .map_err(|diag| diag.message.to_string())?;
    admin_sql
      .execute_simple(
        &format!("REVOKE CONNECT ON DATABASE \"{name}\" FROM alice"),
        budget,
        &token,
      )
      .await
      .map_err(|diag| diag.message.to_string())?;
    assert!(login(&auth, "acme", "alice", name).await.is_err());
    let session = login(&auth, "acme", "bob", name).await?;
    assert_eq!(session.principal_id.get(), bob.role_id.get());

    let mut bob_role = engine
      .get_role(org_id, bob.role_id, budget)
      .await?
      .ok_or("bob")?;
    bob_role.disabled = true;
    engine.alter_role_budget(&bob_role, budget).await?;
    assert!(login(&auth, "acme", "bob", name).await.is_err());
    bob_role.disabled = false;
    engine.alter_role_budget(&bob_role, budget).await?;
    assert_eq!(
      login(&auth, "acme", "bob", name).await?.principal_id.get(),
      bob.role_id.get()
    );
    Ok::<_, Box<dyn Error>>(())
  }))?;
  Ok(())
}
