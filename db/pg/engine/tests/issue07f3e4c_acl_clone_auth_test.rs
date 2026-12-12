//! Regression coverage for function `EXECUTE`, cloned routine ownership and
//! password login classification under Issue 07f3e4c:
//! - `REVOKE EXECUTE` reaches storage, blocks the call and flips
//!   `has_function_privilege`
//! - a template clone keeps the source routine owner and ACL
//! - an absent role on the password path resolves to the verifier-less
//!   `28P01` denial while a `NOLOGIN` role keeps `28000`

use anydb_pg_engine::engine::CreateRoleSpec;
#[path = "support/pl_sql.rs"]
mod pl_sql;
mod support;

use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, RoleScope, TenantId, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, PgTenantAuth, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::{cell_str, exec_all, exec_err};

type TestResult = Result<(), String>;

struct Fixture {
  engine: Rc<EngineCtx<MockTiKvClient>>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  tenant: anydb_tenant::TenantMeta,
  database: anydb_catalog::DatabaseMeta,
  admin_role: anydb_tenant::TenantRole,
}

fn session(f: &Fixture, role: &anydb_tenant::TenantRole) -> EmbedSqlSession<MockTiKvClient> {
  EmbedSqlSession::new(
    Rc::clone(&f.engine),
    auth_lookup(f.tenant.clone(), f.database.clone(), role.clone()).identity,
  )
}

async fn make_role(f: &Fixture, name: &str) -> Result<anydb_tenant::TenantRole, String> {
  f.engine
    .create_role(f.tenant_id, f.db_id, name, RoleScope::DatabaseScoped, None)
    .await
    .map_err(|err| err.to_string())
}

async fn fixture(tenant: &str) -> Result<(Fixture, EmbedSqlSession<MockTiKvClient>), String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (tenant_meta, db_meta, admin_role) = engine
    .seed(tenant, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let f = Fixture {
    engine,
    tenant_id: tenant_meta.tenant_id,
    db_id: db_meta.db_id,
    tenant: tenant_meta,
    database: db_meta,
    admin_role,
  };
  let admin = session(&f, &f.admin_role);
  Ok((f, admin))
}

fn login_req<'a>(role: &'a str, tenant: &'a str) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: "main_db",
    tenant_hint: Some(tenant),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(tenant),
  }
}

#[test]
fn revoke_and_grant_execute_gate_routine_call() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (f, mut admin) = fixture("acl_exec").await?;
    let exec_role = make_role(&f, "exec_u").await?;
    let mut exec_sess = session(&f, &exec_role);
    for stmt in [
      "CREATE FUNCTION secure_fn() RETURNS int4 LANGUAGE sql AS $$ SELECT 7 $$;",
      r#"
      CREATE FUNCTION secure_pl() RETURNS int4 LANGUAGE plpgsql AS $$
      BEGIN RETURN 9; END
      $$;
      "#,
    ] {
      exec_all(&mut admin, stmt).await?;
    }
    assert_eq!(
      cell_str(
        &mut admin,
        "SELECT has_function_privilege('exec_u', 'secure_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("t")),
      "a new function grants EXECUTE to PUBLIC"
    );
    assert_eq!(
      cell_str(&mut exec_sess, "SELECT secure_fn();").await?,
      Some(String::from("7"))
    );

    exec_all(
      &mut admin,
      "REVOKE EXECUTE ON FUNCTION secure_fn() FROM PUBLIC;",
    )
    .await?;
    exec_all(
      &mut admin,
      "REVOKE EXECUTE ON FUNCTION secure_pl() FROM PUBLIC;",
    )
    .await?;
    assert_eq!(
      cell_str(
        &mut admin,
        "SELECT has_function_privilege('exec_u', 'secure_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("f")),
      "has_function_privilege must read the stored ACL"
    );
    assert_eq!(
      exec_err(&mut exec_sess, "SELECT secure_fn();").await?,
      "42501"
    );
    assert_eq!(
      exec_err(&mut exec_sess, "SELECT secure_pl();").await?,
      "42501"
    );

    exec_all(
      &mut admin,
      "GRANT EXECUTE ON FUNCTION secure_fn() TO exec_u;",
    )
    .await?;
    assert_eq!(
      cell_str(
        &mut admin,
        "SELECT has_function_privilege('exec_u', 'secure_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("t"))
    );
    assert_eq!(
      cell_str(&mut exec_sess, "SELECT secure_fn();").await?,
      Some(String::from("7"))
    );
    // The owner keeps implicit EXECUTE even after the PUBLIC grant is revoked.
    assert_eq!(
      cell_str(&mut admin, "SELECT secure_pl();").await?,
      Some(String::from("9"))
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn template_clone_keeps_routine_owner_and_acl() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (f, mut admin) = fixture("acl_clone").await?;
    // The owner must not be bound to the template database, because a cloned
    // database keeps that same owner.
    f.engine
      .create_role_budget(
        CreateRoleSpec {
          tenant_id: f.tenant_id,
          allowed_db_id: None,
          name: "low_u",
          scope: RoleScope::DatabaseScoped,
          can_login: true,
          can_create_db: false,
          can_create_role: false,
          bypass_rls: false,
          can_replicate: false,
          scram_verifier: None,
        },
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let exec_role = make_role(&f, "exec_u").await?;
    let other_role = make_role(&f, "other_u").await?;
    let tpl = f
      .engine
      .create_database(f.tenant_id, "tpl_r", f.admin_role.role_id)
      .await
      .map_err(|err| err.to_string())?;
    let mut tpl_admin = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      auth_lookup(f.tenant.clone(), tpl.clone(), f.admin_role.clone()).identity,
    );
    exec_all(
      &mut tpl_admin,
      r#"
      CREATE FUNCTION low_fn() RETURNS text
      LANGUAGE sql SECURITY DEFINER AS $$ SELECT current_user $$;
      "#,
    )
    .await?;
    exec_all(&mut tpl_admin, "ALTER FUNCTION low_fn() OWNER TO low_u;").await?;
    exec_all(
      &mut tpl_admin,
      "REVOKE EXECUTE ON FUNCTION low_fn() FROM PUBLIC;",
    )
    .await?;
    exec_all(
      &mut tpl_admin,
      "GRANT EXECUTE ON FUNCTION low_fn() TO exec_u;",
    )
    .await?;

    exec_all(&mut admin, "CREATE DATABASE dst_r TEMPLATE tpl_r;").await?;
    let dst = f
      .engine
      .catalog
      .list_database_li(f.tenant_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_r")
      .ok_or("missing cloned dst_r")?;
    let mut dst_exec = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      auth_lookup(f.tenant.clone(), dst.clone(), exec_role).identity,
    );
    let mut dst_other = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      auth_lookup(f.tenant.clone(), dst.clone(), other_role).identity,
    );
    assert_eq!(
      cell_str(&mut dst_exec, "SELECT low_fn();").await?,
      Some(String::from("low_u")),
      "a definer routine cloned from the template must keep its source owner"
    );
    assert_eq!(
      cell_str(
        &mut dst_exec,
        "SELECT has_function_privilege('exec_u', 'low_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("t")),
      "a clone must copy the source EXECUTE grant"
    );
    assert_eq!(
      cell_str(
        &mut dst_other,
        "SELECT has_function_privilege('other_u', 'low_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("f")),
      "a clone must keep the revoked PUBLIC grant"
    );
    assert_eq!(exec_err(&mut dst_other, "SELECT low_fn();").await?, "42501");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn missing_role_password_login_denies_without_a_verifier() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (f, mut admin) = fixture("auth_enum").await?;
    let auth = PgTenantAuth::new(Rc::clone(&f.engine), 0, Some("auth_enum"))
      .map_err(|err| err.to_string())?;
    let abort = AbortSource::new();
    let token = abort.token();

    let denied = auth
      .resolve_auth(
        &login_req("ghost_u", "auth_enum"),
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(|err| format!("a missing role must not fail the routing lookup: {err}"))?;
    assert!(
      denied.scram_verifier().is_none(),
      "a missing role resolves to no verifier, which the wire layer reports as 28P01"
    );
    assert_eq!(denied.identity.role_id.get(), 0);
    assert_eq!(anydb_pg_err::SQLSTATE_INVALID_PASSWORD, "28P01");

    // An existing `NOLOGIN` role keeps its precise `28000`.
    exec_all(&mut admin, "CREATE ROLE nologin_u NOLOGIN;").await?;
    let err = auth
      .resolve_auth(
        &login_req("nologin_u", "auth_enum"),
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .expect_err("a NOLOGIN role keeps the precise authorization failure");
    assert_eq!(err.sqlstate(), "28000");

    let err = auth
      .resolve_auth(
        &login_req("admin", "ghost_tenant"),
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .expect_err("an unknown tenant keeps the precise authorization failure");
    assert_eq!(err.sqlstate(), "28000");

    Ok::<(), String>(())
  })?;
  Ok(())
}
