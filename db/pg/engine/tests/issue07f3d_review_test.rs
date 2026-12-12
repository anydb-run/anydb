//! Regression coverage for the two `07f3d` review passes.

mod support;
use std::{rc::Rc, str::from_utf8};

use anydb_autoid::AutoIdKey;
use anydb_base::{EngineKind, RoleScope, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, PgTenantAuth};
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), String>;

fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

async fn exec_all(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  batch: &str,
) -> Result<(), String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let _ = sql(
    session
      .execute_simple(batch, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

async fn exec_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  text: &str,
) -> Result<String, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  match session
    .execute_simple(text, TimeoutBudget::empty(), &token)
    .await
  {
    Ok(_) => Err(format!("expected failure: {text}")),
    Err(diag) => Ok(diag.sqlstate.to_owned()),
  }
}

async fn cell_str(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<Option<String>, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(query, TimeoutBudget::empty(), &token)
      .await,
  )?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(None);
  };
  Ok(
    batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .and_then(|raw| from_utf8(raw).ok())
      .map(str::to_owned),
  )
}

async fn login(
  auth: &PgTenantAuth<MockTiKvClient>,
  tenant: &str,
  role: &str,
  db: &str,
) -> Result<anydb_engine_spi::SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: db,
    tenant_hint: Some(tenant),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(tenant),
  };
  auth
    .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

struct Fixture {
  engine: Rc<EngineCtx<MockTiKvClient>>,
  auth: PgTenantAuth<MockTiKvClient>,
  admin: EmbedSqlSession<MockTiKvClient>,
  tenant_id: anydb_base::TenantId,
}

async fn build() -> Result<Fixture, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (tenant, ..) = engine
    .seed("review", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some("review")).map_err(|e| e.to_string())?;
  let admin_id = login(&auth, "review", "admin", "main_db").await?;
  Ok(Fixture {
    engine: Rc::clone(&engine),
    auth,
    admin: EmbedSqlSession::new(engine, admin_id),
    tenant_id: tenant.tenant_id,
  })
}

#[test]
fn password_literals_never_flip_role_attributes() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE ROLE victim LOGIN PASSWORD 'first' NOSUPERUSER NOBYPASSRLS;",
    )
    .await?;
    exec_all(
      &mut f.admin,
      "ALTER ROLE victim PASSWORD 'superuser bypassrls login';",
    )
    .await?;
    let store = f.engine.tenant_store().map_err(|e| e.to_string())?;
    let role = store
      .get_role_by_name(
        f.tenant_id,
        EngineKind::Pg,
        "victim",
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|e| e.to_string())?
      .ok_or_else(|| String::from("victim role missing"))?;
    assert_eq!(role.scope, RoleScope::DatabaseScoped);
    assert!(!role.bypass_rls);
    assert!(role.can_login);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn database_grant_requires_owner_or_tenant_admin() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE intruder LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE DATABASE intruder_db OWNER intruder;
      CREATE DATABASE secret_db OWNER admin;
      "#,
    )
    .await?;
    let intruder = login(&f.auth, "review", "intruder", "intruder_db").await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&f.engine), intruder);
    let state = exec_err(
      &mut session,
      "GRANT CONNECT ON DATABASE secret_db TO intruder;",
    )
    .await?;
    assert_eq!(state, "42501");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn reassign_owned_requires_role_membership() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE object_owner NOLOGIN;
      CREATE ROLE attacker LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE DATABASE attacker_db OWNER attacker;
      "#,
    )
    .await?;
    let attacker = login(&f.auth, "review", "attacker", "attacker_db").await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&f.engine), attacker);
    let state = exec_err(&mut session, "REASSIGN OWNED BY object_owner TO attacker;").await?;
    assert_eq!(state, "42501");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn drop_database_rejects_active_sessions_and_force_drops() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(&mut f.admin, "CREATE DATABASE busy_db;").await?;
    let busy = login(&f.auth, "review", "admin", "busy_db").await?;
    let _busy_session = EmbedSqlSession::new(Rc::clone(&f.engine), busy);
    let state = exec_err(&mut f.admin, "DROP DATABASE busy_db;").await?;
    assert_eq!(state, "55006");
    exec_all(&mut f.admin, "DROP DATABASE busy_db WITH (FORCE);").await?;
    let exists = cell_str(
      &mut f.admin,
      "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = 'busy_db');",
    )
    .await?;
    assert_eq!(exists.as_deref(), Some("f"));
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn nested_exists_in_plpgsql_terminates() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE FUNCTION nested_exists() RETURNS bool LANGUAGE plpgsql AS $$
      BEGIN
        RETURN EXISTS (SELECT 1 WHERE EXISTS (SELECT 1 WHERE 1 = 1));
      END
      $$;
      "#,
    )
    .await?;
    let value = cell_str(&mut f.admin, "SELECT nested_exists();").await?;
    assert_eq!(value.as_deref(), Some("t"));
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn do_block_flushes_ddl_and_keeps_dml() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      DO $$
      BEGIN
        CREATE TABLE do_atomic (id int);
        INSERT INTO do_atomic VALUES (1), (2);
      END
      $$;
      "#,
    )
    .await?;
    let cnt = cell_str(&mut f.admin, "SELECT count(*) FROM do_atomic;").await?;
    assert_eq!(cnt.as_deref(), Some("2"));
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn template_clone_remaps_enum_and_policy_state() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE DATABASE tpl_db;
      "#,
    )
    .await?;
    let tpl = login(&f.auth, "review", "admin", "tpl_db").await?;
    let mut tpl_session = EmbedSqlSession::new(Rc::clone(&f.engine), tpl.clone());
    exec_all(
      &mut tpl_session,
      r#"
      CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
      CREATE TABLE mood_log (id int PRIMARY KEY, feeling mood);
      INSERT INTO mood_log VALUES (1, 'ok');
      CREATE TABLE policy_tbl (id int);
      CREATE POLICY p ON policy_tbl USING (id > 0);
      "#,
    )
    .await?;
    let src_meta = f
      .engine
      .dir
      .borrow()
      .table(tpl.tenant_id, tpl.db_id, "mood_log")
      .cloned()
      .ok_or_else(|| String::from("source table missing"))?;
    exec_all(&mut f.admin, "CREATE DATABASE clone_db TEMPLATE tpl_db;").await?;
    let clone = login(&f.auth, "review", "admin", "clone_db").await?;
    let mut clone_session = EmbedSqlSession::new(Rc::clone(&f.engine), clone.clone());
    let value = cell_str(
      &mut clone_session,
      "SELECT feeling::text FROM mood_log WHERE id = 1;",
    )
    .await?;
    assert_eq!(value.as_deref(), Some("ok"));
    let clone_meta = f
      .engine
      .dir
      .borrow()
      .table(clone.tenant_id, clone.db_id, "mood_log")
      .cloned()
      .ok_or_else(|| String::from("cloned table missing"))?;
    assert_ne!(clone_meta.meta.table_id, src_meta.meta.table_id);
    let enum_oid = clone_meta
      .meta
      .column_li
      .iter()
      .find(|column| column.name.as_str() == "feeling")
      .and_then(|column| column.enum_type_oid)
      .ok_or_else(|| String::from("cloned enum oid missing"))?;
    let cloned_enum = f
      .engine
      .dir
      .borrow()
      .enum_by_oid(clone.tenant_id, clone.db_id, enum_oid)
      .map(|item| item.pg_oid);
    assert_eq!(cloned_enum, Some(enum_oid));
    // Row-security policies are persisted and registered in Tier-2, with the
    // policy table id remapped to the cloned table.
    let policy_tbl = f
      .engine
      .dir
      .borrow()
      .table(clone.tenant_id, clone.db_id, "policy_tbl")
      .cloned()
      .ok_or_else(|| String::from("cloned policy table missing"))?;
    assert_eq!(policy_tbl.policy_li.len(), 1);
    assert_eq!(policy_tbl.policy_li[0].table_id, policy_tbl.meta.table_id);
    let persisted = f
      .engine
      .catalog
      .list_policy_li(
        clone.tenant_id,
        clone.db_id,
        policy_tbl.meta.schema_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(persisted.len(), 1);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn revoke_connect_and_default_role_scope() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE DATABASE revoke_db;
      CREATE ROLE revoke_user LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      "#,
    )
    .await?;
    // A freshly created role has no database boundary and no grant yet.
    assert!(
      login(&f.auth, "review", "revoke_user", "revoke_db")
        .await
        .is_err()
    );
    assert!(
      login(&f.auth, "review", "revoke_user", "main_db")
        .await
        .is_err()
    );
    exec_all(
      &mut f.admin,
      "GRANT CONNECT ON DATABASE revoke_db TO revoke_user;",
    )
    .await?;
    assert!(
      login(&f.auth, "review", "revoke_user", "revoke_db")
        .await
        .is_ok()
    );
    exec_all(
      &mut f.admin,
      "REVOKE CONNECT ON DATABASE revoke_db FROM revoke_user;",
    )
    .await?;
    assert!(
      login(&f.auth, "review", "revoke_user", "revoke_db")
        .await
        .is_err(),
      "REVOKE CONNECT must actually remove access"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn database_scoped_role_needs_explicit_access_and_revoke_is_scoped() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE DATABASE db_a;
      CREATE DATABASE db_b;
      CREATE ROLE scoped_user LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      "#,
    )
    .await?;
    // A newly created database-scoped role has no direct database boundary, so
    // neither a control database nor an unrelated one may be opened.
    assert!(
      login(&f.auth, "review", "scoped_user", "main_db")
        .await
        .is_err(),
      "a fresh database-scoped role must not enter the control database"
    );
    assert!(
      login(&f.auth, "review", "scoped_user", "db_a")
        .await
        .is_err(),
      "a fresh database-scoped role must not enter an unrelated database"
    );
    // Ownership is an independent access path.
    exec_all(&mut f.admin, "CREATE DATABASE owner_db OWNER scoped_user;").await?;
    assert!(
      login(&f.auth, "review", "scoped_user", "owner_db")
        .await
        .is_ok(),
      "owning a database must grant access"
    );
    exec_all(
      &mut f.admin,
      "GRANT CONNECT ON DATABASE db_a TO scoped_user;",
    )
    .await?;
    assert!(
      login(&f.auth, "review", "scoped_user", "db_a")
        .await
        .is_ok()
    );
    // A second grant moves the single stored boundary to db_b.
    exec_all(
      &mut f.admin,
      "GRANT CONNECT ON DATABASE db_b TO scoped_user;",
    )
    .await?;
    assert!(
      login(&f.auth, "review", "scoped_user", "db_b")
        .await
        .is_ok()
    );
    // Revoking db_a must not clear the live db_b boundary.
    exec_all(
      &mut f.admin,
      "REVOKE CONNECT ON DATABASE db_a FROM scoped_user;",
    )
    .await?;
    assert!(
      login(&f.auth, "review", "scoped_user", "db_b")
        .await
        .is_ok(),
      "revoking db_a must not wipe the db_b boundary"
    );
    exec_all(
      &mut f.admin,
      "REVOKE CONNECT ON DATABASE db_b FROM scoped_user;",
    )
    .await?;
    assert!(
      login(&f.auth, "review", "scoped_user", "db_b")
        .await
        .is_err(),
      "revoking the held database must remove access"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn nested_array_constructor_builds_real_multidimensional_array() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE FUNCTION nested_bracket() RETURNS int[] LANGUAGE plpgsql AS $$
      BEGIN
        RETURN ARRAY[[1, 2], [3, 4]];
      END
      $$;
      CREATE FUNCTION nested_explicit() RETURNS int[] LANGUAGE plpgsql AS $$
      BEGIN
        RETURN ARRAY[ARRAY[1, 2], ARRAY[3, 4]];
      END
      $$;
      "#,
    )
    .await?;
    for query in ["SELECT nested_bracket();", "SELECT nested_explicit();"] {
      let value = cell_str(&mut f.admin, query).await?;
      assert_eq!(
        value.as_deref(),
        Some("{{1,2},{3,4}}"),
        "unexpected multidimensional array text for {query}"
      );
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn template_clone_clears_the_reserved_sequence_watermark() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(&mut f.admin, "CREATE DATABASE seq_tpl;").await?;
    let tpl = login(&f.auth, "review", "admin", "seq_tpl").await?;
    let tpl_db = tpl.db_id;
    let mut tpl_session = EmbedSqlSession::new(Rc::clone(&f.engine), tpl);
    exec_all(&mut tpl_session, "CREATE SEQUENCE seq;").await?;
    assert_eq!(
      cell_str(&mut tpl_session, "SELECT nextval('seq');")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      cell_str(&mut tpl_session, "SELECT nextval('seq');")
        .await?
        .as_deref(),
      Some("2")
    );
    let pg_oid = f
      .engine
      .dir
      .borrow()
      .sequence_in(f.tenant_id, tpl_db, SchemaId::new(1), "seq")
      .map(|entry| entry.meta.pg_oid.get())
      .ok_or("template sequence is not resident")?;
    let key =
      AutoIdKey::column(f.tenant_id.get(), tpl_db.get(), 0, pg_oid).map_err(|e| e.to_string())?;
    let reserved = f.engine.auto_id.0.slot_of(key).map_or(0, |slot| slot.end);
    assert!(reserved >= 2);

    exec_all(&mut f.admin, "CREATE DATABASE seq_clone TEMPLATE seq_tpl;").await?;
    let clone = login(&f.auth, "review", "admin", "seq_clone").await?;
    let mut clone_session = EmbedSqlSession::new(Rc::clone(&f.engine), clone);
    let cloned: i64 = cell_str(&mut clone_session, "SELECT nextval('seq');")
      .await?
      .ok_or("missing cloned nextval")?
      .parse()
      .map_err(|e| format!("bad cloned sequence value: {e}"))?;
    assert!(
      cloned > reserved,
      "cloned sequence {cloned} must clear the reserved watermark {reserved}"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn do_block_rolls_back_every_statement_when_a_later_ddl_fails() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(&mut f.admin, "CREATE TABLE do_dml_target (id int);").await?;
    let state = exec_err(
      &mut f.admin,
      r#"
      DO $$
      DECLARE
        dummy int;
      BEGIN
        dummy := 1;
        INSERT INTO do_dml_target VALUES (7);
        CREATE TABLE do_first_ddl (id int);
        CREATE TABLE do_first_ddl (id int);
      END
      $$;
      "#,
    )
    .await?;
    assert_eq!(state, "42P07", "the duplicate DDL must fail");
    let cnt = cell_str(&mut f.admin, "SELECT count(*) FROM do_dml_target;").await?;
    assert_eq!(
      cnt.as_deref(),
      Some("0"),
      "the preceding INSERT must roll back with the failed DDL"
    );
    assert_eq!(
      exec_err(&mut f.admin, "SELECT count(*) FROM do_first_ddl;").await?,
      "42P01",
      "the first DDL must roll back with the failed routine"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn alter_function_owner_strips_schema_and_rejects_missing_target() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE fn_owner NOLOGIN;
      CREATE FUNCTION my_fn() RETURNS int LANGUAGE plpgsql AS $$
      BEGIN
        RETURN 1;
      END
      $$;
      "#,
    )
    .await?;
    exec_all(
      &mut f.admin,
      "ALTER FUNCTION public.my_fn() OWNER TO fn_owner;",
    )
    .await?;
    assert_eq!(
      exec_err(
        &mut f.admin,
        "ALTER FUNCTION public.no_such_fn() OWNER TO fn_owner;"
      )
      .await?,
      "42883"
    );
    assert_eq!(
      exec_err(
        &mut f.admin,
        "ALTER FUNCTION wrong_schema.my_fn() OWNER TO fn_owner;"
      )
      .await?,
      "42883"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn alter_role_ignores_literals_and_role_name_substrings() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE my_superuser LOGIN PASSWORD 'first' NOSUPERUSER NOBYPASSRLS;
      "#,
    )
    .await?;
    exec_all(
      &mut f.admin,
      "ALTER ROLE my_superuser PASSWORD 'statement_timeout = 1ms';",
    )
    .await?;
    let store = f.engine.tenant_store().map_err(|e| e.to_string())?;
    let role = store
      .get_role_by_name(
        f.tenant_id,
        EngineKind::Pg,
        "my_superuser",
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|e| e.to_string())?
      .ok_or_else(|| String::from("my_superuser role missing"))?;
    assert_eq!(role.scope, RoleScope::DatabaseScoped);
    assert!(!role.bypass_rls);
    assert_eq!(role.timeout_ceiling, TimeoutCeiling::default());
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn grant_on_all_in_missing_schema_is_rejected() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(&mut f.admin, "CREATE ROLE schema_grantee;").await?;
    assert_eq!(
      exec_err(
        &mut f.admin,
        "GRANT SELECT ON ALL TABLES IN SCHEMA ghost_schema TO schema_grantee;"
      )
      .await?,
      "3F000"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn missing_role_and_database_report_precise_sqlstates() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    assert_eq!(
      exec_err(&mut f.admin, "ALTER ROLE ghost PASSWORD 'x';").await?,
      "42704"
    );
    assert_eq!(
      exec_err(&mut f.admin, "ALTER DATABASE ghost IS_TEMPLATE = true;").await?,
      "3D000"
    );
    assert_eq!(
      exec_err(&mut f.admin, "DROP DATABASE ghost;").await?,
      "3D000"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn qualified_names_resolve_independently_in_functions_and_preflight() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE fn_owner2 NOLOGIN;
      CREATE SCHEMA s1; CREATE SCHEMA s2;
      CREATE FUNCTION s1.dup_fn() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;
      CREATE FUNCTION s2.dup_fn() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 2; END $$;
      ALTER FUNCTION s2.dup_fn() OWNER TO fn_owner2;
      ALTER FUNCTION s1.dup_fn() OWNER TO fn_owner2;
      DO $$ DECLARE dummy int; BEGIN
        dummy := 1;
        CREATE TABLE s1.same_tbl (id int);
        CREATE TABLE s2.same_tbl (id int);
      END $$;
      "#,
    )
    .await?;
    for query in [
      "SELECT count(*) FROM s1.same_tbl;",
      "SELECT count(*) FROM s2.same_tbl;",
    ] {
      assert_eq!(cell_str(&mut f.admin, query).await?.as_deref(), Some("0"));
    }
    let state = exec_err(
      &mut f.admin,
      "DO $$ DECLARE dummy int; BEGIN dummy := 1; CREATE TABLE pf_created (id int); ALTER TABLE missing_tbl ADD COLUMN x int; END $$;",
    )
    .await?;
    assert_eq!(state, "42P01");
    assert_eq!(exec_err(&mut f.admin, "SELECT count(*) FROM pf_created;").await?, "42P01");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn operator_class_requires_schema_ownership() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE op_outsider LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE SCHEMA guarded_schema;
      GRANT CONNECT ON DATABASE main_db TO op_outsider;
      "#,
    )
    .await?;
    let outsider = login(&f.auth, "review", "op_outsider", "main_db").await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&f.engine), outsider);
    let state = exec_err(
      &mut session,
      "CREATE OPERATOR CLASS guarded_schema.guarded_ops FOR TYPE int USING btree AS STORAGE int;",
    )
    .await?;
    assert_eq!(state, "42501");
    Ok::<(), String>(())
  })?;
  Ok(())
}
