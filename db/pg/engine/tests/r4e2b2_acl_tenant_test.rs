//! Regression coverage for the r4e2b2 scope:
//! - `GRANT ... ALL ... IN SCHEMA` dispatches on the structured AST
//! - `DROP TENANT` tears down the tenant databases and control-plane rows

mod support;

use std::{error, rc::Rc};

use anydb_base::{EngineKind, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, PgTenantAuth, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::mock_engine;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

#[test]
fn grant_dispatch_consumes_the_structured_scope() {
  let source = include_str!("../src/sql/ddl/acl_owner.rs");
  for needle in [
    "all functions in schema",
    "all tables in schema",
    " in schema ",
  ] {
    assert!(
      !source.contains(needle),
      "GRANT dispatch must not branch on the raw SQL substring {needle:?}"
    );
  }
  assert!(
    source.contains("all_in_schema"),
    "GRANT dispatch must consume the structured all_in_schema family"
  );
}

#[test]
fn drop_tenant_removes_databases_and_metadata() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (admin_tenant, admin_db, admin_role) = engine
      .seed("tenant_admin", "admin_db", "admin", Default::default())
      .await?;
    let (victim, victim_db, _victim_role) = engine
      .seed("tenant_victim", "victim_db", "victim", Default::default())
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(admin_tenant, admin_db, admin_role).identity,
    );
    session
      .execute_simple(
        "DROP TENANT tenant_victim;",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    let store = engine.tenant_store()?;
    assert!(
      store
        .get_tenant(victim.tenant_id, TimeoutBudget::empty())
        .await?
        .is_none(),
      "DROP TENANT must delete the tenant metadata row"
    );
    assert!(
      engine
        .probe()
        .kv
        .get_database(victim.tenant_id, victim_db.db_id, TimeoutBudget::empty())
        .await?
        .is_none(),
      "DROP TENANT must delete every database of the tenant"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn login_role(
  auth: &PgTenantAuth<MockTiKvClient>,
  tenant: &str,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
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

async fn run_ok(session: &mut EmbedSqlSession<MockTiKvClient>, sql: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(diag)
}

async fn run_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<String, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected error for: {sql}")),
    Err(err) => Ok(err.sqlstate.to_owned()),
  }
}

async fn query_col0_li(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Vec<String>, String> {
  let abort = AbortSource::new();
  let mut out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(Vec::new());
  };
  Ok(
    batch
      .row_li
      .into_iter()
      .map(|row| {
        row
          .first()
          .and_then(|cell| cell.as_ref())
          .map(|raw| String::from_utf8_lossy(raw).into_owned())
          .unwrap_or_default()
      })
      .collect(),
  )
}

#[test]
fn ddl_executors_consume_structured_ast_without_text_contains() {
  for (path, source) in [
    (
      "alter_table.rs",
      include_str!("../src/sql/ddl/alter_table.rs"),
    ),
    (
      "schema_type.rs",
      include_str!("../src/sql/ddl/schema_type.rs"),
    ),
    ("dispatch.rs", include_str!("../src/sql/ddl/dispatch.rs")),
    (
      "acl_owner_to.rs",
      include_str!("../src/sql/ddl/acl_owner_to.rs"),
    ),
  ] {
    assert!(
      !source.contains("lower.contains(") && !source.contains("lower_options.contains("),
      "{path} must not use substring .contains() fallback"
    );
  }
  let owner_to = include_str!("../src/sql/ddl/acl_owner_to.rs");
  assert!(
    !owner_to.contains("exec_owner_to_validated") && !owner_to.contains("parse_owner_object"),
    "acl_owner_to.rs must not keep legacy text-parsed owner shim"
  );
  let alter_tbl = include_str!("../src/sql/ddl/alter_table.rs");
  assert!(
    alter_tbl.contains("AlterActionDetail::RowLevelSecurity")
      && alter_tbl.contains("AlterActionDetail::SetDefault"),
    "alter_table.rs must consume structured AlterActionDetail variants"
  );
}

#[test]
fn r4e1b_handoff_no_force_rls_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (tenant, db, _super_role) = engine
      .seed(
        "t_rls_noforce",
        "main_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let owner_role = engine
      .create_role(
        tenant.tenant_id,
        db.db_id,
        "tbl_owner",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let mut owner = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant, db, owner_role).identity,
    );
    run_ok(
      &mut owner,
      "CREATE TABLE rls_doc (id int8 PRIMARY KEY, tag text);
       INSERT INTO rls_doc VALUES (1, 'keep'), (2, 'hide');
       ALTER TABLE rls_doc ENABLE ROW LEVEL SECURITY;
       CREATE POLICY p_keep ON rls_doc FOR SELECT USING (tag = 'keep');
       ALTER TABLE rls_doc FORCE ROW LEVEL SECURITY;",
    )
    .await?;
    assert_eq!(
      query_col0_li(&mut owner, "SELECT id FROM rls_doc ORDER BY id").await?,
      vec!["1"]
    );
    run_ok(
      &mut owner,
      "ALTER TABLE rls_doc NO FORCE ROW LEVEL SECURITY;",
    )
    .await?;
    assert_eq!(
      query_col0_li(&mut owner, "SELECT id FROM rls_doc ORDER BY id").await?,
      vec!["1", "2"]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r4e1b_handoff_alter_type_anchor_direction_and_rename_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (tenant, db, super_role) = engine
      .seed(
        "t_enum_ast",
        "main_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant, db, super_role).identity,
    );
    run_ok(
      &mut sess,
      "CREATE TYPE stage AS ENUM ('a', 'c', 'e');
       ALTER TYPE stage ADD VALUE 'b' BEFORE 'c';
       ALTER TYPE stage ADD VALUE 'd' AFTER 'c';
       ALTER TYPE stage ADD VALUE IF NOT EXISTS 'b' BEFORE 'c';
       ALTER TYPE stage RENAME VALUE 'b' TO 'b2';",
    )
    .await?;
    let label_li = query_col0_li(
      &mut sess,
      "SELECT e.enumlabel
       FROM pg_enum e
       JOIN pg_type t ON t.oid = e.enumtypid
       WHERE t.typname = 'stage'
       ORDER BY e.enumsortorder",
    )
    .await?;
    assert_eq!(label_li, vec!["a", "b2", "c", "d", "e"]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r4e1b_handoff_grant_distinguishes_role_vs_privilege_keyword_and_ast_names() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (_tenant, _db, _) = engine
      .seed("t_kw_grant", "main_db", "admin", TimeoutCeiling::default())
      .await?;
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some("t_kw_grant"))?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_role(&auth, "t_kw_grant", "admin", "main_db").await?,
    );
    run_ok(
      &mut admin,
      r#"
      CREATE ROLE "select" LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;
      GRANT CONNECT ON DATABASE main_db TO bob;
      CREATE TABLE kw_t (id int8 PRIMARY KEY);
      INSERT INTO kw_t VALUES (1);
      GRANT "select" TO bob;
      "#,
    )
    .await?;
    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_role(&auth, "t_kw_grant", "bob", "main_db").await?,
    );
    // Role membership grant (`object == None`) must not leak table SELECT privilege.
    assert_eq!(run_err(&mut bob, "SELECT id FROM kw_t;").await?, "42501");
    // Now grant table SELECT privilege (`object == Some(Table)`) to the `"select"` role.
    run_ok(&mut admin, r#"GRANT SELECT ON TABLE kw_t TO "select";"#).await?;
    assert_eq!(
      query_col0_li(&mut bob, "SELECT id FROM kw_t;").await?,
      vec!["1"]
    );
    // AST edge cases: literal keyword-named columns and `NO CYCLE` sequences.
    run_ok(
      &mut admin,
      r#"
      CREATE SEQUENCE my_cycle_seq NO CYCLE NO MINVALUE;
      ALTER TABLE kw_t ADD COLUMN if_not_exists int4 DEFAULT 7;
      ALTER TABLE kw_t ALTER COLUMN if_not_exists SET DATA TYPE varchar(16);
      "#,
    )
    .await?;
    // `DROP COLUMN if_exists` (no `IF EXISTS` clause) must still raise 42703!
    assert_eq!(
      run_err(&mut admin, "ALTER TABLE kw_t DROP COLUMN if_exists;").await?,
      "42703"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
