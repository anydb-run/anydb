//! Regression coverage for card `r7d6`: structured parser AST consumption for
//! partitions, ownership, default privileges, sequence options, operator class
//! names and grammar-positioned `session_user`.

use std::{error, fmt::Display, rc::Rc, str::from_utf8};

use anydb_base::{DatabaseId, OrgId, PgDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgOrgAuth, RuntimeInvalidation, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  auth::login,
  support::{self, MockEngine, MockSession},
};

#[path = "r7d6_like.rs"]
mod r7d6_like;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

fn boxed(error: impl Display) -> Box<dyn error::Error> {
  error.to_string().into()
}

async fn exec(session: &mut MockSession, sql: &str) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let mut tag = String::new();
  for item in out {
    match item {
      ExecOutput::Command { cmd_tag } => tag = cmd_tag.to_string(),
      ExecOutput::RowSet(batch) => tag = batch.cmd_tag.to_string(),
      _ => {}
    }
  }
  Ok(tag)
}

async fn query_text(
  session: &mut MockSession,
  sql: &str,
) -> Result<(Vec<String>, Vec<Vec<String>>), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  for item in out {
    if let ExecOutput::RowSet(batch) = item {
      let name_li = batch.col_li.iter().map(|col| col.name.to_owned()).collect();
      let row_li = batch
        .row_li
        .iter()
        .map(|row| {
          row
            .iter()
            .map(|cell| {
              cell.map_or_else(String::new, |raw| {
                from_utf8(raw).unwrap_or_default().to_owned()
              })
            })
            .collect()
        })
        .collect();
      return Ok((name_li, row_li));
    }
  }
  Err(format!("expected a row set from {sql}").into())
}

async fn text_li(
  session: &mut MockSession,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  Ok(
    query_text(session, sql)
      .await?
      .1
      .into_iter()
      .map(|row| row.into_iter().next().unwrap_or_default())
      .collect(),
  )
}

async fn expect_sqlstate(
  session: &mut MockSession,
  sql: &str,
  sqlstate: &str,
) -> Result<(), Box<dyn error::Error>> {
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
  {
    Ok(_) => Err(format!("expected {sqlstate} from {sql}").into()),
    Err(error) if error.sqlstate == sqlstate => Ok(()),
    Err(error) => Err(
      format!(
        "expected {sqlstate}, got {} ({})",
        error.message, error.sqlstate
      )
      .into(),
    ),
  }
}

async fn superuser_session(engine: &Rc<MockEngine>) -> Result<MockSession, Box<dyn error::Error>> {
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await
    .map_err(boxed)?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(Rc::clone(engine), auth))
}

#[test]
fn partition_list_bound_and_quoted_detach() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "CREATE SCHEMA s1").await?;
    exec(
      &mut session,
      "CREATE TABLE p_list (k text, v int) PARTITION BY LIST (k)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE s1.\"p 1\" PARTITION OF p_list FOR VALUES IN ('a,b', 'TOMORROW')",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO p_list VALUES ('a,b', 1), ('TOMORROW', 2)",
    )
    .await?;
    assert_eq!(
      text_li(&mut session, "SELECT v FROM p_list ORDER BY v").await?,
      vec![String::from("1"), String::from("2")]
    );
    exec(
      &mut session,
      "ALTER TABLE p_list DETACH PARTITION s1.\"p 1\";",
    )
    .await?;
    assert_eq!(
      text_li(&mut session, "SELECT count(*) FROM s1.\"p 1\"").await?,
      vec![String::from("2")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn owner_default_privileges_and_sequence_options_accept_whitespace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "CREATE ROLE bob").await?;
    exec(&mut session, "CREATE TABLE owner_t (id int)").await?;
    exec(
      &mut session,
      "CREATE FUNCTION public.owner_fn() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
    )
    .await?;
    exec(
      &mut session,
      "/* c */
       ALTER
       FUNCTION public.owner_fn()
       OWNER
       TO bob;",
    )
    .await?;
    exec(
      &mut session,
      "ALTER
       TABLE owner_t
       OWNER
       TO
       bob",
    )
    .await?;
    exec(&mut session, "CREATE SEQUENCE seq_opt").await?;
    exec(&mut session, "CREATE TABLE seq_owner_t (id int)").await?;
    exec(
      &mut session,
      "ALTER SEQUENCE seq_opt
       INCREMENT
       BY
       2
       MINVALUE
       1
       RESTART
       WITH
       10",
    )
    .await?;
    exec(
      &mut session,
      "ALTER SEQUENCE seq_opt
       OWNED
       BY
       seq_owner_t.id",
    )
    .await?;
    let (_, seq_row_li) = query_text(
      &mut session,
      "SELECT seqincrement, seqmin FROM pg_sequence WHERE seqrelid = 'seq_opt'::regclass",
    )
    .await?;
    assert_eq!(seq_row_li, vec![vec![String::from("2"), String::from("1")]]);
    assert_eq!(
      text_li(&mut session, "SELECT nextval('seq_opt')").await?,
      vec![String::from("10")]
    );
    exec(
      &mut session,
      "ALTER DEFAULT PRIVILEGES
       FOR ROLE bob
       IN SCHEMA public
       GRANT SELECT
       ON TABLES
       TO PUBLIC",
    )
    .await?;
    exec(
      &mut session,
      "ALTER DEFAULT PRIVILEGES
       FOR ROLE bob
       IN SCHEMA public
       REVOKE SELECT
       ON TABLES
       FROM PUBLIC",
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn operator_class_resolves_the_qualified_schema() -> TestResult {
  let rt = MockRuntime::new()?;
  let diag = rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    let sql = "CREATE OPERATOR CLASS ghost_schema.ops FOR TYPE int USING btree AS STORAGE int";
    match session
      .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
      .await
    {
      Ok(_) => Err(boxed(format!("expected 3F000 from {sql}"))),
      Err(err) => Ok(err),
    }
  }))?;
  assert_eq!(diag.sqlstate, "3F000");
  assert!(!diag.message.is_empty());
  Ok(())
}

#[test]
fn session_user_keyword_column_reference_and_alias() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "CREATE TABLE t (session_user text)").await?;
    exec(&mut session, "INSERT INTO t VALUES ('column-value')").await?;

    let (name_li, row_li) = query_text(&mut session, "SELECT session_user").await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("alice")]]);

    let (name_li, row_li) = query_text(&mut session, "SELECT t.session_user FROM t").await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("column-value")]]);

    let (name_li, row_li) = query_text(&mut session, "SELECT session_user FROM t").await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("alice")]]);

    let (name_li, row_li) = query_text(
      &mut session,
      "SELECT t.session_user FROM (SELECT 1 AS session_user) t",
    )
    .await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("1")]]);

    let (name_li, row_li) = query_text(&mut session, "SELECT 1 AS session_user").await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("1")]]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn unsupported_ddl_options_are_not_silently_executed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "CREATE TABLE t (a int)").await?;
    exec(&mut session, "CREATE SEQUENCE s").await?;
    for sql in [
      "CREATE TABLE p (a int) PARTITION BY HASH (a ns.my_ops)",
      "ALTER TABLE t ENABLE REPLICA RULE rule1",
      "ALTER SEQUENCE s SET UNLOGGED",
      "ALTER SEQUENCE s SET LOGGED",
      "ALTER DEFAULT PRIVILEGES GRANT ALL ON SCHEMAS TO public",
      "ALTER DEFAULT PRIVILEGES GRANT ALL ON LARGE OBJECTS TO public",
      "ALTER DEFAULT PRIVILEGES GRANT ALL ON TYPES TO public",
      "ALTER DEFAULT PRIVILEGES IN SCHEMA public,other GRANT SELECT ON TABLES TO public",
      "SET LOCAL SESSION AUTHORIZATION alice",
    ] {
      expect_sqlstate(&mut session, sql, "0A000").await?;
    }
    exec(&mut session, "CREATE TABLE p (a int)").await?;
    exec(
      &mut session,
      "ALTER DEFAULT PRIVILEGES IN SCHEMA public,public GRANT SELECT ON TABLES TO public,public",
    )
    .await?;
    assert_eq!(
      text_li(&mut session, "SELECT 0b_10_0101").await?,
      vec!["37"]
    );
    let (names, rows) = query_text(
      &mut session,
      r#"SELECT U&'!0041\' UESCAPE '!' AS U&"x*0062" UESCAPE '*'"#,
    )
    .await?;
    assert_eq!(names, vec!["xb"]);
    assert_eq!(rows, vec![vec!["A\\"]]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ur7_20_rejected_default_privilege_changes_preserve_catalog() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut s = superuser_session(&engine).await?;
    exec(&mut s, "CREATE ROLE bob NOLOGIN").await?;
    exec(
      &mut s,
      "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO bob",
    )
    .await?;
    let acl = "SELECT a.privilege_type FROM pg_default_acl, aclexplode(defaclacl) AS a";
    assert_eq!(text_li(&mut s, acl).await?, ["SELECT"]);
    for action in [
      "IN SCHEMA public REVOKE GRANT OPTION FOR SELECT ON TABLES FROM bob",
      "IN SCHEMA public,public GRANT INSERT ON TABLES TO bob WITH GRANT OPTION",
      "IN SCHEMA public REVOKE SELECT ON TABLES FROM bob CASCADE",
      "IN SCHEMA public REVOKE SELECT ON TABLES FROM bob RESTRICT",
      "FOR ROLE alice,bob IN SCHEMA public GRANT ALL ON TABLES TO bob",
    ] {
      let sql = format!("ALTER DEFAULT PRIVILEGES {action}");
      expect_sqlstate(&mut s, &sql, "0A000").await?;
      assert_eq!(text_li(&mut s, acl).await?, ["SELECT"], "{sql}");
    }
    expect_sqlstate(
      &mut s,
      "ALTER DEFAULT PRIVILEGES GRANT SELECT ON ROUTINES TO bob",
      "42601",
    )
    .await?;
    assert_eq!(text_li(&mut s, acl).await?, ["SELECT"]);
    exec(
      &mut s,
      "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE SELECT ON TABLES FROM bob",
    )
    .await?;
    assert!(text_li(&mut s, acl).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ul1_20_default_privileges_require_owner_rights_before_writing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut admin = superuser_session(&engine).await?;
    for sql in [
      "CREATE ROLE acl_owner NOLOGIN",
      "CREATE ROLE acl_member NOLOGIN",
      "CREATE ROLE acl_reader NOLOGIN",
      "CREATE ROLE acl_user LOGIN PASSWORD 'pw'",
      "GRANT CONNECT ON DATABASE acme_db TO acl_user",
      "ALTER DEFAULT PRIVILEGES FOR ROLE acl_owner GRANT SELECT ON TABLES TO acl_reader",
    ] {
      exec(&mut admin, sql).await?;
    }
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
    let identity = login(&auth, "acme", "acl_user", "acme_db").await?;
    assert!(!identity.is_superuser && !identity.is_system);
    let org_id = OrgId::new(identity.tenant_id.get());
    let db_id = DatabaseId::new(identity.db_id.get());
    let mut user = EmbedSqlSession::new(Rc::clone(&engine), identity);
    let acl = "SELECT a.privilege_type FROM pg_default_acl, aclexplode(defaclacl) AS a";
    assert_eq!(text_li(&mut admin, acl).await?, ["SELECT"]);
    let revoke =
      "ALTER DEFAULT PRIVILEGES FOR ROLE acl_owner REVOKE SELECT ON TABLES FROM acl_reader";
    for sql in [
      "ALTER DEFAULT PRIVILEGES FOR ROLE acl_owner GRANT INSERT ON TABLES TO acl_reader",
      revoke,
    ] {
      expect_sqlstate(&mut user, sql, "42501").await?;
      assert_eq!(text_li(&mut admin, acl).await?, ["SELECT"], "{sql}");
    }
    // Reload from storage to check the persisted row as well as the resident ACL.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database { org_id, db_id },
      Tso::new(100),
    ));
    assert!(!engine.db_loaded(org_id, db_id));
    assert_eq!(text_li(&mut admin, acl).await?, ["SELECT"]);
    exec(&mut admin, "GRANT acl_owner TO acl_member").await?;
    exec(&mut admin, "GRANT acl_member TO acl_user").await?;
    exec(&mut user, revoke).await?;
    assert!(text_li(&mut admin, acl).await?.is_empty());
    exec(
      &mut user,
      "ALTER DEFAULT PRIVILEGES FOR ROLE acl_user GRANT INSERT ON TABLES TO acl_reader",
    )
    .await?;
    assert_eq!(text_li(&mut admin, acl).await?, ["INSERT"]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ur7_21_session_authorization_diagnostic_preserves_user() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut s = superuser_session(&engine).await?;
    for (sql, code) in [
      ("SET AUTHORIZATION bob", "42601"),
      ("SET LOCAL AUTHORIZATION DEFAULT", "42601"),
      ("SET SESSION AUTHORIZATION", "42601"),
      ("SET SESSION AUTHORIZATION bob", "0A000"),
      ("SET LOCAL SESSION AUTHORIZATION DEFAULT", "0A000"),
      ("SET SESSION SESSION AUTHORIZATION 'bob'", "0A000"),
    ] {
      expect_sqlstate(&mut s, sql, code).await?;
      assert_eq!(
        text_li(&mut s, "SELECT session_user").await?,
        ["alice"],
        "{sql}"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ul1_26_role_membership_rejects_unsupported_admin_before_any_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut admin = superuser_session(&engine).await?;
    for sql in [
      "CREATE ROLE owner_a NOLOGIN",
      "CREATE ROLE member_a INHERIT LOGIN PASSWORD 'pw'",
      "CREATE ROLE member_b NOLOGIN",
      "GRANT CONNECT ON DATABASE acme_db TO member_a",
      r#"CREATE ROLE "noinherit" NOLOGIN"#,
      r#"CREATE ROLE "with" NOLOGIN"#,
      r#"CREATE ROLE "inherit" NOLOGIN"#,
      r#"CREATE ROLE "set" NOLOGIN"#,
      r#"GRANT "noinherit" TO "with""#,
      r#"GRANT "inherit" TO "with", "set""#,
      r#"REVOKE "noinherit" FROM "with""#,
      r#"REVOKE "inherit" FROM "with", "set""#,
    ] {
      exec(&mut admin, sql).await?;
    }
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
    let identity = login(&auth, "acme", "member_a", "acme_db").await?;
    let org_id = OrgId::new(identity.tenant_id.get());
    let mut user = EmbedSqlSession::new(Rc::clone(&engine), identity);
    let roles = engine
      .list_role_li(org_id, TimeoutBudget::empty())
      .await
      .map_err(boxed)?;
    let edges = engine
      .list_role_member_li(org_id, TimeoutBudget::empty())
      .await
      .map_err(boxed)?;
    for sql in [
      "GRANT owner_a TO member_a WITH ADMIN OPTION",
      "GRANT owner_a TO member_a, member_b WITH INHERIT FALSE, ADMIN TRUE",
    ] {
      expect_sqlstate(&mut admin, sql, "0A000").await?;
    }
    for sql in [
      "GRANT owner_a TO member_a, absent",
      "GRANT owner_a, absent TO member_a",
    ] {
      expect_sqlstate(&mut admin, sql, "42704").await?;
    }
    // Read the stored rows after dropping the org snapshot.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org { org_id },
      Tso::new(100),
    ));
    assert!(
      engine
        .list_role_li(org_id, TimeoutBudget::empty())
        .await
        .map_err(boxed)?
        == roles
    );
    assert_eq!(
      engine
        .list_role_member_li(org_id, TimeoutBudget::empty())
        .await
        .map_err(boxed)?,
      edges
    );
    let grant = "ALTER DEFAULT PRIVILEGES FOR ROLE owner_a GRANT SELECT ON TABLES TO member_b";
    expect_sqlstate(&mut user, grant, "42501").await?;
    exec(&mut admin, "GRANT owner_a TO member_a, member_b").await?;
    let granted = engine
      .list_role_member_li(org_id, TimeoutBudget::empty())
      .await
      .map_err(boxed)?;
    assert_eq!(granted.len(), edges.len() + 2);
    expect_sqlstate(
      &mut admin,
      "REVOKE ADMIN OPTION FOR owner_a FROM member_a, member_b",
      "0A000",
    )
    .await?;
    for sql in [
      "REVOKE owner_a FROM member_a, absent",
      "REVOKE owner_a, absent FROM member_a",
    ] {
      expect_sqlstate(&mut admin, sql, "42704").await?;
    }
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org { org_id },
      Tso::new(101),
    ));
    assert_eq!(
      engine
        .list_role_member_li(org_id, TimeoutBudget::empty())
        .await
        .map_err(boxed)?,
      granted
    );
    exec(&mut user, grant).await?;
    exec(&mut admin, "REVOKE owner_a FROM member_a, member_b").await?;
    assert_eq!(
      engine
        .list_role_member_li(org_id, TimeoutBudget::empty())
        .await
        .map_err(boxed)?,
      edges
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
