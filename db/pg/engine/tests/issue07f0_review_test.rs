//! Regression coverage for the issue 07f0 review findings.

mod support;
use std::{error, fmt::Display, rc::Rc, str::from_utf8};

use anydb_base::{EngineKind, Oid, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use anydb_tenant::RoleMember;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

fn boxed(error: impl Display) -> Box<dyn error::Error> {
  error.to_string().into()
}

async fn exec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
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

async fn query(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let mut row_li = Vec::new();
  for item in out {
    if let ExecOutput::RowSet(batch) = item {
      for row in batch.row_li {
        row_li.push(
          row
            .iter()
            .map(|cell| cell.as_ref().map(|raw| raw.to_vec()))
            .collect(),
        );
      }
    }
  }
  Ok(row_li)
}

async fn text_li(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  Ok(
    query(session, sql)
      .await?
      .into_iter()
      .map(|row| {
        row
          .first()
          .and_then(|cell| cell.as_deref())
          .map_or_else(String::new, |raw| {
            from_utf8(raw).unwrap_or_default().to_owned()
          })
      })
      .collect(),
  )
}

async fn row_text_li(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Vec<Vec<String>>, Box<dyn error::Error>> {
  Ok(
    query(session, sql)
      .await?
      .into_iter()
      .map(|row| {
        row
          .into_iter()
          .map(|cell| {
            cell.map_or_else(String::new, |raw| {
              from_utf8(&raw).unwrap_or_default().to_owned()
            })
          })
          .collect()
      })
      .collect(),
  )
}

async fn expect_sqlstate(
  session: &mut EmbedSqlSession<MockTiKvClient>,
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

async fn superuser_session(
  engine: &Rc<EngineCtx<MockTiKvClient>>,
) -> Result<EmbedSqlSession<MockTiKvClient>, Box<dyn error::Error>> {
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await
    .map_err(boxed)?;
  let auth = auth_lookup(tenant, database, role).identity.clone();
  Ok(EmbedSqlSession::new(Rc::clone(engine), auth))
}

async fn portal_tag(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  name: &str,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  session
    .parse(name, sql, &[], TimeoutBudget::empty(), &token)
    .await
    .map_err(diag)?;
  session
    .bind(BindReq {
      portal: name,
      stmt: name,
      param_format_li: &[],
      param_val_li: &[],
      result_format_li: &[],
    })
    .await
    .map_err(diag)?;
  let out = session
    .execute_portal(name, 0, TimeoutBudget::empty(), &token)
    .await
    .map_err(|error| boxed(format!("portal {name} ({sql}): {}", error.message)))?;
  Ok(match out {
    ExecOutput::Command { cmd_tag } => cmd_tag.to_string(),
    ExecOutput::RowSet(batch) => batch.cmd_tag.to_string(),
    other => format!("{other:?}"),
  })
}

#[test]
fn set_config_local_outside_transaction_does_not_leak() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "SET work_mem = '64MB'").await?;
    exec(&mut session, "SELECT set_config('work_mem', '32MB', true)").await?;
    assert_eq!(
      text_li(&mut session, "SELECT current_setting('work_mem', true)").await?,
      vec![String::from("64MB")],
      "set_config(..., true) outside BEGIN must end with the statement"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn session_set_role_supersedes_local_undo() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (tenant, database, alice) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let bob = engine
      .create_role(
        tenant.tenant_id,
        database.db_id,
        "bob",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    engine
      .grant_role_member(
        &RoleMember {
          tenant_id: tenant.tenant_id,
          engine: EngineKind::Pg,
          role_id: bob.role_id,
          member_id: alice.role_id,
          admin_option: false,
          inherit_option: true,
          set_option: true,
        },
        TimeoutBudget::empty(),
      )
      .await?;
    let auth = auth_lookup(tenant, database, alice).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "SET LOCAL ROLE bob").await?;
    exec(&mut session, "SET ROLE alice").await?;
    exec(&mut session, "COMMIT").await?;
    assert_eq!(
      row_text_li(&mut session, "SELECT current_user, session_user").await?,
      vec![vec![String::from("alice"), String::from("alice")]],
      "COMMIT must not restore the superseded SET LOCAL ROLE"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn reset_all_and_discard_all_keep_session_authorization() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "RESET ALL").await?;
    assert_eq!(
      text_li(&mut session, "SELECT session_user").await?,
      vec![String::from("alice")]
    );
    exec(&mut session, "DISCARD ALL").await?;
    assert_eq!(
      text_li(&mut session, "SELECT session_user").await?,
      vec![String::from("alice")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn superuser_set_config_role_skips_membership_check() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (tenant, database, _root) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    engine
      .create_role(
        tenant.tenant_id,
        database.db_id,
        "bob",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let auth = auth_lookup(tenant, database, _root).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec(&mut session, "SELECT set_config('role', 'bob', false)").await?;
    assert_eq!(
      text_li(&mut session, "SELECT current_user").await?,
      vec![String::from("bob")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn database_scoped_role_cannot_raise_own_timeout_ceiling() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (tenant, database, _root) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let bob = engine
      .create_role(
        tenant.tenant_id,
        database.db_id,
        "bob",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let auth = auth_lookup(tenant, database, bob).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    expect_sqlstate(
      &mut session,
      "ALTER ROLE bob SET statement_timeout = '1s'",
      "42501",
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tenant_admin_without_flags_cannot_create_roles_or_databases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (tenant, database, _root) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let admin = engine
      .create_role(
        tenant.tenant_id,
        database.db_id,
        "admin",
        RoleScope::TenantAdmin,
        None,
      )
      .await?;
    let auth = auth_lookup(tenant.clone(), database.clone(), admin.clone())
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    expect_sqlstate(&mut session, "CREATE DATABASE other", "42501").await?;
    expect_sqlstate(&mut session, "CREATE ROLE helper", "42501").await?;
    expect_sqlstate(
      &mut session,
      "ALTER TENANT acme SET (statement_timeout = '1s')",
      "42501",
    )
    .await?;

    let mut flagged = admin;
    flagged.can_create_db = true;
    flagged.can_create_role = true;
    engine
      .alter_role_budget(&flagged, TimeoutBudget::empty())
      .await?;
    let auth = auth_lookup(tenant, database, flagged).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec(&mut session, "CREATE ROLE helper").await?;
    exec(&mut session, "CREATE DATABASE other").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dual_txn_control_portals_keep_the_executing_one() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    assert_eq!(
      portal_tag(&mut session, "open_txn", "BEGIN").await?,
      "BEGIN"
    );
    for index in 0..16 {
      let name = format!("commit_{index}");
      assert_eq!(portal_tag(&mut session, &name, "COMMIT").await?, "COMMIT");
      // Each COMMIT closes the transaction, so reopen it for the next portal.
      assert_eq!(
        portal_tag(&mut session, "open_txn", "BEGIN").await?,
        "BEGIN"
      );
    }
    // The unexecuted COMMIT portals are still open; the ROLLBACK portal that
    // actually runs must survive the transaction end.
    assert_eq!(
      portal_tag(&mut session, "final", "ROLLBACK").await?,
      "ROLLBACK"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn custom_enum_wire_oids_decode_arrays() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "CREATE TYPE mood AS ENUM ('happy', 'sad')").await?;
    let rows = row_text_li(
      &mut session,
      "SELECT oid::text, typarray::text FROM pg_type WHERE typname = 'mood'",
    )
    .await?;
    let array_oid: u32 = rows[0][1].parse()?;
    let abort = AbortSource::new();
    let token = abort.token();
    session
      .parse(
        "enum_arr",
        "SELECT $1::mood[]",
        &[Oid::new(array_oid)],
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;
    let param_val_li = [Some(b"{happy,sad}".as_slice())];
    session
      .bind(BindReq {
        portal: "enum_arr",
        stmt: "enum_arr",
        param_format_li: &[],
        param_val_li: &param_val_li,
        result_format_li: &[],
      })
      .await
      .map_err(diag)?;
    let out = session
      .execute_portal("enum_arr", 0, TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;
    let ExecOutput::RowSet(batch) = out else {
      return Err(String::from("expected a row set").into());
    };
    let value = batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .map(|raw| from_utf8(raw).unwrap_or_default().to_owned())
      .unwrap_or_default();
    assert_eq!(value, "{happy,sad}");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn views_expose_columns_and_check_constraints_have_null_conkey() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(
      &mut session,
      "CREATE VIEW v AS SELECT 1 AS a, 'x'::text AS b",
    )
    .await?;
    assert_eq!(
      row_text_li(
        &mut session,
        "SELECT attname FROM pg_catalog.pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_catalog.pg_class WHERE relname = 'v') \
         ORDER BY attnum",
      )
      .await?,
      vec![vec![String::from("a")], vec![String::from("b")]]
    );
    assert_eq!(
      row_text_li(
        &mut session,
        "SELECT column_name FROM information_schema.columns \
         WHERE table_name = 'v' ORDER BY ordinal_position",
      )
      .await?,
      vec![vec![String::from("a")], vec![String::from("b")]]
    );
    exec(
      &mut session,
      "CREATE TABLE checked (a int, CONSTRAINT checked_pos CHECK (a > 0))",
    )
    .await?;
    assert_eq!(
      text_li(
        &mut session,
        "SELECT conkey IS NULL FROM pg_catalog.pg_constraint WHERE conname = 'checked_pos'",
      )
      .await?,
      vec![String::from("t")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pg_inherits_reports_partition_edges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(
      &mut session,
      "CREATE TABLE parent (id int) PARTITION BY RANGE (id)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE child PARTITION OF parent FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    assert_eq!(
      text_li(&mut session, "SELECT count(*) FROM pg_catalog.pg_inherits").await?,
      vec![String::from("1")]
    );
    assert_eq!(
      row_text_li(
        &mut session,
        "SELECT c.relname, p.relname FROM pg_catalog.pg_inherits i \
         JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid \
         JOIN pg_catalog.pg_class p ON p.oid = i.inhparent",
      )
      .await?,
      vec![vec![String::from("child"), String::from("parent")]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pg_inherits_is_scoped_to_one_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(
      &mut session,
      "CREATE TABLE parent (id int) PARTITION BY RANGE (id)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE child PARTITION OF parent FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    exec(&mut session, "CREATE DATABASE other_db").await?;
    assert_eq!(
      text_li(&mut session, "SELECT count(*) FROM pg_catalog.pg_inherits").await?,
      vec![String::from("1")],
      "a sibling database must not duplicate the partition edge"
    );
    let (tenant, other_db, role) = engine
      .seed("acme", "other_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant, other_db, role).identity.clone();
    let mut other = EmbedSqlSession::new(Rc::clone(&engine), auth);
    assert_eq!(
      text_li(&mut other, "SELECT count(*) FROM pg_catalog.pg_inherits").await?,
      vec![String::from("0")],
      "a partition edge is visible only in the database that owns it"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn routine_argument_evaluation_does_not_leak_output() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(
      &mut session,
      "CREATE FUNCTION scale_arg(x int) RETURNS int LANGUAGE plpgsql \
       AS $$ BEGIN RETURN x * 10; END $$",
    )
    .await?;
    assert_eq!(
      text_li(&mut session, "SELECT scale_arg(1 + 2)").await?,
      vec![String::from("30")],
      "the routine return value must win over the evaluated argument row"
    );
    assert_eq!(exec(&mut session, "CALL scale_arg(1 + 2)").await?, "CALL");
    assert!(
      query(&mut session, "CALL scale_arg(1 + 2)")
        .await?
        .is_empty(),
      "CALL must not emit the argument evaluation as a row set"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn quoted_routine_arguments_are_evaluated_expressions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(
      &mut session,
      "CREATE FUNCTION echo_text(x text) RETURNS text LANGUAGE plpgsql \
       AS $$ BEGIN RETURN x; END $$",
    )
    .await?;
    assert_eq!(
      text_li(&mut session, "SELECT echo_text('a' || 'b')").await?,
      vec![String::from("ab")],
      "a compound quoted expression must be evaluated, not folded as one literal"
    );
    assert_eq!(
      text_li(&mut session, "SELECT echo_text('it''s')").await?,
      vec![String::from("it's")],
      "doubled quotes inside a literal decode to one quote"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_from_without_where_is_a_cross_join() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "CREATE TABLE tgt (a int)").await?;
    exec(&mut session, "CREATE TABLE src (b int)").await?;
    exec(&mut session, "INSERT INTO tgt VALUES (1), (2)").await?;
    exec(&mut session, "INSERT INTO src VALUES (9)").await?;
    exec(&mut session, "UPDATE tgt SET a = 7 FROM src").await?;
    assert_eq!(
      text_li(&mut session, "SELECT count(*) FROM tgt WHERE a = 7").await?,
      vec![String::from("2")],
      "UPDATE ... FROM without WHERE joins every source row"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dollar_quoted_utf8_survives_session_user_rewrite() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    assert_eq!(
      row_text_li(&mut session, "SELECT session_user, $$中文$$ -- tail").await?,
      vec![vec![String::from("alice"), String::from("中文")]],
      "a multi-byte dollar body must not break the session_user rewrite"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
