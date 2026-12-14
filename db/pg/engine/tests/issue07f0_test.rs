//! Security, extended-protocol recovery, GUC closure and introspection.

mod support;
use std::{error, fmt::Display, rc::Rc, str::from_utf8};

use anydb_base::{EngineKind, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi, TransactionStatus};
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
fn database_scoped_role_is_denied_admin_commands() -> TestResult {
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
    for sql in [
      "CREATE DATABASE other",
      "CREATE ROLE evil SUPERUSER",
      "CREATE ROLE sneaky BYPASSRLS",
      "CREATE TENANT other_tenant",
      "ALTER ROLE alice SUPERUSER",
      "DROP ROLE alice",
    ] {
      expect_sqlstate(&mut session, sql, "42501").await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn extended_protocol_rollback_recovers_from_failed_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    assert_eq!(portal_tag(&mut session, "s1", "BEGIN").await?, "BEGIN");
    assert_eq!(
      session.txn_status(),
      TransactionStatus::InTransaction,
      "BEGIN must open a transaction"
    );
    let abort = AbortSource::new();
    let token = abort.token();
    session
      .parse("s2", "SELECT 1 / 0", &[], TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;
    session
      .bind(BindReq {
        portal: "s2",
        stmt: "s2",
        param_format_li: &[],
        param_val_li: &[],
        result_format_li: &[],
      })
      .await
      .map_err(diag)?;
    let failed = session
      .execute_portal("s2", 0, TimeoutBudget::empty(), &token)
      .await
      .expect_err("division by zero must fail");
    assert_eq!(
      failed.sqlstate, "22012",
      "unexpected failure: {}",
      failed.message
    );
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    assert_eq!(
      portal_tag(&mut session, "s3", "ROLLBACK").await?,
      "ROLLBACK"
    );
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn set_config_persists_after_success_and_rolls_back_local() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "SELECT set_config('work_mem', '64MB', false)").await?;
    assert_eq!(
      text_li(&mut session, "SELECT current_setting('work_mem', true)").await?,
      vec![String::from("64MB")]
    );
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "SELECT set_config('work_mem', '32MB', true)").await?;
    assert_eq!(
      text_li(&mut session, "SELECT current_setting('work_mem', true)").await?,
      vec![String::from("32MB")]
    );
    exec(&mut session, "ROLLBACK").await?;
    assert_eq!(
      text_li(&mut session, "SELECT current_setting('work_mem', true)").await?,
      vec![String::from("64MB")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn set_role_switches_current_user_and_keeps_session_user() -> TestResult {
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
    assert_eq!(
      text_li(
        &mut session,
        "SELECT count(*) FROM pg_catalog.pg_auth_members",
      )
      .await?,
      vec![String::from("1")]
    );
    exec(&mut session, "SET ROLE bob").await?;
    assert_eq!(
      row_text_li(&mut session, "SELECT current_user, session_user").await?,
      vec![vec![String::from("bob"), String::from("alice")]]
    );
    exec(&mut session, "RESET ROLE").await?;
    assert_eq!(
      row_text_li(&mut session, "SELECT current_user, session_user").await?,
      vec![vec![String::from("alice"), String::from("alice")]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn prepared_statement_count_is_bounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    let abort = AbortSource::new();
    let token = abort.token();
    for index in 0..1024 {
      let name = format!("s{index}");
      session
        .parse(&name, "SELECT 1", &[], TimeoutBudget::empty(), &token)
        .await
        .map_err(diag)?;
    }
    let error = session
      .parse("s1024", "SELECT 1", &[], TimeoutBudget::empty(), &token)
      .await
      .expect_err("the 1025th prepared statement must be rejected");
    assert_eq!(error.sqlstate, "54000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn catalog_introspection_reflects_new_definitions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(
      &mut session,
      "CREATE TABLE t (id int8 PRIMARY KEY DEFAULT 1, tag text DEFAULT 'active', \
       ts timestamptz DEFAULT now())",
    )
    .await?;
    assert_eq!(
      text_li(
        &mut session,
        "SELECT count(*) FROM pg_catalog.pg_namespace WHERE oid IN (11, 13207)",
      )
      .await?,
      vec![String::from("2")]
    );
    assert_eq!(
      text_li(
        &mut session,
        "SELECT d.adbin FROM pg_catalog.pg_attrdef d \
         JOIN pg_catalog.pg_class c ON c.oid = d.adrelid \
         WHERE c.relname = 't' ORDER BY d.adnum",
      )
      .await?,
      vec![
        String::from("1"),
        String::from("'active'"),
        String::from("now()"),
      ]
    );
    assert_eq!(
      text_li(
        &mut session,
        "SELECT conkey FROM pg_catalog.pg_constraint WHERE conname = 't_pkey'",
      )
      .await?,
      vec![String::from("{1}")]
    );
    assert_eq!(
      text_li(
        &mut session,
        "SELECT has_table_privilege('alice', 't', 'SELECT')",
      )
      .await?,
      vec![String::from("t")]
    );
    assert_eq!(
      text_li(
        &mut session,
        "SELECT has_table_privilege('alice', 'missing_table', 'SELECT')",
      )
      .await?,
      vec![String::from("f")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
