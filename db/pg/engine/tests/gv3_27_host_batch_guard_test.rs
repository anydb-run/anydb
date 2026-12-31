//! GV3_27 regression tests: host batches reject `cron.*` and `anydb.mail_*`
//! independent-commit write functions resolved through search_path,
//! schema-qualified and database-qualified names.

use std::{error, rc::Rc};

use anydb_base::{OidMap, PgDiag, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, BindParam, SessionHandle, auth::try_auth_lookup};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::SqlType;
use hio::MockRuntime;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag_err(err: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", err.message, err.sqlstate).into()
}

async fn reject_in_batch(
  engine: &Rc<support::MockEngine>,
  identity: &SessionIdentity,
  setup_li: &[&str],
  sql: &str,
) -> TestResult {
  let mut sess = SessionHandle::new(Rc::clone(engine), identity.clone(), false);
  for setup in setup_li {
    sess.execute(setup).await.map_err(diag_err)?;
  }
  sess.execute("BEGIN").await.map_err(diag_err)?;
  sess.set_host_batch(true);
  let err = match sess.execute(sql).await {
    Ok(_) => return Err(format!("statement must be rejected: {sql}").into()),
    Err(diag) => diag,
  };
  assert_eq!(
    err.sqlstate, "25001",
    "unexpected error for {sql}: {}",
    err.message
  );
  Ok(())
}

async fn reject_prepared_in_batch(
  engine: &Rc<support::MockEngine>,
  identity: &SessionIdentity,
  prepare_sql: &str,
  execute_sql: &str,
) -> TestResult {
  let mut sess = SessionHandle::new(Rc::clone(engine), identity.clone(), false);
  sess.execute(prepare_sql).await.map_err(diag_err)?;
  sess.execute("BEGIN").await.map_err(diag_err)?;
  sess.set_host_batch(true);
  let err = match sess.execute(execute_sql).await {
    Ok(_) => return Err(format!("statement must be rejected: {execute_sql}").into()),
    Err(diag) => diag,
  };
  assert_eq!(
    err.sqlstate, "25001",
    "unexpected error for {execute_sql}: {}",
    err.message
  );
  Ok(())
}

async fn reject_params_in_batch(
  engine: &Rc<support::MockEngine>,
  identity: &SessionIdentity,
  sql: &str,
  param_li: &[BindParam<'_>],
) -> TestResult {
  let mut sess = SessionHandle::new(Rc::clone(engine), identity.clone(), false);
  sess.execute("BEGIN").await.map_err(diag_err)?;
  sess.set_host_batch(true);
  let err = match sess.execute_params(sql, param_li).await {
    Ok(_) => return Err(format!("statement must be rejected: {sql}").into()),
    Err(diag) => diag,
  };
  assert_eq!(
    err.sqlstate, "25001",
    "unexpected error for {sql}: {}",
    err.message
  );
  Ok(())
}

#[test]
fn gv3_27_host_batch_rejects_mail_write_functions() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "gv3_27_mail_org",
        "gv3_27_mail_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let identity = try_auth_lookup(org, db, role)
      .map_err(|err| format!("{err:?}"))?
      .identity;
    for sql in [
      "SELECT anydb.mail_enable()",
      "SELECT anydb.mail_domain_bind('gv3_27.example')",
      "SELECT anydb.mail_account_set('gv3_27.example', 'alice', 'secret', true, true, true)",
      "WITH j AS (SELECT anydb.mail_enable() AS done) SELECT done FROM j",
      "SELECT (SELECT anydb.mail_enable())",
    ] {
      reject_in_batch(&engine, &identity, &[], sql).await?;
    }
    reject_in_batch(
      &engine,
      &identity,
      &["SET search_path = anydb"],
      "SELECT mail_enable()",
    )
    .await?;
    reject_in_batch(
      &engine,
      &identity,
      &[],
      "SELECT gv3_27_mail_db.anydb.mail_enable()",
    )
    .await?;
    reject_prepared_in_batch(
      &engine,
      &identity,
      "PREPARE gv3_27_mail_prep AS SELECT anydb.mail_enable()",
      "EXECUTE gv3_27_mail_prep",
    )
    .await?;
    reject_params_in_batch(
      &engine,
      &identity,
      "SELECT anydb.mail_domain_bind($1)",
      &[BindParam {
        oid: OidMap::oid(SqlType::Text),
        binary: false,
        val: Some(b"gv3_27.example"),
      }],
    )
    .await?;

    let mut sess = SessionHandle::new(Rc::clone(&engine), identity.clone(), false);
    sess.execute("BEGIN").await.map_err(diag_err)?;
    sess.set_host_batch(true);
    for sql in [
      "SELECT 1",
      "SELECT current_database()",
      "SELECT current_user",
      "SELECT session_user",
      "SELECT current_role",
      "SELECT current_catalog",
      "SELECT format('%s', 1)",
      "SELECT format_type(1, -1)",
      "SELECT hashtext('gv3_27')",
    ] {
      sess.execute(sql).await.map_err(diag_err)?;
    }
    Ok(())
  }))
}

#[cfg(feature = "cron")]
#[test]
fn gv3_27_host_batch_rejects_cron_write_functions() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "gv3_27_cron_org",
        "gv3_27_cron_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let identity = try_auth_lookup(org, db, role)
      .map_err(|err| format!("{err:?}"))?
      .identity;
    for sql in [
      "SELECT cron.schedule('gv3_27_job', '* * * * *', 'SELECT 1')",
      "SELECT cron.schedule_in_database('gv3_27_job', '* * * * *', 'SELECT 1', 'gv3_27_cron_db')",
      "SELECT cron.unschedule('gv3_27_job')",
      "SELECT cron.alter_job(1)",
      "WITH j AS (SELECT cron.schedule('gv3_27_job', '* * * * *', 'SELECT 1') AS job) SELECT job FROM j",
      "SELECT (SELECT cron.schedule('gv3_27_job', '* * * * *', 'SELECT 1'))",
    ] {
      reject_in_batch(&engine, &identity, &[], sql).await?;
    }
    reject_in_batch(
      &engine,
      &identity,
      &["SET search_path = cron"],
      "SELECT schedule('gv3_27_job', '* * * * *', 'SELECT 1')",
    )
    .await?;
    reject_in_batch(
      &engine,
      &identity,
      &["SET search_path = cron"],
      "SELECT unschedule('gv3_27_job')",
    )
    .await?;
    reject_in_batch(
      &engine,
      &identity,
      &[],
      "SELECT gv3_27_cron_db.cron.schedule('gv3_27_job', '* * * * *', 'SELECT 1')",
    )
    .await?;
    reject_params_in_batch(
      &engine,
      &identity,
      "SELECT cron.schedule('gv3_27_job', $1, 'SELECT 1')",
      &[BindParam {
        oid: OidMap::oid(SqlType::Text),
        binary: false,
        val: Some(b"* * * * *"),
      }],
    )
    .await?;
    Ok(())
  }))
}

#[test]
fn gv3_27_host_batch_rejects_volatile_system_functions() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "gv3_27_sys_org",
        "gv3_27_sys_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let identity = try_auth_lookup(org, db, role)
      .map_err(|err| format!("{err:?}"))?
      .identity;
    for sql in [
      "SELECT 1 + nextval('gv3_27_missing_seq')",
      "SELECT setval('gv3_27_missing_seq', 1)",
      "SELECT pg_cancel_backend(0)",
      "SELECT pg_terminate_backend(0)",
    ] {
      reject_in_batch(&engine, &identity, &[], sql).await?;
    }
    Ok(())
  }))
}
