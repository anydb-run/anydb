//! Idle-dehydration preconditions of the embedded session.

mod support;
use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi, TransactionStatus};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn dehydration_requires_a_stateless_idle_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    sql(
      session
        .execute_simple(
          "CREATE TABLE dehydrate_probe (id int8)",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple("LISTEN probe_channel", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "a session with LISTEN registrations must not be dehydrated"
    );
    sql(
      session
        .execute_simple("UNLISTEN *", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple("BEGIN", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "an open transaction must keep the active session alive"
    );
    sql(
      session
        .execute_simple("ROLLBACK", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(session.can_dehydrate());

    let out = sql(
      session
        .execute_simple(
          "COPY dehydrate_probe FROM STDIN",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    let copy_in = matches!(out.first(), Some(ExecOutput::CopyIn { .. }));
    drop(out);
    assert!(copy_in, "expected an open COPY FROM STDIN stream");
    assert!(
      !session.can_dehydrate(),
      "an open COPY FROM STDIN stream must not be dehydrated"
    );
    sql(session.copy_in_abort().await)?;
    assert!(session.can_dehydrate());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cpu_budget_stops_work_and_allows_a_fresh_statement() -> TestResult {
  use std::num::NonZeroU32;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (tenant, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(tenant, db, role).identity);
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    engine.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
    let err = session
      .execute_simple(
        "SELECT sum(i) FROM generate_series(1, 200000) AS t(i)",
        budget,
        &token,
      )
      .await
      .err()
      .ok_or("expected CPU timeout")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    assert!(session.take_usage(1).sql_cpu_us >= 1000);
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(100).unwrap());
    sql(session.execute_simple("SELECT 1", budget, &token).await)?;

    let heavy = "SELECT sum(i) FROM generate_series(1, 200000) AS t(i)";
    sql(session.execute_simple("BEGIN", budget, &token).await)?;
    sql(session.parse("s", heavy, &[], budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p",
          stmt: "s",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await,
    )?;
    engine.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
    let err = session
      .execute_portal("p", 0, budget, &token)
      .await
      .err()
      .ok_or("expected prepared statement CPU timeout")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(100).unwrap());
    sql(session.execute_simple("ROLLBACK", budget, &token).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    sql(session.execute_simple("SELECT 1", budget, &token).await)?;
    Ok(())
  }))
}

#[test]
fn embedded_usage_collection_and_hosted_limits_are_independent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let session = instance.session()?;
    let login = session.auth();
    let policy = instance.engine().cpu_policy();
    assert!(policy.limit(login.tenant_id, login.role_id).is_none());
    policy.enable();
    assert_eq!(
      policy
        .limit(login.tenant_id, login.role_id)
        .map(|ms| ms.get()),
      Some(10)
    );
    Ok(())
  }))
}

#[test]
fn unavailable_group_policy_rolls_back_open_transaction() -> TestResult {
  use std::time::Duration;

  use anydb_base::cpu::GroupCache;

  MockRuntime::new()?.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("BEGIN").await)?;
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);
    let (cache, queue) = GroupCache::channel(Duration::from_secs(5));
    instance.engine().cpu_policy().attach(cache);
    drop(queue);
    let err = session
      .execute("SELECT 1")
      .await
      .err()
      .ok_or("expected policy outage")?;
    assert!(
      err.message.contains("CPU group policy unavailable"),
      "{err:?}"
    );
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    Ok(())
  }))
}
