//! Tenant, database, role and session limits plus the billing-view guards.
//!
//! The four-level timeout policy resolves from the session overlay through the
//! role, database and tenant ceilings. Billing views are read-only and scoped
//! to the owning tenant; a database-scoped role may not read the tenant-wide
//! metering view.

use anydb_base::EngineKind;
use anydb_catalog::TenantPolicy;
mod test_support;

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::{AnyDbConfig, auth::auth_lookup};
use anydb_base::{
  EffectiveTimeout, RoleScope, TimeoutBudget, TimeoutCeiling, TimeoutCfg, UsageSlice,
};
use anydb_catalog::DatabaseMeta;
use anydb_diff_tier1::{execute, fail, text_row_li, value};
use anydb_pg_proto::SqlSessionSpi;
use anydb_tenant::{TenantMeta, TenantRole};
use hio::{MockRuntime, sync::AbortSource};
use test_support::TestError;

type TestResult = Result<(), TestError>;

/// Opens one session for an already seeded tenant, database and role.
fn session_for(
  engine: &Rc<test_support::MockEngine>,
  tenant: TenantMeta,
  database: DatabaseMeta,
  role: TenantRole,
) -> test_support::MockSession {
  let auth = auth_lookup(tenant, database, role).identity.clone();
  test_support::MockSession::new(Rc::clone(engine), auth)
}

/// Reads one `SHOW` value.
async fn show(session: &mut test_support::MockSession, key: &str) -> Result<String, TestError> {
  let out = value(execute(session, &format!("SHOW {key}")).await)?;
  let row = text_row_li(&out);
  row
    .first()
    .and_then(|row| row.first())
    .cloned()
    .ok_or_else(|| "SHOW returned no value".into())
}

/// Runs one statement and returns its completion tag.
async fn tag(session: &mut test_support::MockSession, sql: &str) -> Result<String, TestError> {
  Ok(value(execute(session, sql).await)?.tag)
}

#[test]
fn timeout_ceiling_enforces_42501_and_reset_inheritance() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let ceiling = TimeoutCeiling {
      statement_ms: 1_000,
      transaction_ms: 2_000,
      idle_in_txn_ms: 3_000,
      lock_ms: 4_000,
      idle_session_ms: 5_000,
      lock_ttl_cap_ms: 6_000,
    };
    let engine = Rc::new(test_support::mock_engine(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine.seed("acme", "acme_db", "alice", ceiling).await?;
    let tenant_id = tenant.tenant_id;
    let db_id = database.db_id;
    let role_id = role.role_id;
    let mut session = session_for(&engine, tenant, database, role);

    assert_eq!(show(&mut session, "statement_timeout").await?, "1000");
    assert_eq!(
      tag(&mut session, "SET statement_timeout = '500'").await?,
      "SET"
    );
    assert_eq!(show(&mut session, "statement_timeout").await?, "500");

    for sql in [
      "SET statement_timeout = '5000'",
      "SET statement_timeout = '0'",
      "SET transaction_timeout = '2500'",
      "SET lock_timeout = '4500'",
      "SET idle_in_transaction_session_timeout = '3500'",
      "SET idle_session_timeout = '5500'",
    ] {
      let diag = fail(execute(&mut session, sql).await)?;
      assert_eq!(diag.sqlstate, "42501", "{sql}");
      assert_eq!(diag.message, "timeout exceeds tenant limit", "{sql}");
    }

    assert_eq!(
      tag(&mut session, "SET transaction_timeout = '1500'").await?,
      "SET"
    );
    assert_eq!(show(&mut session, "transaction_timeout").await?, "1500");
    assert_eq!(tag(&mut session, "SET lock_timeout = '4000'").await?, "SET");
    assert_eq!(show(&mut session, "lock_timeout").await?, "4000");
    assert_eq!(
      tag(
        &mut session,
        "SET idle_in_transaction_session_timeout = '3000'"
      )
      .await?,
      "SET"
    );
    assert_eq!(
      tag(&mut session, "SET idle_session_timeout = '5000'").await?,
      "SET"
    );
    assert_eq!(show(&mut session, "idle_session_timeout").await?, "5000");

    assert_eq!(tag(&mut session, "RESET statement_timeout").await?, "RESET");
    // `RESET` drops the session overlay, so the tenant ceiling applies again.
    assert_eq!(show(&mut session, "statement_timeout").await?, "1000");
    assert_eq!(tag(&mut session, "RESET ALL").await?, "RESET");
    assert_eq!(show(&mut session, "transaction_timeout").await?, "2000");
    assert_eq!(show(&mut session, "lock_timeout").await?, "4000");
    assert_eq!(show(&mut session, "idle_session_timeout").await?, "5000");

    // Each runtime deadline terminates the statement with the documented
    // PostgreSQL SQLSTATE and message.
    let past = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .unwrap_or_else(Instant::now);
    for (budget, code, message) in [
      (
        TimeoutBudget::new(Some(past), None, None),
        "57014",
        "canceling statement due to statement timeout",
      ),
      (
        TimeoutBudget::new(None, Some(past), None),
        "25P04",
        "terminating connection due to transaction timeout",
      ),
      (
        TimeoutBudget::new(None, None, Some(past)),
        "55P03",
        "canceling statement due to lock timeout",
      ),
    ] {
      let abort = AbortSource::new();
      let diag = match session
        .execute_simple("SELECT 1", budget, &abort.token())
        .await
      {
        Ok(_) => return Err(format!("{code}: the statement must hit its deadline").into()),
        Err(diag) => diag,
      };
      assert_eq!(diag.sqlstate, code);
      assert_eq!(diag.message, message);
    }

    // A child ceiling may only tighten its tenant; a wider database or role
    // ceiling is rejected with `42501`.
    let mut database_meta = engine
      .probe()
      .kv
      .get_database(tenant_id, db_id, TimeoutBudget::empty())
      .await?
      .ok_or("seeded database missing")?;
    database_meta.timeout_ceiling = TimeoutCeiling {
      statement_ms: ceiling.statement_ms + 1,
      ..ceiling
    };
    let tenant_policy = engine
      .tenant_store()
      .map_err(|err| err.to_string())?
      .get_tenant(tenant_id, TimeoutBudget::empty())
      .await?
      .map(|tenant| TenantPolicy::new(tenant.timeout_ceiling, tenant.max_conn));
    let err = engine
      .probe()
      .kv
      .update_database(
        tenant_id,
        &database_meta,
        tenant_policy,
        TimeoutBudget::empty(),
      )
      .await
      .err()
      .ok_or("a wider database ceiling was accepted")?;
    assert_eq!(err.sqlstate(), "42501");
    let tenant_store = engine.tenant_store().map_err(|err| err.to_string())?;
    let mut role_meta = tenant_store
      .get_role(tenant_id, EngineKind::Pg, role_id, TimeoutBudget::empty())
      .await?
      .ok_or("seeded role missing")?;
    role_meta.timeout_ceiling.lock_ms = ceiling.lock_ms + 1;
    let err = tenant_store
      .alter_role(&role_meta, TimeoutBudget::empty())
      .await
      .err()
      .ok_or("a wider role ceiling was accepted")?;
    assert_eq!(err.sqlstate(), "42501");

    let resolved = EffectiveTimeout::resolve(
      TimeoutCfg {
        statement_ms: 250,
        ..TimeoutCfg::default()
      },
      ceiling,
      TimeoutCeiling::default(),
      TimeoutCeiling::default(),
    );
    assert_eq!(resolved.statement_ms, 250);
    assert_eq!(resolved.transaction_ms, 2_000);
    assert_eq!(resolved.idle_in_txn_ms, 3_000);
    assert_eq!(resolved.lock_ms, 4_000);
    assert_eq!(resolved.idle_session_ms, 5_000);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn billing_view_is_read_only_and_tenant_scoped() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let engine = Rc::new(test_support::mock_engine(&AnyDbConfig::default())?);
    let (acme, acme_db, alice) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let (beta, beta_db, bob) = engine
      .seed("beta", "beta_db", "bob", TimeoutCeiling::default())
      .await?;
    let alice_role_id = alice.role_id;
    let mut acme_session = session_for(&engine, acme.clone(), acme_db.clone(), alice);
    let mut beta_session = session_for(&engine, beta.clone(), beta_db, bob);

    // The scope-derived views describe every visible database, while the
    // hourly and daily views only report committed rollup buckets. A freshly
    // seeded tenant has no historical bucket, so those two views must stay
    // empty instead of fabricating a row from the current counters.
    for (view, has_row) in [
      ("pg_catalog.pg_stat_tenant_usage", true),
      ("pg_catalog.pg_stat_database_usage", true),
      ("pg_catalog.pg_billing_current", true),
      ("pg_catalog.pg_billing_usage_hourly", false),
      ("pg_catalog.pg_billing_usage_daily", false),
    ] {
      let out = value(execute(&mut acme_session, &format!("SELECT * FROM {view}")).await)?;
      assert!(!out.col_li.is_empty(), "{view} has no columns");
      assert_eq!(
        !out.row_li.is_empty(),
        has_row,
        "{view} reported {} billing row(s)",
        out.row_li.len()
      );
    }

    // Historical billing views must not leak another tenant's buckets either.
    for view in [
      "pg_catalog.pg_billing_usage_hourly",
      "pg_catalog.pg_billing_usage_daily",
    ] {
      let out = value(execute(&mut beta_session, &format!("SELECT * FROM {view}")).await)?;
      assert!(!out.col_li.is_empty(), "{view} has no columns");
      assert!(out.row_li.is_empty(), "{view} leaked a row across tenants");
    }

    // A committed usage slice becomes visible in its own tenant's current view
    // and never in a sibling tenant's.
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      0,
      acme.tenant_id,
      acme_db.db_id,
      alice_role_id,
    );
    slice.read_op_cnt = 11;
    slice.write_op_cnt = 7;
    engine.record_usage_compaction(slice);
    let out = value(
      execute(
        &mut acme_session,
        "SELECT query_cnt, row_write_cnt FROM pg_catalog.pg_billing_current",
      )
      .await,
    )?;
    let row_li = text_row_li(&out);
    let row = row_li.first().ok_or("missing current billing row")?;
    assert_eq!(row.first().map(String::as_str), Some("18"));
    assert_eq!(row.get(1).map(String::as_str), Some("7"));
    let out = value(
      execute(
        &mut beta_session,
        "SELECT query_cnt FROM pg_catalog.pg_billing_current",
      )
      .await,
    )?;
    let beta_row_li = text_row_li(&out);
    assert!(!beta_row_li.is_empty(), "beta lost its own billing row");
    for row in beta_row_li {
      assert_eq!(
        row.first().map(String::as_str),
        Some("0"),
        "a sibling tenant saw the committed slice"
      );
    }

    let out = value(
      execute(
        &mut acme_session,
        "SELECT tenant_id, db_id FROM pg_catalog.pg_billing_current",
      )
      .await,
    )?;
    let row_li = text_row_li(&out);
    assert!(!row_li.is_empty());
    for row in &row_li {
      let tenant_id = row
        .first()
        .ok_or("missing tenant_id")?
        .parse::<i64>()
        .map(|value| value as u64)?;
      assert_eq!(tenant_id, acme.tenant_id.get());
      let db_id = row
        .get(1)
        .ok_or("missing db_id")?
        .parse::<i64>()
        .map(|value| value as u64)?;
      assert_eq!(db_id, acme_db.db_id.get());
    }

    let out = value(
      execute(
        &mut beta_session,
        "SELECT tenant_id FROM pg_catalog.pg_billing_current",
      )
      .await,
    )?;
    for row in text_row_li(&out) {
      let tenant_id = row
        .first()
        .ok_or("missing tenant_id")?
        .parse::<i64>()
        .map(|value| value as u64)?;
      assert_eq!(tenant_id, beta.tenant_id.get());
      assert_ne!(tenant_id, acme.tenant_id.get());
    }

    // A database-scoped role cannot read the tenant-wide metering view and
    // cannot reach a billing view through the executor guard.
    let reader = engine
      .create_role(
        acme.tenant_id,
        acme_db.db_id,
        "reader",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let mut reader_session = session_for(&engine, acme.clone(), acme_db.clone(), reader);
    let diag = fail(
      execute(
        &mut reader_session,
        "SELECT * FROM pg_catalog.pg_stat_tenant_usage",
      )
      .await,
    )?;
    assert_eq!(diag.sqlstate, "42501");
    assert!(
      diag.message.contains("tenant-wide metering"),
      "{}",
      diag.message
    );
    let diag = fail(execute(&mut reader_session, "SELECT * FROM pg_billing_current").await)?;
    assert_eq!(diag.sqlstate, "42501");
    assert_eq!(
      diag.message,
      "billing views require the billing reader privilege"
    );

    for sql in [
      "INSERT INTO pg_catalog.pg_billing_current SELECT * FROM pg_catalog.pg_billing_current",
      "UPDATE pg_catalog.pg_billing_current SET storage_bytes = 1",
      "DELETE FROM pg_catalog.pg_billing_current",
    ] {
      let diag = fail(execute(&mut acme_session, sql).await)?;
      assert_eq!(diag.sqlstate, "42501", "{sql}");
      assert!(
        diag.message.contains("read-only"),
        "{sql}: {}",
        diag.message
      );
    }

    Ok::<(), TestError>(())
  })?;
  Ok(())
}
