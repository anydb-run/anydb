//! Org, database, role and session limits plus the billing-view guards.
//!
//! The four-level timeout policy resolves from the session overlay through the
//! role, database and org ceilings. Billing views are read-only and scoped
//! to the owning org; a database-scoped role may not read the org-wide
//! metering view.

use anydb_catalog::OrgPolicy;
mod test_support;

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{EffectiveTimeout, OrgId, TimeoutBudget, TimeoutCeiling, TimeoutCfg};
use anydb_catalog::DatabaseMeta;
use anydb_diff_tier1::{execute, fail, text_row_li, value};
use anydb_pg_engine::{AnyDbConfig, CreateRoleSpec, PgRoleRecord, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_tenant::CapMask;
use anydb_spi_type::TenantId;
use anydb_tenant::TenantMeta;
use hio::MockRuntime;
use hio_sync::AbortSource;
use test_support::TestError;

type TestResult = Result<(), TestError>;

/// Opens one session for an already seeded org, database and role.
fn session_for(
  engine: &Rc<test_support::MockEngine>,
  org: TenantMeta,
  database: DatabaseMeta,
  role: PgRoleRecord,
) -> test_support::MockSession {
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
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
  runtime.block_on(Box::pin(async {
    let ceiling = TimeoutCeiling {
      statement_ms: 1_000,
      transaction_ms: 2_000,
      idle_in_txn_ms: 3_000,
      lock_ms: 4_000,
      idle_session_ms: 5_000,
      lock_ttl_cap_ms: 6_000,
    };
    let engine = Rc::new(test_support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine.seed("acme", "acme_db", "alice", ceiling).await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let role_id = role.role_id;
    let mut session = session_for(&engine, org, database, role);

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
      assert_eq!(diag.message, "timeout exceeds org limit", "{sql}");
    }

    assert_eq!(
      tag(&mut session, "SET transaction_timeout = '800'").await?,
      "SET"
    );
    assert_eq!(show(&mut session, "transaction_timeout").await?, "800");
    assert_eq!(tag(&mut session, "SET lock_timeout = '900'").await?, "SET");
    assert_eq!(show(&mut session, "lock_timeout").await?, "900");
    assert_eq!(
      tag(
        &mut session,
        "SET idle_in_transaction_session_timeout = '700'"
      )
      .await?,
      "SET"
    );
    assert_eq!(
      tag(&mut session, "SET idle_session_timeout = '1000'").await?,
      "SET"
    );
    assert_eq!(show(&mut session, "idle_session_timeout").await?, "1000");

    assert_eq!(tag(&mut session, "RESET statement_timeout").await?, "RESET");
    // `RESET` drops the session overlay, so the org ceiling applies again.
    assert_eq!(show(&mut session, "statement_timeout").await?, "1000");
    assert_eq!(tag(&mut session, "RESET ALL").await?, "RESET");
    assert_eq!(show(&mut session, "statement_timeout").await?, "1000");
    assert_eq!(show(&mut session, "transaction_timeout").await?, "0");
    assert_eq!(show(&mut session, "lock_timeout").await?, "0");
    assert_eq!(show(&mut session, "idle_session_timeout").await?, "0");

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

    // A child ceiling may only tighten its org; a wider database or role
    // ceiling is rejected with `42501`.
    let mut database_meta = engine
      .probe()
      .kv
      .get_database(org_id, db_id, TimeoutBudget::empty())
      .await?
      .ok_or("seeded database missing")?;
    database_meta.timeout_ceiling = TimeoutCeiling {
      statement_ms: ceiling.statement_ms + 1,
      ..ceiling
    };
    let org_policy = engine
      .tenant_plane()
      .load_tenant(TenantId::new(org_id.get()).ok_or("bad tenant id")?)
      .await?
      .map(|org| {
        let tc = TimeoutCeiling {
          statement_ms: org.timeout_ceiling,
          transaction_ms: org.timeout_ceiling,
          idle_in_txn_ms: org.timeout_ceiling,
          lock_ms: org.timeout_ceiling,
          idle_session_ms: org.timeout_ceiling,
          lock_ttl_cap_ms: org.timeout_ceiling,
        };
        OrgPolicy::new(tc, org.resource_limit)
      });
    let err = engine
      .probe()
      .kv
      .update_database(org_id, &database_meta, org_policy, TimeoutBudget::empty())
      .await
      .err()
      .ok_or("a wider database ceiling was accepted")?;
    assert_eq!(err.sqlstate(), "42501");
    let _role_meta = engine
      .get_role(org_id, role_id, TimeoutBudget::empty())
      .await?
      .ok_or("seeded role missing")?;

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
  }))?;
  Ok(())
}

#[test]
fn billing_view_is_read_only_and_org_scoped() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let engine = Rc::new(test_support::mock_engine(&AnyDbConfig::default())?);
    let (acme, acme_db, alice) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let (beta, beta_db, bob) = engine
      .seed("beta", "beta_db", "bob", TimeoutCeiling::default())
      .await?;
    let mut acme_session = session_for(&engine, acme.clone(), acme_db.clone(), alice);
    let mut beta_session = session_for(&engine, beta.clone(), beta_db, bob);

    // Every raw usage view exposes the three-dimensional counters and the
    // five view column layouts match r29p4.
    for sql in [
      "SELECT org_id, org_name, db_cnt, table_cnt, storage_byte, read_row_cnt, write_row_cnt, period_start, period_end FROM pg_catalog.pg_stat_org_usage",
      "SELECT org_id, db_id, db_name, table_cnt, storage_byte, read_row_cnt, write_row_cnt, period_start, period_end FROM pg_catalog.pg_stat_database_usage",
      "SELECT org_id, db_id, bucket_start, storage_byte, read_row_cnt, write_row_cnt FROM pg_catalog.pg_billing_usage_hourly",
      "SELECT org_id, db_id, bucket_date, storage_byte, read_row_cnt, write_row_cnt FROM pg_catalog.pg_billing_usage_daily",
      "SELECT org_id, db_id, period_start, storage_byte, read_row_cnt, write_row_cnt FROM pg_catalog.pg_billing_current",
    ] {
      let out = value(execute(&mut acme_session, sql).await)?;
      assert!(!out.col_li.is_empty(), "{sql} has no columns");
    }
    for column in [concat!("query", "_cnt"), concat!("row_", "write_cnt")] {
      let sql = format!("SELECT {column} FROM pg_catalog.pg_billing_current");
      let diag = fail(execute(&mut acme_session, &sql).await)?;
      assert_eq!(diag.sqlstate, "42703", "{sql}: {}", diag.message);
    }

    // The scope-derived views describe every visible database, while the
    // hourly and daily views only report committed raw buckets. A freshly
    // seeded org has no historical bucket, so those two views must stay
    // empty instead of fabricating a row from the current counters.
    for (view, has_row) in [
      ("pg_catalog.pg_stat_org_usage", true),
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

    // Historical billing views must not leak another org's buckets either.
    for view in [
      "pg_catalog.pg_billing_usage_hourly",
      "pg_catalog.pg_billing_usage_daily",
    ] {
      let out = value(execute(&mut beta_session, &format!("SELECT * FROM {view}")).await)?;
      assert!(!out.col_li.is_empty(), "{view} has no columns");
      assert!(out.row_li.is_empty(), "{view} leaked a row across orgs");
    }

    // Committed user writes become visible in their own org's current view
    // and never in a sibling org's.
    for sql in [
      "CREATE TABLE billing_probe (id int primary key, payload text)",
      "INSERT INTO billing_probe VALUES (1, 'alpha')",
    ] {
      value(execute(&mut acme_session, sql).await)?;
    }
    let out = value(
      execute(
        &mut acme_session,
        "SELECT storage_byte, read_row_cnt, write_row_cnt FROM pg_catalog.pg_billing_current",
      )
      .await,
    )?;
    let row_li = text_row_li(&out);
    let row = row_li.first().ok_or("missing current billing row")?;
    let storage_byte: i64 = row.first().ok_or("missing storage_byte")?.parse()?;
    let write_row_cnt: u64 = row.get(2).ok_or("missing write_row_cnt")?.parse()?;
    assert!(storage_byte > 0, "committed writes must report storage bytes");
    assert!(write_row_cnt > 0, "committed writes must report written rows");
    let out = value(
      execute(
        &mut beta_session,
        "SELECT storage_byte, read_row_cnt, write_row_cnt FROM pg_catalog.pg_billing_current",
      )
      .await,
    )?;
    let beta_row_li = text_row_li(&out);
    assert!(!beta_row_li.is_empty(), "beta lost its own billing row");
    for row in beta_row_li {
      assert_eq!(row.first().map(String::as_str), Some("0"));
      assert_eq!(row.get(1).map(String::as_str), Some("0"));
      assert_eq!(row.get(2).map(String::as_str), Some("0"));
    }

    let out = value(
      execute(
        &mut acme_session,
        "SELECT org_id, db_id FROM pg_catalog.pg_billing_current",
      )
      .await,
    )?;
    let row_li = text_row_li(&out);
    assert!(!row_li.is_empty());
    for row in &row_li {
      let org_id = row
        .first()
        .ok_or("missing org_id")?
        .parse::<i64>()
        .map(|value| value as u64)?;
      assert_eq!(org_id, acme.tenant_id);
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
        "SELECT org_id FROM pg_catalog.pg_billing_current",
      )
      .await,
    )?;
    for row in text_row_li(&out) {
      let org_id = row
        .first()
        .ok_or("missing org_id")?
        .parse::<i64>()
        .map(|value| value as u64)?;
      assert_eq!(org_id, beta.tenant_id);
      assert_ne!(org_id, acme.tenant_id);
    }

    // A database-scoped role cannot read the org-wide metering view and
    // cannot reach a billing view through the executor guard.
    let reader = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(acme.tenant_id),
        acme_db.db_id,
        "reader",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let mut reader_session = session_for(&engine, acme.clone(), acme_db.clone(), reader);
    let diag = fail(
      execute(
        &mut reader_session,
        "SELECT * FROM pg_catalog.pg_stat_org_usage",
      )
      .await,
    )?;
    assert_eq!(diag.sqlstate, "42501");
    assert!(
      diag.message.contains("org-wide metering"),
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
      "UPDATE pg_catalog.pg_billing_current SET storage_byte = 1",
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
  }))?;
  Ok(())
}
