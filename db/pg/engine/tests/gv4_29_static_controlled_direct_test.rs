//! `GV4_29` regressions for control-plane-only static tables: every direct
//! DML mutation returns 42501 while read-only SELECT and COPY TO STDOUT work.

use std::{error, rc::Rc, time::Instant};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup, own_output,
};
use anydb_pg_proto::{CopyOutStep, ExecOutput, SqlSessionSpi};
use anydb_rel_sys::{GrantRow, ResourceRow};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

use support::{MockEngine, MockSession};

async fn try_exec<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  query: &str,
) -> Result<QueryOutcome, Box<PgDiag>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session.execute_simple(query, budget, &token).await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

type TestResult = Result<(), Box<dyn error::Error>>;

const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";

async fn open_session(
  engine: &Rc<MockEngine>,
  org: &str,
  db: &str,
  role: &str,
) -> Result<(MockSession, u64), Box<dyn error::Error>> {
  let (org, db, role) = engine
    .seed(org, db, role, TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)?.identity;
  let tid = auth.tenant_id.get();
  Ok((MockSession::new(Rc::clone(engine), auth), tid))
}

fn resource_row(resource_id: u64, tenant_id: u64, name: &str) -> ResourceRow {
  ResourceRow {
    resource_id,
    tenant_id,
    namespace: "s3".into(),
    engine_id: 4,
    name: name.into(),
    incarnation: 1,
    state: 0,
    tier: 0,
    config: Vec::new(),
    created_ms: 1,
    retired_ms: None,
    home_region: 0,
    jurisdiction_tag: 0,
    jurisdiction_custom: 0,
    default_kek_id: 0,
  }
}

async fn seed_resource(
  engine: &Rc<MockEngine>,
  tenant_id: u64,
  resource_id: u64,
  name: &str,
) -> Result<(), Box<dyn error::Error>> {
  let tid = TenantId::new(tenant_id).ok_or("non-zero tenant")?;
  let mut txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      ResourceRow::TABLE,
    )
    .await?;
  ResourceRow::put(&mut txn, &resource_row(resource_id, tenant_id, name)).await?;
  txn.commit().await?;
  Ok(())
}

async fn seed_grant(
  engine: &Rc<MockEngine>,
  tenant_id: u64,
  grant_id: u64,
  resource_id: u64,
) -> Result<(), Box<dyn error::Error>> {
  let tid = TenantId::new(tenant_id).ok_or("non-zero tenant")?;
  let mut txn = engine
    .rel_catalog()
    .begin(tid, DatabaseId::new(0), SchemaId::new(0), GrantRow::TABLE)
    .await?;
  GrantRow::put(
    &mut txn,
    &GrantRow {
      grant_id,
      tenant_id,
      resource_id: Some(resource_id),
      principal_id: 4,
      cap_mask: 1,
      grantor_id: None,
      created_ms: 1,
      expires_ms: None,
    },
  )
  .await?;
  txn.commit().await?;
  Ok(())
}

async fn reject_sqlstate(
  session: &mut MockSession,
  sql: &str,
  expected: &str,
) -> Result<(), Box<dyn error::Error>> {
  match try_exec(session, sql).await {
    Ok(_) => Err(format!("statement must be rejected: {sql}").into()),
    Err(diag) => {
      if diag.sqlstate != expected {
        return Err(
          format!(
            "expected SQLSTATE {expected}, got {}: {}",
            diag.sqlstate, diag.message
          )
          .into(),
        );
      }
      Ok(())
    }
  }
}

async fn copy_out_text(
  session: &mut MockSession,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new();
  let token = abort.token();
  let out = session
    .execute_simple(sql, budget, &token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  match out.as_slice() {
    [ExecOutput::CopyOut(start)] if !start.binary => {}
    _ => return Err("text COPY TO output expected".into()),
  }
  drop(out);
  let mut frames = Vec::new();
  loop {
    match session
      .next_copy_out(budget, &token)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?
    {
      CopyOutStep::Chunk(chunk) => frames.push(String::from_utf8_lossy(&chunk).into_owned()),
      CopyOutStep::Done(tag) => {
        assert!(tag.starts_with("COPY "), "unexpected COPY tag: {tag}");
        break;
      }
    }
  }
  Ok(frames)
}

#[test]
fn gv4_29_static_control_plane_boundaries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (mut sess_a, tid_a) = open_session(&engine, "gv429_org_a", "gv429_db_a", "alice").await?;
    let (_sess_b, tid_b) = open_session(&engine, "gv429_org_b", "gv429_db_b", "bob").await?;

    seed_resource(&engine, tid_a, 7002, "own-bucket").await?;
    seed_resource(&engine, tid_b, 7001, "other-bucket").await?;
    seed_grant(&engine, tid_a, 9106, 7002).await?;

    for (label, sql) in [
      (
        "resource INSERT",
        format!(
          "INSERT INTO anydb.resource \
           (resource_id, tenant_id, namespace, engine_id, name, incarnation, state, tier, config, \
            created_ms, retired_ms, home_region, jurisdiction_tag, jurisdiction_custom, \
            default_kek_id) \
           VALUES (9101, {tid_a}, 's3', 4, 'forged', 1, 0, 0, '\\x'::bytea, 1, NULL, 0, 0, 0, 0)"
        ),
      ),
      (
        "resource UPDATE",
        format!("UPDATE anydb.resource SET name = 'forged' WHERE tenant_id = {tid_a}"),
      ),
      (
        "resource DELETE",
        format!("DELETE FROM anydb.resource WHERE tenant_id = {tid_a}"),
      ),
      (
        "cron_job INSERT",
        format!(
          "INSERT INTO anydb.cron_job \
           (job_id, tenant_id, name, expr, tz_offset_sec, action, enabled, next_fire_sec, \
            owner_epoch, lease_until_ms, created_ms, updated_ms, engine_kind, username, \
            db_name, command) \
           VALUES (9102, {tid_a}, 'forged', '* * * * *', 0, '\\x00'::bytea, true, 1, 1, 0, \
            1, 1, 1, 'alice', 'gv429_db_a', 'SELECT 1')"
        ),
      ),
      (
        "db_user INSERT",
        format!(
          "INSERT INTO anydb.db_user \
           (db_user_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
           VALUES (9103, {tid_a}, 'forged_system', 3, false, false, 1, 1)"
        ),
      ),
      (
        "db_user UPDATE",
        format!("UPDATE anydb.db_user SET frozen = true WHERE tenant_id = {tid_a}"),
      ),
      (
        "grant INSERT",
        format!(
          "INSERT INTO anydb.grant \
           (grant_id, tenant_id, resource_id, db_user_id, cap_mask, grantor_id, created_ms, \
            expires_ms) \
           VALUES (9104, {tid_a}, 999999, 1, 1, NULL, 1, NULL)"
        ),
      ),
      (
        "grant UPDATE",
        String::from("UPDATE anydb.grant SET resource_id = 999998 WHERE grant_id = 9106"),
      ),
      (
        "grant DELETE",
        format!("DELETE FROM anydb.grant WHERE tenant_id = {tid_a}"),
      ),
    ] {
      reject_sqlstate(&mut sess_a, &sql, SQLSTATE_INSUFFICIENT_PRIVILEGE)
        .await
        .map_err(|err| format!("{label}: {err}"))?;
    }

    let rows = exec_select(
      &mut sess_a,
      "SELECT resource_id, name FROM anydb.resource ORDER BY resource_id",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("7002"));
    assert_eq!(rows[0][1].as_deref(), Some("own-bucket"));

    let grants = exec_select(
      &mut sess_a,
      "SELECT grant_id, resource_id FROM anydb.grant WHERE grant_id = 9106 ORDER BY grant_id",
    )
    .await?;
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0][0].as_deref(), Some("9106"));
    assert_eq!(grants[0][1].as_deref(), Some("7002"));

    let frames = copy_out_text(
      &mut sess_a,
      "COPY (SELECT resource_id, name FROM anydb.resource WHERE resource_id = 7002) TO STDOUT",
    )
    .await?;
    let copied = frames.concat();
    assert!(
      copied.contains("7002"),
      "missing resource id in COPY: {copied}"
    );
    assert!(
      copied.contains("own-bucket"),
      "missing resource name in COPY: {copied}"
    );
    Ok(())
  }))
}

async fn exec_select(
  session: &mut MockSession,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  match out.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => Ok(
      batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|cell| cell.map(|raw| String::from_utf8_lossy(raw).into_owned()))
            .collect()
        })
        .collect(),
    ),
    _ => Ok(Vec::new()),
  }
}
