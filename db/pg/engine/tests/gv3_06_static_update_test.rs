//! `GV3_06` regressions for direct SQL `UPDATE` on control-plane-only static
//! tables: every direct mutation is rejected with 42501 and rows stay intact.

use std::{error, rc::Rc};

use anydb_base::{PgDiag, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, QueryOutcome, auth::try_auth_lookup};
use anydb_rel_sys::TriggerRuleRecord;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use hio::MockRuntime;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};
use support::{MockEngine, MockSession};

type TestResult = Result<(), Box<dyn error::Error>>;

const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
const SQLSTATE_DATATYPE_MISMATCH: &str = "42804";

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn open_session(
  engine: &Rc<MockEngine>,
  org_name: &str,
  db_name: &str,
  role_name: &str,
) -> Result<(MockSession, TenantId), Box<dyn error::Error>> {
  let (org, db, role) = engine
    .seed(org_name, db_name, role_name, TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)?.identity;
  let tid = TenantId::new(auth.tenant_id.get()).ok_or("non-zero tenant id")?;
  Ok((MockSession::new(Rc::clone(engine), auth), tid))
}

/// Runs `sql` and requires it to fail, returning the rejection diagnostic.
async fn reject(
  session: &mut MockSession,
  sql: &str,
) -> Result<Box<PgDiag>, Box<dyn error::Error>> {
  match try_exec(session, sql).await {
    Ok(_) => Err(format!("statement must be rejected: {sql}").into()),
    Err(diag) => Ok(diag),
  }
}

fn rule_row(rule_id: u64, tenant_id: u64, target_path: &str) -> TriggerRuleRecord {
  TriggerRuleRecord {
    rule_id,
    tenant_id,
    scope: 0,
    engine_mask: 1,
    source_prefix: String::from("sys/cert/example.com#cert.renewed"),
    event_mask: 0,
    target_path: target_path.to_owned(),
    max_depth: 4,
    timeout_ms: 5000,
    max_attempts: 3,
    base_backoff_ms: 1000,
    enabled: true,
    created_ms: 100,
    is_alert_rule: false,
  }
}

async fn seed_rule(
  engine: &Rc<MockEngine>,
  tenant_id: u64,
  rule_id: u64,
  target_path: &str,
) -> Result<(), Box<dyn error::Error>> {
  let tid = TenantId::new(tenant_id).ok_or("non-zero tenant")?;
  let mut txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      TriggerRuleRecord::TABLE,
    )
    .await?;
  TriggerRuleRecord::put(&mut txn, &rule_row(rule_id, tenant_id, target_path)).await?;
  txn.commit().await?;
  Ok(())
}

/// Asserts that rejected UPDATE statements leave exactly one intact row behind.
async fn assert_only_original_row(
  session: &mut MockSession,
  tenant_id: u64,
  target_path: &str,
) -> TestResult {
  let rows = exec(
    session,
    "SELECT rule_id, tenant_id, target_path FROM anydb.trigger_rule ORDER BY rule_id",
  )
  .await?;
  assert_eq!(rows.row_li.len(), 1, "rejected UPDATE must not add rows");
  assert_eq!(cell(&rows, 0, 0), "101");
  assert_eq!(cell(&rows, 0, 1), tenant_id.to_string());
  assert_eq!(cell(&rows, 0, 2), target_path);
  Ok(())
}

#[test]
fn gv3_06_static_update_rejects_all_direct_mutations() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (mut sess_a, tid_a) = open_session(&engine, "gv306_org_a", "gv306_db_a", "alice").await?;
    let (_sess_b, tid_b) = open_session(&engine, "gv306_org_b", "gv306_db_b", "bob").await?;

    seed_rule(&engine, tid_a.get(), 101, "my-cdn/deploy").await?;

    for (label, sql, expected_sqlstate) in [
      (
        "in-place UPDATE",
        String::from(
          "UPDATE anydb.trigger_rule SET target_path = 'my-cdn/rollout' WHERE rule_id = 101",
        ),
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
      ),
      (
        "primary key UPDATE",
        String::from("UPDATE anydb.trigger_rule SET rule_id = 901 WHERE rule_id = 101"),
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
      ),
      (
        "cross-tenant tenant_id UPDATE",
        format!(
          "UPDATE anydb.trigger_rule SET tenant_id = {} WHERE rule_id = 101",
          tid_b.get()
        ),
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
      ),
      (
        "negative tenant_id UPDATE",
        String::from("UPDATE anydb.trigger_rule SET tenant_id = -1 WHERE rule_id = 101"),
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
      ),
      (
        "type-mismatch tenant_id UPDATE",
        String::from("UPDATE anydb.trigger_rule SET tenant_id = true WHERE rule_id = 101"),
        SQLSTATE_DATATYPE_MISMATCH,
      ),
      (
        "DELETE",
        String::from("DELETE FROM anydb.trigger_rule WHERE rule_id = 101"),
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
      ),
      (
        "INSERT",
        format!(
          "INSERT INTO anydb.trigger_rule \
           (rule_id, tenant_id, scope, engine_mask, source_prefix, event_mask, target_path, \
            max_depth, timeout_ms, max_attempts, base_backoff_ms, enabled, created_ms, \
            is_alert_rule) \
           VALUES (102, {}, 0, 1, 'sys/cert/example.com#cert.renewed', 0, 'my-cdn/deploy', \
            4, 5000, 3, 1000, true, 100, false)",
          tid_a.get()
        ),
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
      ),
    ] {
      let err = reject(&mut sess_a, &sql).await?;
      assert_eq!(
        err.sqlstate, expected_sqlstate,
        "{label} unexpected error: {}",
        err.message
      );
      assert_only_original_row(&mut sess_a, tid_a.get(), "my-cdn/deploy").await?;
    }
    Ok(())
  }))
}
