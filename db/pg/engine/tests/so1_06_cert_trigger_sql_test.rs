//! Integration and contract regression tests for `SO1_06` Slice 1:
//! 1. Non-root `anydb.invoke('/<worker>/<sub_path>')` namespace isolation and `TriggerCtx` bounds.
//! 2. `anydb.trigger_rule` SQL policy binding for `sys/cert/<domain_norm>` and tenant isolation.
//! 3. `proto/cert/sql/40_trigger.sql` event contract and trigger separation regression.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, QueryOutcome, auth::try_auth_lookup};
use anydb_pg_parser::parse;
use anydb_rel_sys::{
  OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope, TRIGGER_ERROR_SCHEMA, TriggerErrorRecord,
  TriggerRuleRecord,
};
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
};
use anydb_spi_tenant::{DEFAULT_MAX_DEPTH, HARD_MAX_DEPTH, TriggerCtx};
use anydb_spi_type::{DatabaseId, RowScratch, SchemaId, TenantId};
use hio::MockRuntime;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};
use support::{MockEngine, MockSession};

type TestResult = Result<(), Box<dyn error::Error>>;

const CERT_TRIGGER_SQL: &str = include_str!("../../../../proto/cert/sql/40_trigger.sql");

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

async fn scan_outbox(
  engine: &MockEngine,
  origin: TenantId,
) -> Result<Vec<(OutboxEntry, OutboxEnvelope)>, Box<dyn error::Error>> {
  let txn = engine
    .rel_catalog()
    .begin(
      origin,
      DatabaseId::new(0),
      SchemaId::new(0),
      OUTBOX_SCHEMA.table_id,
    )
    .await?;
  let range = RowRange::all_in_shard(ShardKey::from_u64(origin.get()), 64);
  let mut cursor = txn.scan(OUTBOX_SCHEMA.table_id, &range).await?;
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  let mut scratch = RowScratch::new();
  while cursor.next_batch(&mut batch, 64).await? > 0 {
    for raw in batch.iter() {
      let entry: OutboxEntry = decode_static_row_at(
        OUTBOX_SCHEMA.table_id,
        raw.shard,
        raw.handle,
        raw.val,
        &mut scratch,
      )?;
      let env = entry.decode_envelope()?;
      out.push((entry, env));
    }
  }
  Ok(out)
}

async fn scan_trigger_errors(
  engine: &MockEngine,
  origin: TenantId,
) -> Result<Vec<TriggerErrorRecord>, Box<dyn error::Error>> {
  let txn = engine
    .rel_catalog()
    .begin(
      origin,
      DatabaseId::new(0),
      SchemaId::new(0),
      TRIGGER_ERROR_SCHEMA.table_id,
    )
    .await?;
  let range = RowRange::all_in_shard(ShardKey::from_u64(origin.get()), 64);
  let mut cursor = txn.scan(TRIGGER_ERROR_SCHEMA.table_id, &range).await?;
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  let mut scratch = RowScratch::new();
  while cursor.next_batch(&mut batch, 64).await? > 0 {
    for raw in batch.iter() {
      let rec: TriggerErrorRecord = decode_static_row_at(
        TRIGGER_ERROR_SCHEMA.table_id,
        raw.shard,
        raw.handle,
        raw.val,
        &mut scratch,
      )?;
      out.push(rec);
    }
  }
  Ok(out)
}

fn trigger_rule_record(
  rule_id: u64,
  tenant_id: u64,
  source_prefix: &str,
  target_path: &str,
  max_depth: u8,
  is_alert_rule: bool,
) -> TriggerRuleRecord {
  TriggerRuleRecord {
    rule_id,
    tenant_id,
    scope: 0,
    engine_mask: 1,
    source_prefix: source_prefix.to_owned(),
    event_mask: 0,
    target_path: target_path.to_owned(),
    max_depth,
    timeout_ms: 5000,
    max_attempts: 3,
    base_backoff_ms: 1000,
    enabled: true,
    created_ms: 100,
    is_alert_rule,
  }
}

async fn seed_trigger_rule(
  engine: &MockEngine,
  tenant_id: TenantId,
  record: &TriggerRuleRecord,
) -> TestResult {
  let mut txn = engine
    .rel_catalog()
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      TriggerRuleRecord::TABLE,
    )
    .await?;
  TriggerRuleRecord::put(&mut txn, record).await?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn so1_06_non_root_invoke_namespace_and_trigger_ctx() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (mut root_sess, root_tid) = open_session(&engine, "root", "root_db", "root_admin").await?;
    assert!(root_tid.is_root());

    let (mut tenant_sess, tid_a) = open_session(&engine, "cert_org_a", "app_a", "alice").await?;
    assert!(!tid_a.is_root());

    exec(
      &mut tenant_sess,
      "CREATE TABLE cert_events (id INT PRIMARY KEY, domain TEXT)",
    )
    .await?;

    // Same-tenant worker paths are accepted.
    exec(
      &mut tenant_sess,
      "CREATE TRIGGER t_cdn_deploy AFTER INSERT ON cert_events FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/my-cdn/deploy')",
    )
    .await?;
    exec(
      &mut tenant_sess,
      "CREATE TRIGGER t_ops_dispatch AFTER INSERT ON cert_events FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/cert/dispatch')",
    )
    .await?;
    exec(
      &mut tenant_sess,
      "CREATE TRIGGER t_cert_scan AFTER INSERT ON cert_events FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/cert/scan')",
    )
    .await?;

    // Cross-tenant and reserved prefixes must be rejected for non-root tenants.
    for (idx, bad_path) in [
      "/sys/cert/example.com",
      "/sys/tenant",
      "/system/hook",
      "/root/cert/scan",
      "/admin/hook",
      "/platform/hook",
      "/anydb/hook",
      "/worker/1/cert/scan",
      "/workers/2/fn",
      "/tenant/1/deploy",
      "/tenants/99/deploy",
      "/org/1/deploy",
      "/orgs/2/deploy",
      "/1/my-cdn/deploy",
      "/99/deploy",
      "/t/1/deploy",
      "/t_1/deploy",
      "/tenant-1/deploy",
    ]
    .iter()
    .enumerate()
    {
      let sql = format!(
        "CREATE TRIGGER t_bad_ns_{idx} AFTER INSERT ON cert_events FOR EACH ROW EXECUTE FUNCTION anydb.invoke('{bad_path}')"
      );
      let err = try_exec(&mut tenant_sess, &sql)
        .await
        .expect_err("cross-tenant or reserved path must be rejected");
      assert_eq!(err.sqlstate, "42501", "{bad_path}: {}", err.message);
    }

    // Malformed or smuggled paths must be rejected with 42P17.
    for (idx, bad_syntax) in [
      "//my-cdn/deploy",
      "/my-cdn//deploy",
      "/my-cdn/deploy/",
      "/my-cdn/deploy?tenant=1",
      "/my-cdn/deploy#frag",
      "/my-cdn/deploy@v1",
      "/my cdn/deploy",
    ]
    .iter()
    .enumerate()
    {
      let sql = format!(
        "CREATE TRIGGER t_bad_syn_{idx} AFTER INSERT ON cert_events FOR EACH ROW EXECUTE FUNCTION anydb.invoke('{bad_syntax}')"
      );
      let err = try_exec(&mut tenant_sess, &sql)
        .await
        .expect_err("malformed path must be rejected");
      assert_eq!(err.sqlstate, "42P17", "{bad_syntax}: {}", err.message);
    }

    // Root tenant keeps access to system paths while rejecting malformed syntax.
    exec(
      &mut root_sess,
      "CREATE TABLE sys_cert_tbl (id INT PRIMARY KEY, domain TEXT)",
    )
    .await?;
    exec(
      &mut root_sess,
      "CREATE TRIGGER t_root_scan AFTER INSERT ON sys_cert_tbl FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/cert/scan')",
    )
    .await?;
    exec(
      &mut root_sess,
      "CREATE TRIGGER t_root_sys AFTER INSERT ON sys_cert_tbl FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/sys/cert/dispatch')",
    )
    .await?;
    let root_bad = try_exec(
      &mut root_sess,
      "CREATE TRIGGER t_root_bad AFTER INSERT ON sys_cert_tbl FOR EACH ROW EXECUTE FUNCTION anydb.invoke('//bad')",
    )
    .await
    .expect_err("malformed path must fail even on root");
    assert_eq!(root_bad.sqlstate, "42P17");

    // TriggerCtx depth invariants: DEFAULT_MAX_DEPTH = 4, HARD_MAX_DEPTH = 8.
    assert_eq!(DEFAULT_MAX_DEPTH, 4);
    assert_eq!(HARD_MAX_DEPTH, 8);
    let at_limit = TriggerCtx::new(42)
      .next(DEFAULT_MAX_DEPTH)
      .and_then(|c| c.next(DEFAULT_MAX_DEPTH))
      .and_then(|c| c.next(DEFAULT_MAX_DEPTH))
      .and_then(|c| c.next(DEFAULT_MAX_DEPTH));
    assert!(at_limit.is_some());
    assert!(at_limit.and_then(|c| c.next(DEFAULT_MAX_DEPTH)).is_none());
    assert!(
      TriggerCtx {
        trace_id: 42,
        hop_depth: HARD_MAX_DEPTH,
      }
      .next(u8::MAX)
      .is_none()
    );

    // TriggerCtx depth bounds: hop 3 -> 4 succeeds (DEFAULT_MAX_DEPTH = 4).
    tenant_sess.set_trigger_ctx(TriggerCtx {
      trace_id: 77,
      hop_depth: DEFAULT_MAX_DEPTH - 1,
    });
    exec(
      &mut tenant_sess,
      "INSERT INTO cert_events VALUES (1, 'ok.example.com')",
    )
    .await?;
    let staged = scan_outbox(&engine, tid_a).await?;
    assert_eq!(staged.len(), 3);
    for (entry, env) in &staged {
      assert_eq!(env.runner_tenant_id, tid_a.get());
      assert_eq!(entry.hop_depth, DEFAULT_MAX_DEPTH);
      assert_eq!(env.max_depth, DEFAULT_MAX_DEPTH);
      assert!(!env.is_alert_rule);
    }

    // Hop at DEFAULT_MAX_DEPTH trips the loop breaker and writes LOOP_DEPTH_EXCEEDED.
    tenant_sess.set_trigger_ctx(TriggerCtx {
      trace_id: 77,
      hop_depth: DEFAULT_MAX_DEPTH,
    });
    exec(
      &mut tenant_sess,
      "INSERT INTO cert_events VALUES (2, 'loop.example.com')",
    )
    .await?;
    assert_eq!(scan_outbox(&engine, tid_a).await?.len(), 3);
    let errs = scan_trigger_errors(&engine, tid_a).await?;
    assert_eq!(errs.len(), 3);
    for rec in &errs {
      assert_eq!(rec.tenant_id, tid_a.get());
      assert_eq!(rec.event_id, 77);
      assert_eq!(rec.hop_depth, DEFAULT_MAX_DEPTH);
      assert_eq!(rec.message, "LOOP_DEPTH_EXCEEDED");
    }
    Ok(())
  }))
}

#[test]
fn so1_06_trigger_rule_cert_prefix_and_limits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (mut sess_a, tid_a) = open_session(&engine, "rule_org_a", "db_a", "alice").await?;
    let (_sess_b, tid_b) = open_session(&engine, "rule_org_b", "db_b", "bob").await?;

    // Valid same-tenant rules live in the internal catalog and stream via SQL.
    seed_trigger_rule(
      &engine,
      tid_a,
      &trigger_rule_record(
        101,
        tid_a.get(),
        "sys/cert/example.com#cert.renewed",
        "my-cdn/deploy",
        DEFAULT_MAX_DEPTH,
        false,
      ),
    )
    .await?;
    seed_trigger_rule(
      &engine,
      tid_a,
      &trigger_rule_record(
        102,
        tid_a.get(),
        "sys/cert/example.com#cert.failed",
        "my-cdn/alert",
        HARD_MAX_DEPTH,
        true,
      ),
    )
    .await?;

    // Control SQL validates max_depth and target_path before reaching the bridge.
    let over_depth = try_exec(
      &mut sess_a,
      "SELECT anydb.trigger_rule_set(
         103, 0, 1, 'sys/cert/example.com#cert.issued', 0, 'my-cdn/deploy',
         9, 5000, 3, 1000, true, false
       )",
    )
    .await
    .expect_err("max_depth above HARD_MAX_DEPTH must fail");
    assert_eq!(over_depth.sqlstate, "22023");

    let bad_target = try_exec(
      &mut sess_a,
      "SELECT anydb.trigger_rule_set(
         104, 0, 1, 'sys/cert/example.com#cert.expiring', 0, 'bad path',
         4, 5000, 3, 1000, true, false
       )",
    )
    .await
    .expect_err("invalid target_path must fail");
    assert_eq!(bad_target.sqlstate, "22023");

    // Valid control SQL reaches the bridge slot; this test mounts no bridge.
    let unmounted = try_exec(
      &mut sess_a,
      "SELECT anydb.trigger_rule_set(
         103, 0, 1, 'sys/cert/example.com#cert.issued', 0, 'my-cdn/deploy',
         4, 5000, 3, 1000, true, false
       )",
    )
    .await
    .expect_err("unmounted trigger bridge must fail");
    assert_eq!(unmounted.sqlstate, "0A000");

    // Direct SQL writes to the control-plane-only table are rejected with 42501.
    for sql in [
      format!(
        "INSERT INTO anydb.trigger_rule \
         (rule_id, tenant_id, scope, engine_mask, source_prefix, event_mask, target_path, max_depth, timeout_ms, max_attempts, base_backoff_ms, enabled, created_ms, is_alert_rule) \
         VALUES (105, {}, 0, 1, 'sys/cert/example.com#cert.issued', 0, 'my-cdn/deploy', 4, 5000, 3, 1000, true, 100, false)",
        tid_b.get()
      ),
      String::from("UPDATE anydb.trigger_rule SET target_path = 'my-cdn/rollout' WHERE rule_id = 101"),
      String::from("DELETE FROM anydb.trigger_rule WHERE rule_id = 101"),
    ] {
      let err = try_exec(&mut sess_a, &sql)
        .await
        .expect_err("direct trigger_rule DML must be rejected");
      assert_eq!(err.sqlstate, "42501");
    }

    let rows = exec(
      &mut sess_a,
      "SELECT rule_id, source_prefix, target_path, max_depth, is_alert_rule \
       FROM anydb.trigger_rule ORDER BY rule_id",
    )
    .await?;
    assert_eq!(rows.row_li.len(), 2);
    assert_eq!(cell(&rows, 0, 0), "101");
    assert_eq!(cell(&rows, 0, 1), "sys/cert/example.com#cert.renewed");
    assert_eq!(cell(&rows, 0, 2), "my-cdn/deploy");
    assert_eq!(cell(&rows, 0, 3), "4");
    assert_eq!(cell(&rows, 0, 4), "f");
    assert_eq!(cell(&rows, 1, 0), "102");
    assert_eq!(cell(&rows, 1, 3), "8");
    assert_eq!(cell(&rows, 1, 4), "t");
    Ok(())
  }))
}

#[test]
fn so1_06_40_trigger_sql_contract_regression() -> TestResult {
  // 1. 40_trigger.sql must parse cleanly under anydb_pg_parser.
  let parsed = parse(CERT_TRIGGER_SQL).map_err(|err| format!("parse 40_trigger.sql: {err:?}"))?;
  assert!(
    parsed.stmt_li.len() >= 8,
    "expected 7 triggers + cert.event_contract(), got {}",
    parsed.stmt_li.len()
  );

  // 2. Verify wakeup triggers stay scoped and do not watch private-key-only updates.
  assert!(CERT_TRIGGER_SQL.contains("anydb.invoke('/cert/scan')"));
  assert!(CERT_TRIGGER_SQL.contains("anydb.invoke('/cert/push')"));
  assert!(CERT_TRIGGER_SQL.contains("anydb.invoke('/cert/alert')"));
  assert!(CERT_TRIGGER_SQL.contains("AFTER INSERT OR UPDATE OF crt,update_ts ON cert.cert"));
  assert!(!CERT_TRIGGER_SQL.contains(
    "UPDATE OF crt,key,update_ts ON cert.cert\nFOR EACH ROW EXECUTE FUNCTION anydb.invoke"
  ));

  // 3. Verify tenant-subscribable event contract function compiles and returns secret-free rows.
  let fn_sql = CERT_TRIGGER_SQL
    .split("CREATE OR REPLACE FUNCTION cert.event_contract()")
    .nth(1)
    .ok_or("missing cert.event_contract() definition")?;
  let full_fn_sql = format!("CREATE OR REPLACE FUNCTION cert.event_contract(){fn_sql}");

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (mut sess, _) = open_session(&engine, "contract_org", "contract_db", "owner").await?;
    exec(&mut sess, "CREATE SCHEMA IF NOT EXISTS cert").await?;
    exec(&mut sess, &full_fn_sql).await?;

    let rows = exec(
      &mut sess,
      "SELECT source_prefix, event_kind, payload_fields, includes_private_key \
       FROM cert.event_contract()",
    )
    .await?;
    assert_eq!(rows.row_li.len(), 4);
    let expected = [
      "cert.issued",
      "cert.renewed",
      "cert.expiring",
      "cert.failed",
    ];
    for (idx, kind) in expected.iter().enumerate() {
      assert_eq!(cell(&rows, idx, 0), "sys/cert/<domain_norm>");
      assert_eq!(cell(&rows, idx, 1), *kind);
      let fields = cell(&rows, idx, 2);
      assert_eq!(
        fields,
        "tenant_id,domain,cert_version,fingerprint_sha256,not_after_ms,event_kind"
      );
      assert!(!fields.contains("key_pem"));
      assert!(!fields.contains("private_key"));
      assert_eq!(cell(&rows, idx, 3), "f");
    }
    Ok(())
  }))
}
