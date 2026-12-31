//! Regression tests for `GV3_29`: `anydb.mail_forward_dest` only point-reads
//! `mail_outbox` rows referenced by verified destinations, and `mail_scan/`
//! never swallows row decode errors.

use std::{
  error,
  fs::{read_dir, read_to_string},
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, decode_kv_key};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{
  TEST_MAIL_TABLE_LI, TestForwardDestRow, TestOutboxRow, TestRouteRuleRow, seed_mock_tenant_row,
};
use probe_store::{ProbeMetric, ProbeStore};
use simple::exec;
use support::TestPlane;

type TestResult = Result<(), Box<dyn error::Error>>;
type ProbeEngine = EngineCtx<ProbeStore, TestPlane>;
type ProbeEngineSetup = Result<(Rc<ProbeEngine>, Rc<ProbeMetric>), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn setup_engine() -> ProbeEngineSetup {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let plane = Rc::new(TestPlane::new());
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    client, keyspace, plane, &cfg,
  )?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok((engine, metric))
}

fn table_scan_budget(metric: &ProbeMetric, table_id: i64) -> u64 {
  let limits = metric.scan_limit_li.borrow();
  let starts = metric.scan_start_li.borrow();
  limits
    .iter()
    .zip(starts.iter())
    .filter(|(_, start)| {
      matches!(
        decode_kv_key(start),
        Ok(Some(d)) if d.table().get() as i64 == table_id
      )
    })
    .map(|(&limit, _)| u64::from(limit))
    .sum()
}

#[test]
fn forward_destinations_point_reads_only_referenced_outbox_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_engine()?;

    let (org, db, admin) = engine
      .seed("gv329_org", "gv329_db", "admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;

    let total_rows: u64 = 100_000;
    let batch_size: u64 = 1_000;
    for batch_start in (1..=total_rows).step_by(batch_size as usize) {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestOutboxRow::TABLE,
        )
        .await?;
      let batch_end = (batch_start + batch_size - 1).min(total_rows);
      for id in batch_start..=batch_end {
        TestOutboxRow::put(
          &mut txn,
          &TestOutboxRow {
            outbox_id: id,
            tenant_id: tid.get(),
            shard_bucket: 0,
            domain_id: 1,
            account_id: Some(1),
            message_id: id,
            envelope_from: String::from("sender@gv329.test"),
            rcpt_domain: String::from("remote.test"),
            rcpt_to_raw: b"rcpt@remote.test".to_vec(),
            raw_blob_raw: b"body".to_vec(),
            state: (id % 7) as u8,
            attempt_cnt: 0,
            next_attempt_ms: base_ms + id,
            lease_owner_host_id: 0,
            lease_until_ms: 0,
            fence_token: 0,
            last_host_id: None,
            last_src_v4_raw: None,
            last_src_v6_raw: None,
            last_mx_host: String::new(),
            last_smtp_code: None,
            last_err_code: 0,
            trace_id: id,
            hop_depth: 0,
            created_ms: base_ms,
            updated_ms: base_ms,
          },
        )
        .await?;
      }
      txn.commit().await?;
    }

    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestForwardDestRow::TABLE,
        )
        .await?;
      for idx in 1..=5u64 {
        TestForwardDestRow::put(
          &mut txn,
          &TestForwardDestRow {
            tenant_id: tid.get(),
            dest_norm: format!("dest{idx}@remote.test"),
            dest_id: 100 + idx,
            verify_token_hash: Vec::new(),
            verify_state: 1,
            token_expires_ms: base_ms,
            verify_outbox_id: idx,
            resend_window_start_ms: 0,
            resend_cnt: 0,
            last_sent_ms: 0,
            verified_ms: base_ms,
            verified_ip: String::from("127.0.0.1"),
            revoked_reason: 0,
            optout_cooldown_until_ms: 0,
            admin_bypass: false,
            created_ms: base_ms,
            updated_ms: base_ms,
          },
        )
        .await?;
      }
      txn.commit().await?;
    }

    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestRouteRuleRow::TABLE,
        )
        .await?;
      for (rule_id, priority, target, enabled) in [
        (1u64, 0u32, "<DEST1@remote.test>", true),
        (2, 1, " dest1@remote.test ", true),
        (3, 2, "dest2@remote.test", false),
      ] {
        TestRouteRuleRow::put(
          &mut txn,
          &TestRouteRuleRow {
            domain_id: 1,
            priority,
            rule_id,
            tenant_id: tid.get(),
            match_kind: 0,
            match_pattern: String::from("user"),
            action: 1,
            action_target: String::from(target),
            stop_on_match: false,
            enabled,
          },
        )
        .await?;
      }
      txn.commit().await?;
    }

    let auth =
      try_auth_lookup(org, db, admin).map_err(|err| format!("auth lookup failed: {err}"))?;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth.identity);
    // Warm auth and catalog caches before measuring the outbox read budget.
    let _ = exec(&mut sess, "SELECT count(*) FROM anydb.mail_domain").await?;
    metric.reset();

    let out = exec(
      &mut sess,
      "SELECT dest_norm, verify_delivery_status, referenced_rule_cnt FROM anydb.mail_forward_dest",
    )
    .await?;
    assert_eq!(out.row_li.len(), 5);
    assert_eq!(cell(&out, 0, 0), "dest1@remote.test");
    assert_eq!(cell(&out, 0, 1), "1");
    assert_eq!(cell(&out, 0, 2), "2");
    assert_eq!(cell(&out, 1, 0), "dest2@remote.test");
    assert_eq!(cell(&out, 1, 1), "2");
    assert_eq!(cell(&out, 1, 2), "0");

    let outbox_id = sys_table_id::MAIL_OUTBOX.get() as i64;
    let outbox_budget = table_scan_budget(&metric, outbox_id);
    assert!(
      outbox_budget <= 5,
      "expected <= 5 outbox rows read across 5 forward destinations, got {outbox_budget}"
    );
    Ok(())
  }))
}

#[test]
fn mail_scan_sources_have_no_if_let_ok() -> TestResult {
  let needle = concat!("if let ", "Ok");
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/static_rel/mail_scan");
  let mut pending: Vec<PathBuf> = vec![root];
  let mut checked = 0usize;
  while let Some(path) = pending.pop() {
    if path.is_dir() {
      for entry in read_dir(&path)? {
        pending.push(entry?.path());
      }
      continue;
    }
    if path.extension().is_some_and(|ext| ext == "rs") {
      let src = read_to_string(&path)?;
      assert!(
        !src.contains(needle),
        "silent decode error swallow in {}",
        path.display()
      );
      checked += 1;
    }
  }
  assert!(
    checked >= 2,
    "expected mail_scan source files, saw {checked}"
  );
  Ok(())
}
