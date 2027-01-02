//! Integration tests for `CREATE TRIGGER ... EXECUTE FUNCTION anydb.invoke('/path')`
//! verifying transactional outbox staging on commit and zero leaks on rollback / savepoint abort.

use std::{error, future::Future, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, auth::try_auth_lookup};
use anydb_rel_sys::{OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope};
use anydb_spi_rel::{RelScan, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at};
use anydb_spi_type::{DatabaseId, RowScratch, SchemaId, TenantId};
use hio::MockRuntime;
use simple::{exec, try_exec};
use stack::on_test_stack;

use crate::{
  simple, stack,
  support::{self, MockEngine, MockSession},
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn run_on_stack<F, Fut>(body: F) -> TestResult
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = TestResult>,
{
  on_test_stack(move || {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(body())).map_err(|err| err.to_string())
  })
}

async fn open_session_with_kv(
  tag: &str,
) -> Result<(MockSession, Rc<MockEngine>, TenantId), Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed(
      &format!("t_{tag}"),
      &format!("db_{tag}"),
      &format!("u_{tag}"),
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let origin = TenantId::new(auth.tenant_id.get()).expect("org tenant id");
  Ok((MockSession::new(Rc::clone(&engine), auth), engine, origin))
}

async fn scan_outbox(
  engine: &MockEngine,
  origin: TenantId,
) -> Result<Vec<(Vec<u8>, OutboxEntry, OutboxEnvelope)>, Box<dyn error::Error>> {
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
  loop {
    let n = cursor.next_batch(&mut batch, 64).await?;
    if n == 0 {
      break;
    }
    let mut scratch = RowScratch::new();
    for raw in batch.iter() {
      let entry: OutboxEntry = decode_static_row_at(
        OUTBOX_SCHEMA.table_id,
        raw.shard,
        raw.handle,
        raw.val,
        &mut scratch,
      )?;
      let env = entry.decode_envelope()?;
      out.push((raw.handle.to_vec(), entry, env));
    }
  }
  drop(cursor);
  Ok(out)
}

#[test]
fn anydb_invoke_commit_triggers_and_rollback_zero_leak() -> TestResult {
  run_on_stack(|| async {
    let (mut sess, engine, origin) = open_session_with_kv("invoke_txn").await?;
    exec(
      &mut sess,
      "CREATE TABLE cert_item (id INT PRIMARY KEY, domain TEXT)",
    )
    .await?;

    // Validation guards: BEFORE timing and invalid paths are rejected.
    assert!(
      try_exec(
        &mut sess,
        "CREATE TRIGGER t_bad_timing BEFORE INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/cert/dispatch')",
      )
      .await
      .is_err()
    );
    assert!(
      try_exec(
        &mut sess,
        "CREATE TRIGGER t_bad_path AFTER INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('no_slash')",
      )
      .await
      .is_err()
    );

    exec(
      &mut sess,
      "CREATE TRIGGER t_cert_dispatch AFTER INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/cert/dispatch')",
    )
    .await?;

    // Autocommit insert stages one durable outbox entry.
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (1, 'auto.example.com')",
    )
    .await?;
    assert_eq!(scan_outbox(&engine, origin).await?.len(), 1);

    // Rolled-back transaction leaks zero outbox rows.
    exec(&mut sess, "BEGIN").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (2, 'abort.example.com')",
    )
    .await?;
    exec(&mut sess, "ROLLBACK").await?;
    assert_eq!(scan_outbox(&engine, origin).await?.len(), 1);

    // Explicit BEGIN/COMMIT stages one additional outbox row.
    exec(&mut sess, "BEGIN").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (3, 'commit.example.com')",
    )
    .await?;
    exec(&mut sess, "COMMIT").await?;
    assert_eq!(scan_outbox(&engine, origin).await?.len(), 2);

    // Savepoint rollback discards only the rolled-back insert's outbox row.
    exec(&mut sess, "BEGIN").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (4, 'keep.example.com')",
    )
    .await?;
    exec(&mut sess, "SAVEPOINT sp1").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (5, 'undo.example.com')",
    )
    .await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp1").await?;
    exec(&mut sess, "COMMIT").await?;

    let entries = scan_outbox(&engine, origin).await?;
    assert_eq!(entries.len(), 3, "entries={entries:?}");
    for (_key, entry, env) in &entries {
      assert_eq!(env.target_module, "ops/cert/dispatch");
      assert_eq!(env.event_kind, "insert");
      assert_eq!(env.source_path, "pg/public/cert_item");
      assert_eq!(entry.hop_depth, 1);
      assert_eq!(env.max_attempts, anydb_trigger::DEFAULT_INVOKE_MAX_RETRY);
    }
    Ok(())
  })
}

#[test]
fn gv7_54_and_6_122_outbox_encodes_pg_text_and_monotonic_event_id() -> TestResult {
  run_on_stack(|| async {
    let (mut sess, engine, origin) = open_session_with_kv("gv7_54_outbox").await?;
    exec(
      &mut sess,
      "CREATE TABLE evt_t (id int PRIMARY KEY, d date, raw bytea, arr int4[], doc jsonb);\
       CREATE TRIGGER evt_trg AFTER INSERT ON evt_t \
       FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/evt');",
    )
    .await?;
    exec(
      &mut sess,
      "INSERT INTO evt_t VALUES (1, '2026-01-02', '\\xdeadbeef', '{10,20}', '{\"k\":\"v\"}')",
    )
    .await?;
    exec(
      &mut sess,
      "INSERT INTO evt_t VALUES (2, '2026-01-03', '\\xcafe', '{30}', '{\"k\":\"v2\"}')",
    )
    .await?;

    let mut entries = scan_outbox(&engine, origin).await?;
    assert_eq!(entries.len(), 2);
    entries.sort_by_key(|(_, e, _)| e.event_id);
    assert_ne!(entries[0].1.event_id, entries[1].1.event_id);
    let json_text = String::from_utf8_lossy(&entries[0].2.inline_payload);
    assert!(json_text.contains("\"d\":\"2026-01-02\""), "{json_text}");
    assert!(json_text.contains("\"arr\":\"{10,20}\""), "{json_text}");
    assert!(
      json_text.contains("\"doc\":{\"k\":\"v\"}"),
      "jsonb must be inlined as JSON object: {json_text}"
    );
    assert!(!json_text.contains("Array("), "{json_text}");
    assert!(!json_text.contains("Jsonb("), "{json_text}");
    Ok(())
  })
}
