//! Real PG large-payload locator envelope, on-demand SQL body re-query, and
//! zero-rule hot-table fast path.
//!
//! S3 large-object and hot-bucket outbox behavior runs against the live
//! `serve()` S3 gateway node in `worker_loop_e2e.rs`.

use anydb_spi_type::EngineId;
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime};
use hio_exec::cold_pin;

use super::worker_host_support::{exec_sql, outbox_rows, run_with_stack, setup_worker_env, sql_ok};

const LARGE_BODY_BYTE: usize = 20 * 1024;

#[test]
fn s14_pg_large_payload_requery_and_zero_rule_hot_table() -> TestResult {
  run_with_stack("s14_pg_large_payload", || {
    let rt = mock_runtime().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
      let env = setup_worker_env().await?;
      let identity = env.identity.clone();
      let mut sess = env.session(&identity);

      sql_ok(
        &mut sess,
        "CREATE TABLE payload_items (id INT PRIMARY KEY, body TEXT)",
      )
      .await?;
      sql_ok(
        &mut sess,
        "CREATE TABLE hot_items (id INT PRIMARY KEY, body TEXT)",
      )
      .await?;

      // A hot table without any trigger stages zero outbox rows.
      sql_ok(&mut sess, "INSERT INTO hot_items VALUES (1, 'hot-table')").await?;
      assert!(outbox_rows(&mut sess).await?.is_empty());

      sql_ok(
        &mut sess,
        "CREATE TRIGGER payload_hook AFTER INSERT ON payload_items FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops')",
      )
      .await?;

      let large_body = "Y".repeat(LARGE_BODY_BYTE);
      sql_ok(
        &mut sess,
        &format!("INSERT INTO payload_items VALUES (1, '{large_body}')"),
      )
      .await?;
      let rows = outbox_rows(&mut sess).await?;
      assert_eq!(rows.len(), 1, "large PG row must stage one truncated event");
      let pg_row = rows.first().ok_or_else(|| message("missing PG large row"))?;
      assert!(
        pg_row.truncated,
        "PG >16 KiB payload envelope must be truncated"
      );
      assert_eq!(pg_row.rule_id, 0, "anydb.invoke stages rule-less rows");
      assert_eq!(pg_row.hop_depth, 1);
      assert!(pg_row.payload_byte > 0 && pg_row.payload_byte < 1024);
      assert!(pg_row.envelope.inline_payload.is_empty());
      assert!(!pg_row.envelope.locator.is_empty());
      assert_eq!(pg_row.envelope.locator, br#"{"pk":{"id":1}}"#);
      assert_eq!(pg_row.envelope.engine_id, EngineId::PG.get());
      assert_eq!(pg_row.envelope.source_path, "pg/public/payload_items");
      assert_eq!(pg_row.envelope.target_module, "ops");

      // The worker re-queries the full PG row body on demand through real SQL.
      let body_query = exec_sql(
        &mut sess,
        "SELECT length(body), body FROM payload_items WHERE id = 1",
      )
      .await?;
      assert_eq!(body_query.len(), 1);
      assert_eq!(body_query[0][0].as_deref(), Some("20480"));
      assert_eq!(body_query[0][1].as_deref(), Some(large_body.as_str()));

      // Another hot-table write still stages zero extra outbox rows.
      sql_ok(&mut sess, "INSERT INTO hot_items VALUES (2, 'still-hot')").await?;
      assert_eq!(outbox_rows(&mut sess).await?.len(), 1);
      Ok::<(), VerifyError>(())
    }))
    .map_err(|err| err.to_string())
  })
}
