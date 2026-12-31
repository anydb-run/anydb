//! Regression tests for `GV2_32`:
//! 1. Streaming `anydb.mail_delivery_log` stops early under `LIMIT 10` (`<= 512` scanned rows on 10,000 rows).
//! 2. `alloc_mail_id` reserves batched ID ranges off `ShardKey::empty()`, and `delete_sql` handles
//!    idempotent absence without masking real errors.
//! 3. Large `anydb.invoke` payloads stage a non-empty primary-key locator, and oversized
//!    locators fail closed (`54000`) without adding business rows or outbox records.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_rel_sys::{OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope};
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
};
use anydb_spi_type::{DatabaseId, RowScratch, SchemaId, TenantId};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{
  TEST_MAIL_TABLE_LI, TestDailyQuotaRow, TestDailyQuotaRowKey, TestMailAllocRow,
  TestMailAllocRowKey, TestOutboxRow, TestQuotaGroupMemberRow, TestQuotaGroupMemberRowKey,
  seed_mock_tenant_row,
};
use simple::{exec, try_exec};
use support::SimEngine;

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn setup_engine() -> Result<Rc<support::MockEngine>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok(engine)
}

async fn scan_outbox(
  engine: &support::MockEngine,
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
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  while cursor.next_batch(&mut batch, 64).await? > 0 {
    for raw in batch.iter() {
      let entry: OutboxEntry = decode_static_row_at(
        OUTBOX_SCHEMA.table_id,
        raw.shard,
        raw.handle,
        raw.val,
        &mut scratch,
      )?;
      let envelope = entry.decode_envelope()?;
      out.push((entry, envelope));
    }
  }
  drop(cursor);
  Ok(out)
}

#[test]
fn delivery_log_streaming_limit_10_scans_bounded_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let cluster = engine.sim_cluster().ok_or("missing sim cluster")?;

    let (org, db, admin) = engine
      .seed("stream_org", "mail_db", "admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;

    let total_rows: u64 = 10_000;
    let batch_size: u64 = 500;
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
            envelope_from: String::from("sender@stream.test"),
            rcpt_domain: String::from("remote.test"),
            rcpt_to_raw: b"rcpt@remote.test".to_vec(),
            raw_blob_raw: b"body".to_vec(),
            state: 1,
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

    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin).expect("auth").identity,
    );
    // Warm up auth lookup caches before measuring cursor scan budget.
    let _ = exec(&mut sess, "SELECT count(*) FROM anydb.mail_domain").await?;

    let scan_idx = cluster.scan_limit_li().len();
    let limited = exec(&mut sess, "SELECT outbox_id FROM anydb.mail_delivery_log LIMIT 10").await?;
    assert_eq!(limited.row_li.len(), 10);
    for idx in 0..10 {
      assert_eq!(cell(&limited, idx, 0), (idx + 1).to_string());
    }

    let tail_limits = &cluster.scan_limit_li()[scan_idx..];
    let scanned_budget: usize = tail_limits.iter().map(|&n| n as usize).sum();
    assert!(
      scanned_budget <= 512,
      "expected LIMIT 10 on 10k anydb.mail_delivery_log to scan <= 512 rows, got budget={scanned_budget} across {tail_limits:?}"
    );

    // Multi-page read confirms cursor resumption and ordering across chunk boundaries.
    let paged = exec(&mut sess, "SELECT outbox_id FROM anydb.mail_delivery_log LIMIT 300").await?;
    assert_eq!(paged.row_li.len(), 300);
    assert_eq!(cell(&paged, 0, 0), "1");
    assert_eq!(cell(&paged, 299, 0), "300");

    Ok(())
  }))
}

#[test]
fn alloc_mail_id_batches_and_delete_sql_unbind_works() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;

    let (org, db, admin) = engine
      .seed("alloc_org", "mail_db", "admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin).expect("auth").identity,
    );

    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    exec(&mut sess, "SELECT anydb.mail_domain_bind('route.test')").await?;

    // Creating 10 route rules consumes 10 IDs from a single reserved batch (next_id == 65).
    for i in 1..=10 {
      let sql = format!(
        "SELECT anydb.mail_route_set('route.test', {i}, 'exact', 'u{i}', 'reject', '550 blocked')"
      );
      exec(&mut sess, &sql).await?;
    }
    let route_cnt = exec(&mut sess, "SELECT count(*) FROM anydb.mail_route").await?;
    assert_eq!(cell(&route_cnt, 0, 0), "10");

    {
      let txn = engine
        .rel_catalog()
        .begin(
          TenantId::ROOT,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestMailAllocRow::TABLE,
        )
        .await?;
      let alloc = TestMailAllocRow::get(&txn, &TestMailAllocRowKey { category: 3 })
        .await?
        .ok_or("missing route alloc row")?;
      assert_eq!(alloc.next_id, 65);
    }

    // Unbinding quota group when absent must be idempotent; unbinding after bind must delete row.
    exec(
      &mut sess,
      "SELECT anydb.mail_quota_group_assign('route.test', '')",
    )
    .await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_quota_group_set('vip', 500, 30, 100)",
    )
    .await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_quota_group_assign('route.test', 'vip')",
    )
    .await?;

    let dom_id_out = exec(
      &mut sess,
      "SELECT domain_id FROM anydb.mail_domain WHERE domain_norm = 'route.test'",
    )
    .await?;
    let domain_id: u64 = cell(&dom_id_out, 0, 0).parse()?;

    {
      let txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestQuotaGroupMemberRow::TABLE,
        )
        .await?;
      assert!(
        TestQuotaGroupMemberRow::get(
          &txn,
          &TestQuotaGroupMemberRowKey {
            tenant_id: tid.get(),
            member_kind: 2,
            member_id: domain_id,
          },
        )
        .await?
        .is_some()
      );
    }

    exec(
      &mut sess,
      "SELECT anydb.mail_quota_group_assign('route.test', '')",
    )
    .await?;
    {
      let txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestQuotaGroupMemberRow::TABLE,
        )
        .await?;
      assert!(
        TestQuotaGroupMemberRow::get(
          &txn,
          &TestQuotaGroupMemberRowKey {
            tenant_id: tid.get(),
            member_kind: 2,
            member_id: domain_id,
          },
        )
        .await?
        .is_none()
      );
    }

    Ok(())
  }))
}

#[test]
fn anydb_invoke_large_payload_stages_pk_locator() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "t_invoke_cap",
        "db_invoke_cap",
        "u_invoke_cap",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, org.created_ms).await?;
    let origin = TenantId::new(org.tenant_id).ok_or("missing origin")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role).expect("auth").identity,
    );

    exec(
      &mut sess,
      "CREATE TABLE invoke_item (id INT PRIMARY KEY, body TEXT)",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER tr_invoke AFTER INSERT ON invoke_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/mail/hook')",
    )
    .await?;

    exec(&mut sess, "INSERT INTO invoke_item VALUES (1, 'small')").await?;

    let big_body = "x".repeat(20_000);
    let big_sql = format!("INSERT INTO invoke_item VALUES (2, '{big_body}')");
    exec(&mut sess, &big_sql).await?;

    let row = exec(
      &mut sess,
      "SELECT id, length(body) FROM invoke_item WHERE id = 2",
    )
    .await?;
    assert_eq!(cell(&row, 0, 0), "2");
    assert_eq!(cell(&row, 0, 1), "20000");

    let entries = scan_outbox(&engine, origin).await?;
    assert_eq!(entries.len(), 2, "entries={entries:?}");

    let inline_li: Vec<_> = entries
      .iter()
      .filter(|(entry, env)| !entry.truncated && !env.inline_payload.is_empty())
      .collect();
    assert_eq!(inline_li.len(), 1, "entries={entries:?}");
    let (_entry, env) = inline_li[0];
    assert!(env.locator.is_empty());
    let inline_text = String::from_utf8_lossy(&env.inline_payload);
    assert!(
      inline_text.contains("\"body\":\"small\""),
      "inline payload must keep small row content: {inline_text}"
    );

    let locator_li: Vec<_> = entries
      .iter()
      .filter(|(entry, env)| entry.truncated && !env.locator.is_empty())
      .collect();
    assert_eq!(locator_li.len(), 1, "entries={entries:?}");
    let (_entry, env) = locator_li[0];
    assert!(env.inline_payload.is_empty());
    let locator = String::from_utf8_lossy(&env.locator);
    assert!(
      locator.contains("\"id\":2"),
      "locator must identify the original row: {locator}"
    );

    Ok(())
  }))
}

#[test]
fn anydb_invoke_oversized_locator_rejects_without_row_or_outbox() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "t_invoke_locator_cap",
        "db_invoke_locator_cap",
        "u_invoke_locator_cap",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, org.created_ms).await?;
    let origin = TenantId::new(org.tenant_id).ok_or("missing origin")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role).expect("auth").identity,
    );

    exec(
      &mut sess,
      "CREATE TABLE invoke_locator_item (id TEXT PRIMARY KEY, body TEXT)",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER tr_invoke AFTER INSERT ON invoke_locator_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/mail/hook')",
    )
    .await?;

    // `chr(1)` stays 1 byte per char in `ordkey` (total KV key < 4096 B `MAX_KEY_LEN`),
    // while JSON escaping (`\u0001`) expands 3,200 chars to >19 KB (> 16 KB inline limit).
    let big_sql = "INSERT INTO invoke_locator_item VALUES (repeat(chr(1), 3200), 'body')";
    let err = try_exec(&mut sess, big_sql)
      .await
      .expect_err("oversized locator must fail");
    assert_eq!(err.sqlstate, "54000");
    assert!(
      err.message.contains("locator size") && err.message.contains("exceeds inline limit"),
      "unexpected error message: {}",
      err.message
    );

    let rows = exec(&mut sess, "SELECT count(*) FROM invoke_locator_item").await?;
    assert_eq!(cell(&rows, 0, 0), "0");
    let entries = scan_outbox(&engine, origin).await?;
    assert!(entries.is_empty(), "entries={entries:?}");

    Ok(())
  }))
}

#[test]
fn forward_add_quota_and_utc_tenant_usage_align_with_mail_core() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 01:00 UTC on UTC day 20_255 so UTC-120min group bucket sits on 20_254.
    let utc_today: u32 = 20_255;
    let group_today: u32 = utc_today - 1;
    let base_ms: u64 = u64::from(utc_today) * 86_400_000 + 3_600_000;
    let legacy_win_start = base_ms - 10_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;

    let (org, db, admin) = engine
      .seed("align_org", "mail_db", "admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin).expect("auth").identity,
    );

    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_quota_group_set('tz_grp', 500, 1000000::bigint, 100, 30, -120)",
    )
    .await?;
    let grp_out = exec(
      &mut sess,
      "SELECT group_id FROM anydb.mail_quota_group WHERE group_name = 'tz_grp'",
    )
    .await?;
    let tz_grp_id: u64 = cell(&grp_out, 0, 0).parse()?;
    exec(
      &mut sess,
      &format!("SELECT anydb.mail_quota_group_assign(1, {}, 'tz_grp')", tid.get()),
    )
    .await?;

    // Seed legacy scope_kind=6 row storing window_start in sent_byte; add_forward_dest must read
    // it and write back sent_byte=0, updated_ms=window_start, day_bucket=utc_day(window_start).
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDailyQuotaRow::TABLE,
        )
        .await?;
      TestDailyQuotaRow::put(
        &mut txn,
        &TestDailyQuotaRow {
          tenant_id: tid.get(),
          scope_kind: 6,
          scope_id: 0,
          day_bucket: 0,
          sent_cnt: 1,
          sent_byte: legacy_win_start,
          recv_cnt: 0,
          recv_byte: 0,
          forward_cnt: 0,
          updated_ms: legacy_win_start,
        },
      )
      .await?;
      TestDailyQuotaRow::put(
        &mut txn,
        &TestDailyQuotaRow {
          tenant_id: tid.get(),
          scope_kind: 4,
          scope_id: tid.get(),
          day_bucket: utc_today,
          sent_cnt: 42,
          sent_byte: 0,
          recv_cnt: 0,
          recv_byte: 0,
          forward_cnt: 0,
          updated_ms: base_ms,
        },
      )
      .await?;
      TestDailyQuotaRow::put(
        &mut txn,
        &TestDailyQuotaRow {
          tenant_id: tid.get(),
          scope_kind: 8,
          scope_id: tid.get(),
          day_bucket: utc_today,
          sent_cnt: 0,
          sent_byte: 0,
          recv_cnt: 0,
          recv_byte: 0,
          forward_cnt: 7,
          updated_ms: base_ms,
        },
      )
      .await?;
      TestDailyQuotaRow::put(
        &mut txn,
        &TestDailyQuotaRow {
          tenant_id: tid.get(),
          scope_kind: 3,
          scope_id: tz_grp_id,
          day_bucket: group_today,
          sent_cnt: 19,
          sent_byte: 0,
          recv_cnt: 0,
          recv_byte: 0,
          forward_cnt: 0,
          updated_ms: base_ms,
        },
      )
      .await?;
      txn.commit().await?;
    }

    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('fwd1@remote.example')",
    )
    .await?;

    {
      let txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDailyQuotaRow::TABLE,
        )
        .await?;
      let row = TestDailyQuotaRow::get(
        &txn,
        &TestDailyQuotaRowKey {
          tenant_id: tid.get(),
          scope_kind: 6,
          scope_id: 0,
        },
      )
      .await?
      .ok_or("missing forward_add quota row")?;
      assert_eq!(row.sent_cnt, 2);
      assert_eq!(row.sent_byte, 0);
      assert_eq!(row.updated_ms, legacy_win_start);
      assert_eq!(row.day_bucket, (legacy_win_start / 86_400_000) as u32);
    }

    let tenant_row = exec(
      &mut sess,
      "SELECT day_bucket, sent_cnt FROM anydb.mail_quota_usage_today WHERE scope_kind = 4",
    )
    .await?;
    assert_eq!(cell(&tenant_row, 0, 0), utc_today.to_string());
    assert_eq!(cell(&tenant_row, 0, 1), "42");

    let fwd_tenant_row = exec(
      &mut sess,
      "SELECT day_bucket, forward_cnt FROM anydb.mail_quota_usage_today WHERE scope_kind = 8",
    )
    .await?;
    assert_eq!(cell(&fwd_tenant_row, 0, 0), utc_today.to_string());
    assert_eq!(cell(&fwd_tenant_row, 0, 1), "7");

    let grp_row = exec(
      &mut sess,
      &format!("SELECT day_bucket, sent_cnt FROM anydb.mail_quota_usage_today WHERE scope_kind = 3 AND scope_id = {tz_grp_id}"),
    )
    .await?;
    assert_eq!(cell(&grp_row, 0, 0), group_today.to_string());
    assert_eq!(cell(&grp_row, 0, 1), "19");

    Ok(())
  }))
}
