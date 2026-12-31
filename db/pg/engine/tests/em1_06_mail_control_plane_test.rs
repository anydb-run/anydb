//! End-to-end SQL integration tests for `EM1_06` `mail.*` control-plane views,
//! authorized control functions, cross-database consistency, subtree usage, and redaction.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_rel_sys::{TenantChildRow, TenantRow, TenantRowKey, UsageDeltaRow, UsageRollupRow};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "em1_06/seed.rs"]
mod mail_seed;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{
  TEST_MAIL_TABLE_LI, TestAccountRow, TestAccountRowKey, TestCnameBaseRow, TestDailyQuotaRow,
  TestDomainCheckRow, TestDomainCheckRowKey, TestMailAllocRow, TestMailAllocRowKey,
  TestMailDomainRow, TestMailDomainRowKey, TestOutboxRow, TestQuotaGroupMemberRow,
  TestQuotaGroupMemberRowKey, TestQuotaGroupRow, TestQuotaGroupRowKey, TestRouteRuleRow,
  TestRouteRuleRowKey, TestSuppressionRow, TestVerifyQueueRow, TestVerifyQueueRowKey,
  seed_mock_tenant_row,
};
use mail_seed::seed_forward_token;
use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn verify_queue_bucket(domain_id: u64) -> u8 {
  let mut x = domain_id.wrapping_add(0x9E37_79B9_7F4A_7C15);
  x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  ((x ^ (x >> 31)) % 16) as u8
}

async fn setup_engine() -> Result<Rc<support::MockEngine>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok(engine)
}

#[test]
fn mail_lifecycle_views_quota_forward_route_and_account_e2e() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org_a, db_a, alice) = engine
      .seed("mail_org_a", "db_a", "alice", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org_a, base_ms).await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("missing tid_a")?;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), alice.clone())?.identity,
    );
    // Seed platform cname_base + suppression row to verify view/suppression wiring.
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          TenantId::ROOT,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestCnameBaseRow::TABLE,
        )
        .await?;
      TestCnameBaseRow::put(
        &mut txn,
        &TestCnameBaseRow {
          base_id: 1,
          tenant_id: TenantId::ROOT.get(),
          base_domain_norm: String::from("anydb.run"),
          scope: 0,
          is_root_ptr_base: true,
          ns_verified: true,
          created_ms: base_ms,
          updated_ms: base_ms,
        },
      )
      .await?;
      TestSuppressionRow::put(
        &mut txn,
        &TestSuppressionRow {
          tenant_id: tid_a.get(),
          account_id: 0,
          rcpt_norm: String::from("bounced@suppressed.test"),
          reason: 1,
          detail: String::from("550 5.1.1 user unknown"),
          created_ms: base_ms,
          updated_ms: base_ms,
        },
      )
      .await?;
      txn.commit().await?;
    }

    // 1. Enable mail service + verify EngineMask::MAIL bit on tenant.
    let en = exec(&mut sess_a, "SELECT anydb.mail_enable()::text").await?;
    assert!(cell(&en, 0, 0).contains("\"engine_mail_enabled\":true"));
    {
      let txn = engine
        .rel_catalog()
        .begin(tid_a, DatabaseId::new(0), SchemaId::new(0), TenantRow::TABLE)
        .await?;
      let trow = TenantRow::get(
        &txn,
        &TenantRowKey {
          tenant_id: tid_a.get(),
        },
      )
      .await?
      .ok_or("tenant row")?;
      assert_ne!(trow.engine_mask & (1_u64 << EngineId::MAIL.get()), 0);
      let _ = txn.rollback().await;
    }

    // 2. Bind recv_only and both domains; verify required_dns_records differs properly.
    let recv_bind = exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_bind('recv.example', 'recv_only', 'starter')::text",
    )
    .await?;
    let recv_txt = cell(&recv_bind, 0, 0);
    assert!(recv_txt.contains("\"type\":\"MX\""));
    assert!(!recv_txt.contains("\"type\":\"CNAME\""));

    let both_bind = exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_bind('anydb.run', 'both', 'pro_ops')::text",
    )
    .await?;
    let both_txt = cell(&both_bind, 0, 0);
    assert!(both_txt.contains("\"type\":\"MX\""));
    assert!(both_txt.contains("\"kind\":\"spf\""));
    assert!(both_txt.contains("\"kind\":\"dkim_s1\""));
    assert!(both_txt.contains("\"kind\":\"dmarc\""));

    let send_bind = exec(&mut sess_a, "SELECT anydb.mail_domain_bind('send.test','send_only')::text").await?;
    let send_txt = cell(&send_bind, 0, 0);
    assert!(!send_txt.contains("\"type\":\"MX\""));
    assert!(send_txt.contains("\"kind\":\"spf\""));
    assert!(send_txt.contains("\"kind\":\"dkim_s1\""));
    assert!(send_txt.contains("\"kind\":\"dmarc\""));

    // 3. Upsert quota group (4-arg EM1_09 form + 5-arg EM1_02 form) & assign.
    exec(&mut sess_a, "SELECT anydb.mail_quota_group_set('pro_ops', 500, 30, 200)").await?;
    exec(&mut sess_a, "SELECT anydb.mail_quota_group_set('starter', 100, 10485760, 50, 10)").await?;
    exec(
      &mut sess_a,
      "SELECT anydb.mail_quota_group_assign('recv.example', 'starter')",
    )
    .await?;

    // 4. Forward destination: suppressed blocked, non-root pre_verified rejected (42501),
    //    and normal SHA-256 token confirmation verified.
    assert!(
      try_exec(
        &mut sess_a,
        "SELECT anydb.mail_forward_dest_set('bounced@suppressed.test')",
      )
      .await
      .is_err()
    );
    let Err(pre_err) = try_exec(
      &mut sess_a,
      "SELECT anydb.mail_forward_dest_set('idever@googlegroups.com', pre_verified => true)",
    )
    .await
    else {
      return Err("expected non-root pre_verified rejection".into());
    };
    assert_eq!(pre_err.sqlstate, "42501");

    exec(
      &mut sess_a,
      "SELECT anydb.mail_forward_dest_set('idever@googlegroups.com')",
    )
    .await?;
    seed_forward_token(
      &engine,
      tid_a,
      "idever@googlegroups.com",
      b"idever-tok-123",
      base_ms + 3_600_000,
    )
    .await?;
    let ivf = exec(
      &mut sess_a,
      "SELECT anydb.mail_forward_dest_verify('idever@googlegroups.com', 'idever-tok-123')::text",
    )
    .await?;
    assert!(cell(&ivf, 0, 0).contains("\"verified\":true"));

    exec(
      &mut sess_a,
      "SELECT anydb.mail_forward_dest_set('pending@ext.example')",
    )
    .await?;
    assert!(
      try_exec(
        &mut sess_a,
        "SELECT anydb.mail_route_set('anydb.run', 20, 'exact', 'bad', 'forward', 'pending@ext.example')",
      )
      .await
      .is_err()
    );

    seed_forward_token(
      &engine,
      tid_a,
      "pending@ext.example",
      b"confirm-tok-123",
      base_ms + 3_600_000,
    )
    .await?;
    assert!(
      try_exec(
        &mut sess_a,
        "SELECT anydb.mail_forward_dest_verify('pending@ext.example', 'wrong-token')",
      )
      .await
      .is_err()
    );
    let vf = exec(
      &mut sess_a,
      "SELECT anydb.mail_forward_dest_verify('pending@ext.example', 'confirm-tok-123')::text",
    )
    .await?;
    assert!(cell(&vf, 0, 0).contains("\"verified\":true"));

    // 5. Routes: exact + catch_all on verified targets.
    exec(
      &mut sess_a,
      "SELECT anydb.mail_route_set('anydb.run', 10, 'exact', 'i', 'forward', 'idever@googlegroups.com')",
    )
    .await?;
    exec(
      &mut sess_a,
      "SELECT anydb.mail_route_set('anydb.run', 999, 'catch_all', '*', 'forward', 'pending@ext.example')",
    )
    .await?;

    // Un-cascaded removal fails (23503), cascaded disables referencing rule.
    assert!(
      try_exec(
        &mut sess_a,
        "SELECT anydb.mail_forward_dest_rm('pending@ext.example', false)",
      )
      .await
      .is_err()
    );
    let rm = exec(
      &mut sess_a,
      "SELECT anydb.mail_forward_dest_rm('pending@ext.example', true)::text",
    )
    .await?;
    assert!(cell(&rm, 0, 0).contains("\"disabled_rules\":1"));

    // 6. Verify domain manual refresh + 60s cooldown enforcement.
    let v1 = exec(&mut sess_a, "SELECT anydb.mail_domain_verify('anydb.run')::text").await?;
    assert!(cell(&v1, 0, 0).contains("\"followup_remaining\":3"));
    assert!(
      try_exec(&mut sess_a, "SELECT anydb.mail_domain_verify('anydb.run')")
        .await
        .is_err()
    );

    // 7. Upsert SMTP account -> 49-byte drs_kdf hash stored and verified, never exposed.
    exec(
      &mut sess_a,
      "SELECT anydb.mail_account_set('anydb.run', 'postmaster', 's3cret-pass!', true, false, true)",
    )
    .await?;

    // Verify underlying R03 control-plane persistence across static tables.
    {
      let txn = engine
        .rel_catalog()
        .begin(
          tid_a,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestAccountRow::TABLE,
        )
        .await?;
      let acct = TestAccountRow::get(
        &txn,
        &TestAccountRowKey {
          tenant_id: tid_a.get(),
          account_id: 1,
        },
      )
      .await?
      .ok_or("account")?;
      assert_eq!(acct.local_part_norm, "postmaster");
      assert!(acct.send_enabled && !acct.recv_enabled && acct.enabled);
      let arr = <[u8; 49]>::try_from(acct.pw_hash.as_slice()).map_err(|_| "hash len")?;
      assert!(drs_kdf::verify(b"s3cret-pass!", &arr));

      let dom = TestMailDomainRow::get(
        &txn,
        &TestMailDomainRowKey {
          tenant_id: tid_a.get(),
          domain_id: 2,
        },
      )
      .await?
      .ok_or("domain")?;
      assert_eq!(dom.domain_norm, "anydb.run");
      assert_eq!(dom.bind_mode, 3);
      assert_eq!(dom.quota_group_id, 2);

      let chk = TestDomainCheckRow::get(
        &txn,
        &TestDomainCheckRowKey {
          tenant_id: tid_a.get(),
          domain_id: 2,
        },
      )
      .await?
      .ok_or("check")?;
      assert_eq!(chk.followup_remaining, 3);
      assert_eq!(chk.manual_refresh_cnt, 1);
      assert!(chk.next_check_ms > 0 && chk.next_check_ms <= base_ms);

      let stale_q = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id: verify_queue_bucket(2),
          due_ms: base_ms + 60_000,
          tenant_id: tid_a.get(),
          domain_id: 2,
        },
      )
      .await?;
      assert!(stale_q.is_none());

      let q_row = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id: verify_queue_bucket(2),
          due_ms: chk.next_check_ms,
          tenant_id: tid_a.get(),
          domain_id: 2,
        },
      )
      .await?;
      assert!(q_row.is_some());

      let rule = TestRouteRuleRow::get(
        &txn,
        &TestRouteRuleRowKey {
          tenant_id: tid_a.get(),
          domain_id: 2,
          priority: 10,
          rule_id: 1,
        },
      )
      .await?
      .ok_or("route")?;
      assert_eq!(rule.action_target, "idever@googlegroups.com");

      let grp = TestQuotaGroupRow::get(
        &txn,
        &TestQuotaGroupRowKey {
          tenant_id: tid_a.get(),
          group_id: 1,
        },
      )
      .await?
      .ok_or("group")?;
      assert_eq!(grp.group_name, "starter");

      let mem = TestQuotaGroupMemberRow::get(
        &txn,
        &TestQuotaGroupMemberRowKey {
          tenant_id: tid_a.get(),
          member_kind: 2,
          member_id: 1,
        },
      )
      .await?
      .ok_or("member")?;
      assert_eq!(mem.group_id, 1);

      let alloc = TestMailAllocRow::get(&txn, &TestMailAllocRowKey { category: 1 }).await?;
      assert!(alloc.is_some_and(|a| a.next_id >= 3));
      let _ = txn.rollback().await;
    }

    // 8. Seed stale day_bucket quota + outbox row + traffic rows; inspect all views.
    let stale_bucket = ((base_ms / 86_400_000) as u32).saturating_sub(1);
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid_a,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDailyQuotaRow::TABLE,
        )
        .await?;
      TestDailyQuotaRow::put(
        &mut txn,
        &TestDailyQuotaRow {
          tenant_id: tid_a.get(),
          scope_kind: 3,
          scope_id: 1,
          day_bucket: stale_bucket,
          sent_cnt: 77,
          sent_byte: 9999,
          recv_cnt: 0,
          recv_byte: 0,
          forward_cnt: 5,
          updated_ms: base_ms - 86_400_000,
        },
      )
      .await?;
      TestOutboxRow::put(
        &mut txn,
        &TestOutboxRow {
          outbox_id: 401,
          tenant_id: tid_a.get(),
          shard_bucket: 0,
          domain_id: 2,
          account_id: Some(1),
          message_id: 501,
          envelope_from: String::from("postmaster@anydb.run"),
          rcpt_domain: String::from("googlegroups.com"),
          state: 2,
          attempt_cnt: 1,
          next_attempt_ms: 0,
          last_mx_host: String::from("aspmx.l.google.com"),
          last_smtp_code: Some(250),
          hop_depth: 1,
          created_ms: base_ms,
          updated_ms: base_ms,
          ..TestOutboxRow::default()
        },
      )
      .await?;
      UsageDeltaRow::put(
        &mut txn,
        &UsageDeltaRow {
          tenant_id: tid_a.get(),
          subject_kind: 3,
          subject_id: tid_a.get(),
          engine_id: EngineId::MAIL.get(),
          hour_ts: 486_111,
          obj_cnt: 2,
          byte_cnt: 4096,
          req_cnt: 12,
          in_byte: 2048,
          out_byte: 8192,
          sealed: false,
          lua_cpu_ns: 0,
          writer_epoch: 0,
        },
      )
      .await?;
      UsageRollupRow::put(
        &mut txn,
        &UsageRollupRow {
          tenant_id: tid_a.get(),
          subject_kind: 3,
          subject_id: tid_a.get(),
          engine_id: EngineId::MAIL.get(),
          granularity: 1,
          period_ts: 486_110,
          obj_cnt: 1,
          byte_cnt: 1024,
          req_cnt: 5,
          in_byte: 500,
          out_byte: 1500,
          lua_cpu_ns: 0,
        },
      )
      .await?;
      txn.commit().await?;
    }

    let dom_rows = exec(
      &mut sess_a,
      "SELECT domain_norm, manual_refresh_remaining, followup_remaining FROM anydb.mail_domain ORDER BY domain_id",
    )
    .await?;
    assert_eq!(dom_rows.row_li.len(), 3);
    assert_eq!(cell(&dom_rows, 1, 0), "anydb.run");
    assert_eq!(cell(&dom_rows, 1, 1), "2");
    assert_eq!(cell(&dom_rows, 1, 2), "3");

    let qg_rows = exec(
      &mut sess_a,
      "SELECT group_name, member_cnt FROM anydb.mail_quota_group ORDER BY group_name",
    )
    .await?;
    assert_eq!(qg_rows.row_li.len(), 2);

    // Stale day_bucket resets today's used count to 0 cleanly!
    let usage_today = exec(
      &mut sess_a,
      "SELECT sent_cnt, remaining_send_cnt, reset_in_secs FROM anydb.mail_quota_usage_today WHERE scope_kind = 3 AND scope_id = 1",
    )
    .await?;
    assert_eq!(cell(&usage_today, 0, 0), "0");
    assert!(cell(&usage_today, 0, 2).parse::<i64>()? > 0);

    let delivery = exec(
      &mut sess_a,
      "SELECT outbox_id, last_mx_host, last_smtp_code FROM anydb.mail_delivery_log",
    )
    .await?;
    assert_eq!(cell(&delivery, 0, 0), "401");
    assert_eq!(cell(&delivery, 0, 2), "250");

    // 9. Cross-database consistency check (db_b sees identical mail.* views).
    let db_b = engine
      .create_database(OrgId::new(tid_a.get()), "db_b", alice.role_id)
      .await?;
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_b, alice)?.identity,
    );
    let h_a = exec(
      &mut sess_a,
      "SELECT sum(req_cnt), sum(out_byte) FROM anydb.mail_traffic_hourly",
    )
    .await?;
    let h_b = exec(
      &mut sess_b,
      "SELECT sum(req_cnt), sum(out_byte) FROM anydb.mail_traffic_hourly",
    )
    .await?;
    assert_eq!(cell(&h_a, 0, 0), "17");
    assert_eq!(cell(&h_a, 0, 0), cell(&h_b, 0, 0));
    assert_eq!(cell(&h_a, 0, 1), cell(&h_b, 0, 1));

    let q_a = exec(
      &mut sess_a,
      "SELECT count(*), sum(sent_cnt) FROM anydb.mail_quota_usage_today",
    )
    .await?;
    let q_b = exec(
      &mut sess_b,
      "SELECT count(*), sum(sent_cnt) FROM anydb.mail_quota_usage_today",
    )
    .await?;
    assert_eq!(cell(&q_a, 0, 0), cell(&q_b, 0, 0));
    assert_eq!(cell(&q_a, 0, 1), cell(&q_b, 0, 1));

    // 10. Verify zero sensitive columns across every `mail.*` view.
    for view in [
      "anydb.mail_domain",
      "anydb.mail_route",
      "anydb.mail_forward_dest",
      "anydb.mail_quota_group",
      "anydb.mail_quota_usage_today",
      "anydb.mail_traffic_hourly",
      "anydb.mail_traffic_daily",
      "anydb.mail_delivery_log",
      "anydb.mail_account",
    ] {
      let res = exec(&mut sess_a, &format!("SELECT * FROM {view}")).await?;
      for col in &res.col_li {
        let lower = col.to_ascii_lowercase();
        assert!(
          !matches!(
            lower.as_str(),
            "verify_token_hash" | "enc_secret" | "key_enc" | "pw_hash" | "verify_token"
          ),
          "sensitive column {col} leaked in {view}"
        );
      }
    }

    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn mail_admin_privilege_and_parent_child_subtree_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = setup_engine().await?;
    let (parent_org, parent_db, parent_admin) = engine
      .seed("parent_org", "main", "p_admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &parent_org, parent_org.created_ms).await?;
    let (child_org, child_db, child_admin) = engine
      .seed("child_org", "cdb", "c_admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &child_org, child_org.created_ms).await?;
    let (sib_org, sib_db, sib_admin) = engine
      .seed("sib_org", "sdb", "s_admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &sib_org, sib_org.created_ms).await?;

    // Non-admin role inside parent_org without CAP_TENANT_ADMIN.
    let regular = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(parent_org.tenant_id),
        parent_db.db_id,
        "reader",
        false,
        CapMask::from_raw(0),
        None,
      ))
      .await?;
    let mut non_admin_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(parent_org.clone(), parent_db.clone(), regular)?.identity,
    );
    for sql in [
      "SELECT anydb.mail_enable()",
      "SELECT anydb.mail_domain_bind('x.test')",
      "SELECT anydb.mail_domain_mode_set('x.test', 'both')",
      "SELECT anydb.mail_quota_group_set('g1', 10, 5, 5)",
      "SELECT anydb.mail_quota_group_assign('x.test', 'g1')",
      "SELECT anydb.mail_forward_dest_set('u@ext.test')",
      "SELECT anydb.mail_forward_dest_verify('u@ext.test', 't')",
      "SELECT anydb.mail_forward_dest_resend('u@ext.test')",
      "SELECT anydb.mail_forward_dest_rm('u@ext.test', false)",
      "SELECT anydb.mail_route_set('x.test', 1, 'exact', 'a', 'discard', '')",
      "SELECT anydb.mail_domain_verify('x.test')",
      "SELECT anydb.mail_account_set('x.test', 'a', 'pw', true, true, true)",
    ] {
      let Err(err) = try_exec(&mut non_admin_sess, sql).await else {
        return Err(format!("expected 42501 for {sql}").into());
      };
      assert_eq!(err.sqlstate, "42501", "expected 42501 for {sql}");
    }

    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          TenantId::ROOT,
          DatabaseId::new(0),
          SchemaId::new(0),
          TenantChildRow::TABLE,
        )
        .await?;
      TenantChildRow::put(
        &mut txn,
        &TenantChildRow {
          parent_id: parent_org.tenant_id,
          name: String::from("child_org"),
          child_id: child_org.tenant_id,
        },
      )
      .await?;
      UsageDeltaRow::put(
        &mut txn,
        &UsageDeltaRow {
          tenant_id: parent_org.tenant_id,
          subject_kind: 3,
          subject_id: parent_org.tenant_id,
          engine_id: EngineId::MAIL.get(),
          hour_ts: 100,
          obj_cnt: 1,
          byte_cnt: 100,
          req_cnt: 10,
          in_byte: 100,
          out_byte: 200,
          sealed: false,
          lua_cpu_ns: 0,
          writer_epoch: 0,
        },
      )
      .await?;
      UsageDeltaRow::put(
        &mut txn,
        &UsageDeltaRow {
          tenant_id: child_org.tenant_id,
          subject_kind: 3,
          subject_id: child_org.tenant_id,
          engine_id: EngineId::MAIL.get(),
          hour_ts: 100,
          obj_cnt: 1,
          byte_cnt: 200,
          req_cnt: 25,
          in_byte: 300,
          out_byte: 400,
          sealed: false,
          lua_cpu_ns: 0,
          writer_epoch: 0,
        },
      )
      .await?;
      UsageDeltaRow::put(
        &mut txn,
        &UsageDeltaRow {
          tenant_id: sib_org.tenant_id,
          subject_kind: 3,
          subject_id: sib_org.tenant_id,
          engine_id: EngineId::MAIL.get(),
          hour_ts: 100,
          obj_cnt: 1,
          byte_cnt: 999,
          req_cnt: 999,
          in_byte: 999,
          out_byte: 999,
          sealed: false,
          lua_cpu_ns: 0,
          writer_epoch: 0,
        },
      )
      .await?;
      txn.commit().await?;
    }

    let mut parent_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(parent_org, parent_db, parent_admin)?.identity,
    );
    exec(&mut parent_sess, "SELECT anydb.mail_domain_bind('parent.test')").await?;
    exec(&mut parent_sess, "SELECT anydb.mail_quota_group_set('parent_grp', 10, 5, 5)").await?;

    let mut child_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(child_org, child_db, child_admin)?.identity,
    );
    let mut sib_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(sib_org, sib_db, sib_admin)?.identity,
    );

    // Parent sees both parent (10) + child (25) traffic = 35, never sibling (999).
    let p_traffic = exec(&mut parent_sess, "SELECT sum(req_cnt) FROM anydb.mail_traffic_daily").await?;
    assert_eq!(cell(&p_traffic, 0, 0), "35");

    // Child sees ONLY child traffic (25) and zero parent domains.
    let c_traffic = exec(&mut child_sess, "SELECT sum(req_cnt) FROM anydb.mail_traffic_hourly").await?;
    assert_eq!(cell(&c_traffic, 0, 0), "25");
    let c_doms = exec(&mut child_sess, "SELECT count(*) FROM anydb.mail_domain").await?;
    assert_eq!(cell(&c_doms, 0, 0), "0");
    let c_qg = exec(&mut child_sess, "SELECT count(*) FROM anydb.mail_quota_group").await?;
    assert_eq!(cell(&c_qg, 0, 0), "0");

    // Sibling sees zero parent domains and ONLY its own traffic (999).
    let s_doms = exec(&mut sib_sess, "SELECT count(*) FROM anydb.mail_domain").await?;
    assert_eq!(cell(&s_doms, 0, 0), "0");
    let s_qg = exec(&mut sib_sess, "SELECT count(*) FROM anydb.mail_quota_group").await?;
    assert_eq!(cell(&s_qg, 0, 0), "0");
    let s_traffic = exec(&mut sib_sess, "SELECT sum(req_cnt) FROM anydb.mail_traffic_hourly").await?;
    assert_eq!(cell(&s_traffic, 0, 0), "999");

    // Root superuser is permitted to bypass email verification via pre_verified => true.
    let (root_org, root_db, root_role) = engine
      .seed("root", "root_db", "root_admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &root_org, root_org.created_ms).await?;
    let mut root_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(root_org, root_db, root_role)?.identity,
    );
    let root_pre = exec(
      &mut root_sess,
      "SELECT anydb.mail_forward_dest_set('idever@googlegroups.com', pre_verified => true)::text",
    )
    .await?;
    assert!(cell(&root_pre, 0, 0).contains("\"verify_state\":1"));
    let root_dests = exec(
      &mut root_sess,
      "SELECT verify_state, admin_bypass FROM anydb.mail_forward_dest WHERE dest_norm = 'idever@googlegroups.com'",
    )
    .await?;
    assert_eq!(cell(&root_dests, 0, 0), "1");
    assert_eq!(cell(&root_dests, 0, 1), "t");

    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[path = "em1_06/route_cycle.rs"]
mod route_cycle;
