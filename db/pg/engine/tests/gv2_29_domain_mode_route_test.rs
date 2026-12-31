//! Regression tests for `GV2_29`: unified `bind_domain`/`set_domain_mode`
//! gate recomputation and verify-queue rescheduling, plus strict `ROUTE_CATCH_ALL`
//! pattern validation and normalization.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_rel_sys::TenantChildRow;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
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
  TEST_MAIL_TABLE_LI, TestAccountRow, TestAccountRowKey, TestDomainCheckRow, TestDomainCheckRowKey,
  TestForwardDestRow, TestMailDomainRow, TestMailDomainRowKey, TestQuotaGroupMemberRow,
  TestQuotaGroupMemberRowKey, TestRouteRuleRow, TestRouteRuleRowKey, TestVerifyQueueRow,
  TestVerifyQueueRowKey, seed_mock_tenant_row,
};
use mail_seed::seed_forward_token;
use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;

const VERIFY_PENDING: u8 = 0;
const VERIFY_VERIFIED: u8 = 1;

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
fn domain_mode_transition_updates_gates_and_reschedules_verify_queue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;

    let (org, db, admin) = engine
      .seed(
        "gv2_29_dom_org",
        "db_main",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)
        .map_err(|err| err.to_string())?
        .identity,
    );

    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('gv229.example', 'both')",
    )
    .await?;

    let domain_id = 1_u64;
    let bucket_id = verify_queue_bucket(domain_id);
    let initial_due = base_ms + 60_000;
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDomainCheckRow::TABLE,
        )
        .await?;
      let mut chk = TestDomainCheckRow::get(
        &txn,
        &TestDomainCheckRowKey {
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?
      .ok_or("domain check row")?;
      chk.recv_verify_state = VERIFY_VERIFIED;
      chk.recv_gate_ok = true;
      chk.send_verify_state = VERIFY_VERIFIED;
      chk.send_gate_ok = true;
      chk.ownership_ok = true;
      chk.mx_ok = true;
      chk.spf_ok = true;
      chk.dmarc_ok = true;
      chk.dkim_s1_ok = true;
      TestDomainCheckRow::put(&mut txn, &chk).await?;
      txn.commit().await?;
    }

    // 1. `both -> recv_only` via `set_domain_mode` clears `send_gate_ok` immediately.
    let mode_out = exec(
      &mut sess,
      "SELECT anydb.mail_domain_mode_set('gv229.example', 'recv_only')::text",
    )
    .await?;
    let mode_json = cell(&mode_out, 0, 0);
    assert!(mode_json.contains("\"recv_gate_ok\":true"));
    assert!(mode_json.contains("\"send_gate_ok\":false"));
    {
      let txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDomainCheckRow::TABLE,
        )
        .await?;
      let chk = TestDomainCheckRow::get(
        &txn,
        &TestDomainCheckRowKey {
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?
      .ok_or("domain check row")?;
      assert!(chk.recv_gate_ok);
      assert!(!chk.send_gate_ok);
      let _ = txn.rollback().await;
    }

    // 2. `both -> recv_only` via `bind_domain` also recomputes `send_gate_ok = false`.
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('gv229.example', 'both')",
    )
    .await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('gv229.example', 'recv_only')",
    )
    .await?;
    {
      let txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDomainCheckRow::TABLE,
        )
        .await?;
      let chk = TestDomainCheckRow::get(
        &txn,
        &TestDomainCheckRowKey {
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?
      .ok_or("domain check row")?;
      assert!(chk.recv_gate_ok);
      assert!(!chk.send_gate_ok);
      let _ = txn.rollback().await;
    }

    // 3. `recv_only -> both` with unverified send direction and a distant 24h queue entry
    //    must shorten `next_check_ms` and move the `mail_verify_queue` row forward.
    let distant_due = base_ms + 24 * 3_600 * 1000;
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDomainCheckRow::TABLE,
        )
        .await?;
      let mut chk = TestDomainCheckRow::get(
        &txn,
        &TestDomainCheckRowKey {
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?
      .ok_or("domain check row")?;
      chk.send_verify_state = VERIFY_PENDING;
      chk.send_gate_ok = false;
      chk.spf_ok = false;
      chk.dmarc_ok = false;
      chk.dkim_s1_ok = false;
      chk.next_check_ms = distant_due;
      TestDomainCheckRow::put(&mut txn, &chk).await?;
      let _ = TestVerifyQueueRow::remove(
        &mut txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: initial_due,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await;
      TestVerifyQueueRow::put(
        &mut txn,
        &TestVerifyQueueRow {
          bucket_id,
          due_ms: distant_due,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      txn.commit().await?;
    }

    exec(
      &mut sess,
      "SELECT anydb.mail_domain_mode_set('gv229.example', 'both')",
    )
    .await?;
    {
      let txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDomainCheckRow::TABLE,
        )
        .await?;
      let chk = TestDomainCheckRow::get(
        &txn,
        &TestDomainCheckRowKey {
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?
      .ok_or("domain check row")?;
      assert_eq!(chk.next_check_ms, base_ms + 60_000);
      assert!(!chk.send_gate_ok);
      assert!(chk.recv_gate_ok);
      let stale_q = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: distant_due,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      assert!(stale_q.is_none());
      let fresh_q = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: chk.next_check_ms,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      assert!(fresh_q.is_some());
      let _ = txn.rollback().await;
    }

    // Verify `bind_domain` from `recv_only -> both` likewise reschedules `mail_verify_queue`.
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_mode_set('gv229.example', 'recv_only')",
    )
    .await?;
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDomainCheckRow::TABLE,
        )
        .await?;
      let mut chk = TestDomainCheckRow::get(
        &txn,
        &TestDomainCheckRowKey {
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?
      .ok_or("domain check row")?;
      let prev_due = chk.next_check_ms;
      chk.next_check_ms = distant_due;
      TestDomainCheckRow::put(&mut txn, &chk).await?;
      let _ = TestVerifyQueueRow::remove(
        &mut txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: prev_due,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await;
      TestVerifyQueueRow::put(
        &mut txn,
        &TestVerifyQueueRow {
          bucket_id,
          due_ms: distant_due,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      txn.commit().await?;
    }
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('gv229.example', 'both')",
    )
    .await?;
    {
      let txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestDomainCheckRow::TABLE,
        )
        .await?;
      let chk = TestDomainCheckRow::get(
        &txn,
        &TestDomainCheckRowKey {
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?
      .ok_or("domain check row")?;
      assert_eq!(chk.next_check_ms, base_ms + 60_000);
      assert!(
        TestVerifyQueueRow::get(
          &txn,
          &TestVerifyQueueRowKey {
            bucket_id,
            due_ms: distant_due,
            tenant_id: tid.get(),
            domain_id,
          },
        )
        .await?
        .is_none()
      );
      assert!(
        TestVerifyQueueRow::get(
          &txn,
          &TestVerifyQueueRowKey {
            bucket_id,
            due_ms: chk.next_check_ms,
            tenant_id: tid.get(),
            domain_id,
          },
        )
        .await?
        .is_some()
      );
      let _ = txn.rollback().await;
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn catch_all_route_rejects_invalid_pattern_and_normalizes_to_star() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;

    let (org, db, admin) = engine
      .seed("gv2_29_rt_org", "db_main", "admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)
        .map_err(|err| err.to_string())?
        .identity,
    );

    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('route229.example', 'recv_only')",
    )
    .await?;

    for bad_pattern in ["foo", "user@route229.example", "*extra"] {
      let sql = format!(
        "SELECT anydb.mail_route_set('route229.example', 99, 'catch_all', '{bad_pattern}', 'discard', '')"
      );
      let err = try_exec(&mut sess, &sql).await.unwrap_err();
      assert_eq!(err.sqlstate, "22023");
    }

    let empty_out = exec(
      &mut sess,
      "SELECT anydb.mail_route_set('route229.example', 90, 'catch_all', '', 'discard', '')::text",
    )
    .await?;
    assert!(cell(&empty_out, 0, 0).contains("\"match_pattern\":\"*\""));

    let at_out = exec(
      &mut sess,
      "SELECT anydb.mail_route_set('route229.example', 91, 'catch_all', ' @ ', 'reject', 'blocked')::text",
    )
    .await?;
    assert!(cell(&at_out, 0, 0).contains("\"match_pattern\":\"*\""));

    {
      let txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestRouteRuleRow::TABLE,
        )
        .await?;
      let r1 = TestRouteRuleRow::get(
        &txn,
        &TestRouteRuleRowKey {
          tenant_id: tid.get(),
          domain_id: 1,
          priority: 90,
          rule_id: 1,
        },
      )
      .await?
      .ok_or("rule 1")?;
      let r2 = TestRouteRuleRow::get(
        &txn,
        &TestRouteRuleRowKey {
          tenant_id: tid.get(),
          domain_id: 1,
          priority: 91,
          rule_id: 2,
        },
      )
      .await?
      .ok_or("rule 2")?;
      assert_eq!(r1.match_pattern, "*");
      assert_eq!(r2.match_pattern, "*");
      let _ = txn.rollback().await;
    }

    // Forward destinations pointing back at the tenant's own mail domain are rejected as
    // self-loops before any forward destination row is written.
    let self_loop_err = try_exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('wild@route229.example')",
    )
    .await
    .unwrap_err();
    assert_eq!(self_loop_err.sqlstate, "22023");

    // Legacy pending row predating the self-loop guard, seeded directly so that the verified
    // destination stays available for the route cycle check below.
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
      TestForwardDestRow::put(
        &mut txn,
        &TestForwardDestRow {
          tenant_id: tid.get(),
          dest_norm: String::from("wild@route229.example"),
          dest_id: 1,
          verify_state: 0,
          token_expires_ms: base_ms + 300_000,
          last_sent_ms: base_ms,
          created_ms: base_ms,
          updated_ms: base_ms,
          ..TestForwardDestRow::default()
        },
      )
      .await?;
      txn.commit().await?;
    }
    seed_forward_token(
      &engine,
      tid,
      "wild@route229.example",
      b"gv229-tok",
      base_ms + 300_000,
    )
    .await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_verify('wild@route229.example', 'gv229-tok')",
    )
    .await?;
    // A verified forward destination targeted back at the same domain must still trigger the
    // 55000 cycle check when catch_all is passed as `@` (normalized to `*`).
    let cycle_err = try_exec(
      &mut sess,
      "SELECT anydb.mail_route_set('route229.example', 95, 'catch_all', '@', 'forward', 'wild@route229.example')",
    )
    .await
    .unwrap_err();
    assert_eq!(cycle_err.sqlstate, "55000");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn assign_quota_group_rejects_cross_tenant_without_parent_orphan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;

    let (parent_org, parent_db, parent_admin) = engine
      .seed(
        "gv2_29_parent",
        "db_parent",
        "p_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &parent_org, base_ms).await?;
    let (child_org, child_db, child_admin) = engine
      .seed(
        "gv2_29_child",
        "db_child",
        "c_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &child_org, base_ms).await?;
    let parent_tid = TenantId::new(parent_org.tenant_id).ok_or("missing parent_tid")?;
    let child_tid = TenantId::new(child_org.tenant_id).ok_or("missing child_tid")?;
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
          parent_id: parent_tid.get(),
          name: String::from("gv2_29_child"),
          child_id: child_tid.get(),
        },
      )
      .await?;
      txn.commit().await?;
    }

    let mut parent_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(parent_org, parent_db, parent_admin)
        .map_err(|err| err.to_string())?
        .identity,
    );
    exec(&mut parent_sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut parent_sess,
      "SELECT anydb.mail_quota_group_set('starter', 100, 10485760, 50, 10)",
    )
    .await?;

    let mut child_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(child_org, child_db, child_admin)
        .map_err(|err| err.to_string())?
        .identity,
    );
    exec(&mut child_sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut child_sess,
      "SELECT anydb.mail_domain_bind('child229.example', 'recv_only')",
    )
    .await?;
    exec(
      &mut child_sess,
      "SELECT anydb.mail_account_set('child229.example', 'box', 'child-pass', true, true, true)",
    )
    .await?;

    // Cross-tenant tenant-level assignment (`member_kind = 1, member_id = child_tid`)
    // must be rejected with 42501 and must never write an orphan row into parent shard.
    let cross_sql = format!(
      "SELECT anydb.mail_quota_group_assign(1::int4, {}::int8, 'starter')",
      child_tid.get()
    );
    let err = try_exec(&mut parent_sess, &cross_sql).await.unwrap_err();
    assert_eq!(err.sqlstate, "42501");

    // Cross-tenant domain/account ids and domain-name targets must also be rejected without
    // writing rows into the parent shard or mutating the child's domain row.
    for sql in [
      "SELECT anydb.mail_quota_group_assign(3::int4, 1::int8, 'starter')",
      "SELECT anydb.mail_quota_group_assign(2::int4, 1::int8, 'starter')",
      "SELECT anydb.mail_quota_group_assign('child229.example', 'starter')",
    ] {
      let err = try_exec(&mut parent_sess, sql).await.unwrap_err();
      assert_eq!(err.sqlstate, "22023");
    }

    {
      let txn = engine
        .rel_catalog()
        .begin(
          parent_tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestQuotaGroupMemberRow::TABLE,
        )
        .await?;
      for member_kind in [1_u8, 2_u8, 3_u8] {
        let member_id = if member_kind == 1 { child_tid.get() } else { 1 };
        let orphan_in_parent = TestQuotaGroupMemberRow::get(
          &txn,
          &TestQuotaGroupMemberRowKey {
            tenant_id: parent_tid.get(),
            member_kind,
            member_id,
          },
        )
        .await?;
        assert!(orphan_in_parent.is_none());
      }
      let row_in_child = TestQuotaGroupMemberRow::get(
        &txn,
        &TestQuotaGroupMemberRowKey {
          tenant_id: child_tid.get(),
          member_kind: 1,
          member_id: child_tid.get(),
        },
      )
      .await?;
      assert!(row_in_child.is_none());
      let _ = txn.rollback().await;
    }
    {
      let txn = engine
        .rel_catalog()
        .begin(
          child_tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestMailDomainRow::TABLE,
        )
        .await?;
      let child_dom = TestMailDomainRow::get(
        &txn,
        &TestMailDomainRowKey {
          tenant_id: child_tid.get(),
          domain_id: 1,
        },
      )
      .await?
      .ok_or("child domain")?;
      assert_eq!(child_dom.quota_group_id, 0);
      let child_acct = TestAccountRow::get(
        &txn,
        &TestAccountRowKey {
          tenant_id: child_tid.get(),
          account_id: 1,
        },
      )
      .await?
      .ok_or("child account")?;
      assert_eq!(child_acct.domain_id, 1);
      let _ = txn.rollback().await;
    }

    // Assigning caller's own tenant succeeds and writes only into caller's own shard.
    let own_sql = format!(
      "SELECT anydb.mail_quota_group_assign(1::int4, {}::int8, 'starter')",
      parent_tid.get()
    );
    exec(&mut parent_sess, &own_sql).await?;
    {
      let txn = engine
        .rel_catalog()
        .begin(
          parent_tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestQuotaGroupMemberRow::TABLE,
        )
        .await?;
      let own_row = TestQuotaGroupMemberRow::get(
        &txn,
        &TestQuotaGroupMemberRowKey {
          tenant_id: parent_tid.get(),
          member_kind: 1,
          member_id: parent_tid.get(),
        },
      )
      .await?;
      assert!(own_row.is_some_and(|r| r.group_id == 1));
      let _ = txn.rollback().await;
    }

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
