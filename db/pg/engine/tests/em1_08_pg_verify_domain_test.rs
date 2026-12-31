//! Integration tests for `EM1_08`: `anydb.mail_domain_verify` immediate queue scheduling
//! (`due_ms <= now_ms`), atomic 16-bucket queue movement, `VERIFY_EXPIRED` revival,
//! lease clearing, and manual cooldown / hourly quota alignment.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{
  TEST_MAIL_TABLE_LI, TestDomainCheckRow, TestDomainCheckRowKey, TestVerifyQueueRow,
  TestVerifyQueueRowKey,
};
use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;

const VERIFY_PENDING: u8 = 0;
const VERIFY_VERIFIED: u8 = 1;
const VERIFY_EXPIRED: u8 = 4;
const TRIGGER_KIND_MANUAL: u8 = 2;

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
fn pg_verify_domain_schedules_immediate_queue_claim_revives_expired_and_enforces_limits()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org, db, admin) = engine
      .seed("em108_org", "main", "admin", TimeoutCeiling::default())
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin).expect("auth").identity,
    );

    // 1. bind_domain schedules initial check +60s in the 16-bucket queue.
    let bind_out = exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('em108.example', 'recv_only')::text",
    )
    .await?;
    assert!(cell(&bind_out, 0, 0).contains("\"domain\":\"em108.example\""));
    let domain_id = 1_u64;
    let bucket_id = verify_queue_bucket(domain_id);
    let initial_due = base_ms + 60_000;

    let bound_due = {
      let txn = engine
        .rel_catalog()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestVerifyQueueRow::TABLE,
        )
        .await?;
      let chk_init = TestDomainCheckRow::get(
        &txn,
        &TestDomainCheckRowKey {
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?
      .ok_or("missing check row")?;
      let bound_due = chk_init.next_check_ms;
      assert!(bound_due >= initial_due && bound_due <= initial_due + 10_000);
      let q_init = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: bound_due,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      assert!(q_init.is_some());
      let _ = txn.rollback().await;
      bound_due
    };

    // 2. Manual `anydb.mail_domain_verify` must atomically move the queue entry to `<= now_ms`
    //    so background `claim_due_verify_queue` picks it up immediately instead of waiting +5m.
    let t1_ms = base_ms + 5_000;
    let _ = try_set_wall_clock_us(t1_ms * 1000);
    let v1 = exec(
      &mut sess,
      "SELECT anydb.mail_domain_verify('em108.example')::text",
    )
    .await?;
    let v1_txt = cell(&v1, 0, 0);
    assert!(v1_txt.contains("\"followup_remaining\":3"));
    assert!(v1_txt.contains("\"manual_refresh_remaining\":2"));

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
      .ok_or("missing check row")?;
      assert!(chk.next_check_ms > 0 && chk.next_check_ms <= t1_ms);
      assert_eq!(chk.last_trigger_kind, TRIGGER_KIND_MANUAL);
      assert_eq!(chk.lease_owner, 0);
      assert_eq!(chk.lease_until_ms, 0);

      let old_q = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: bound_due,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      assert!(old_q.is_none());

      let immediate_q = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: chk.next_check_ms,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      assert!(immediate_q.is_some());
      let _ = txn.rollback().await;
    }

    // 3. Cooldown rejects immediate retry within 60s with SQLSTATE 54000.
    let cool_err = try_exec(
      &mut sess,
      "SELECT anydb.mail_domain_verify('em108.example')",
    )
    .await
    .unwrap_err();
    assert_eq!(cool_err.sqlstate, "54000");

    // 4. Even when gates are already green and a lease was held, `anydb.mail_domain_verify` clears
    //    the lease and schedules `due_ms <= now_ms` (never pushing +6h/+24h ahead in SQL).
    let ready_due = t1_ms + 21_600_000;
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
      .ok_or("missing check row")?;
      let prev_due = chk.next_check_ms;
      chk.ownership_ok = true;
      chk.mx_ok = true;
      chk.recv_verify_state = VERIFY_VERIFIED;
      chk.recv_gate_ok = true;
      chk.lease_owner = 99;
      chk.lease_until_ms = t1_ms + 120_000;
      chk.next_check_ms = ready_due;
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
          due_ms: ready_due,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      txn.commit().await?;
    }

    let t2_ms = t1_ms + 65_000;
    let _ = try_set_wall_clock_us(t2_ms * 1000);
    let v2 = exec(
      &mut sess,
      "SELECT anydb.mail_domain_verify('em108.example')::text",
    )
    .await?;
    assert!(cell(&v2, 0, 0).contains("\"followup_remaining\":0"));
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
      .ok_or("missing check row")?;
      assert!(chk.next_check_ms > 0 && chk.next_check_ms <= t2_ms);
      assert_eq!(chk.lease_owner, 0);
      assert_eq!(chk.lease_until_ms, 0);
      let stale_ready_q = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: ready_due,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      assert!(stale_ready_q.is_none());
      let immediate_q = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: chk.next_check_ms,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      assert!(immediate_q.is_some());
      let _ = txn.rollback().await;
    }

    // 5. Reviving a `VERIFY_EXPIRED` (`next_check_ms == 0`, zero queue entry) domain puts it back
    //    into `VERIFY_PENDING` and inserts a `<= now_ms` due entry in `mail_verify_queue`.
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
      .ok_or("missing check row")?;
      let prev_due = chk.next_check_ms;
      chk.recv_verify_state = VERIFY_EXPIRED;
      chk.recv_gate_ok = false;
      chk.ownership_ok = false;
      chk.mx_ok = false;
      chk.next_check_ms = 0;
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
      txn.commit().await?;
    }

    let t3_ms = t2_ms + 65_000;
    let _ = try_set_wall_clock_us(t3_ms * 1000);
    let v3 = exec(
      &mut sess,
      "SELECT anydb.mail_domain_verify('em108.example')::text",
    )
    .await?;
    assert!(cell(&v3, 0, 0).contains("\"recv_verify_state\":0"));
    assert!(cell(&v3, 0, 0).contains("\"manual_refresh_remaining\":0"));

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
      .ok_or("missing check row")?;
      assert_eq!(chk.recv_verify_state, VERIFY_PENDING);
      assert_eq!(chk.manual_refresh_cnt, 3);
      assert!(chk.next_check_ms > 0 && chk.next_check_ms <= t3_ms);
      let revived_q = TestVerifyQueueRow::get(
        &txn,
        &TestVerifyQueueRowKey {
          bucket_id,
          due_ms: chk.next_check_ms,
          tenant_id: tid.get(),
          domain_id,
        },
      )
      .await?;
      assert!(revived_q.is_some());
      let _ = txn.rollback().await;
    }

    // 6. 4th call inside 1h window is blocked by per-domain hourly quota (3/h).
    let t4_ms = t3_ms + 65_000;
    let _ = try_set_wall_clock_us(t4_ms * 1000);
    let quota_err = try_exec(
      &mut sess,
      "SELECT anydb.mail_domain_verify('em108.example')",
    )
    .await
    .unwrap_err();
    assert_eq!(quota_err.sqlstate, "54000");

    Ok::<(), Box<dyn error::Error>>(())
  }))
}
