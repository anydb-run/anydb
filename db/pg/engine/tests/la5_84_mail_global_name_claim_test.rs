//! LA5_84 regression tests: mail domain global name claims are only created after
//! ownership verification, reject cross-tenant duplicates, and stay idempotent.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use hio::Runtime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{
  TEST_MAIL_TABLE_LI, TestDomainCheckRow, TestDomainCheckRowKey, seed_mock_tenant_row,
};
use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;

/// `GlobalNameRow.kind` tag used by mail domains.
const GLOBAL_NAME_KIND_MAIL_DOMAIN: u8 = 1;
const VERIFY_PENDING: u8 = 0;

fn json_u64(raw: &str, key: &str) -> Option<u64> {
  let needle = format!("\"{key}\":");
  let start = raw.find(&needle)? + needle.len();
  let digits: String = raw[start..]
    .chars()
    .take_while(char::is_ascii_digit)
    .collect();
  digits.parse().ok()
}

/// Reads back the global name claim row owned by the given mail domain name.
async fn read_global_domain_claim(
  engine: &support::MockEngine,
  name: &str,
) -> Result<Option<GlobalNameRow>, Box<dyn error::Error>> {
  let txn = engine
    .rel_catalog()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      GlobalNameRow::TABLE,
    )
    .await?;
  let key = GlobalNameRowKey {
    kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
    engine_id: EngineId::MAIL.get(),
    name: name.to_owned(),
  };
  let row = GlobalNameRow::get(&txn, &key).await?;
  let _ = txn.rollback().await;
  Ok(row)
}

/// Marks the DNS ownership probe as passed so the verification flow claims the global name.
async fn mark_domain_check_verified(
  engine: &support::MockEngine,
  tid: TenantId,
  domain_id: u64,
) -> TestResult {
  let mut txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestDomainCheckRow::TABLE,
    )
    .await?;
  let key = TestDomainCheckRowKey {
    tenant_id: tid.get(),
    domain_id,
  };
  let mut chk = TestDomainCheckRow::get(&txn, &key)
    .await?
    .ok_or("missing mail_domain_check row")?;
  chk.ownership_ok = true;
  chk.mx_ok = true;
  TestDomainCheckRow::put(&mut txn, &chk).await?;
  txn.commit().await?;
  Ok(())
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

/// Asserts a fresh bind leaves the receive verification state pending.
fn assert_pending_bind(out: &QueryOutcome) -> TestResult {
  let state = json_u64(&cell(out, 0, 0), "recv_verify_state").ok_or("missing recv_verify_state")?;
  if state != u64::from(VERIFY_PENDING) {
    return Err(format!("bind must leave recv_verify_state pending, saw {state}").into());
  }
  Ok(())
}

async fn setup_engine() -> Result<Rc<support::MockEngine>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok(engine)
}

#[test]
fn gv3_50_global_name_conflict_is_explicit() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org_a, db_a, role_a) = engine
      .seed(
        "gv3_50_global_a",
        "db_a",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("gv3_50_global_b", "db_b", "bob", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org_a, base_ms).await?;
    seed_mock_tenant_row(&engine, &org_b, base_ms).await?;
    let tenant_id_a = org_a.tenant_id;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, role_a)?.identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, role_b)?.identity,
    );
    exec(&mut sess_a, "SELECT anydb.mail_enable()").await?;
    exec(&mut sess_b, "SELECT anydb.mail_enable()").await?;
    let tid_a = TenantId::new(tenant_id_a).ok_or("missing tenant id")?;

    // A fresh bind only puts the domain into the pending-verification state, so the global
    // name must still be unclaimed at this point.
    let bind_a = exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_bind('claimed.example', 'recv_only')",
    )
    .await?;
    assert_pending_bind(&bind_a)?;
    let domain_id_a = json_u64(&cell(&bind_a, 0, 0), "domain_id").ok_or("missing domain_id")?;
    assert!(
      read_global_domain_claim(&engine, "claimed.example")
        .await?
        .is_none(),
      "pending bind must not create a global name claim"
    );

    // Finish the ownership verification so tenant A actually owns the global name record.
    mark_domain_check_verified(&engine, tid_a, domain_id_a).await?;
    exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_verify('claimed.example')",
    )
    .await?;
    let claimed = read_global_domain_claim(&engine, "claimed.example")
      .await?
      .ok_or("verified domain must claim the global name")?;
    assert_eq!(claimed.tenant_id, tenant_id_a);
    assert_eq!(claimed.subject_id, domain_id_a);

    // With a real claim in place, a second tenant binding the same name is rejected.
    let Err(diag) = try_exec(
      &mut sess_b,
      "SELECT anydb.mail_domain_bind('claimed.example', 'recv_only')",
    )
    .await
    else {
      return Err("cross-tenant duplicate domain must be rejected".into());
    };
    assert_eq!(diag.sqlstate, "42501");
    assert_eq!(
      read_global_domain_claim(&engine, "claimed.example").await?,
      Some(claimed.clone()),
      "rejected bind must leave the existing claim untouched"
    );

    // Repeating bind and verification as the owning tenant stays idempotent.
    exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_bind('claimed.example', 'recv_only')",
    )
    .await?;
    let _ = try_set_wall_clock_us((base_ms + 65_000) * 1000);
    exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_verify('claimed.example')",
    )
    .await?;
    assert_eq!(
      read_global_domain_claim(&engine, "claimed.example").await?,
      Some(claimed),
      "owning tenant repeat must keep the same global claim"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv3_50_pending_domains_do_not_claim_global_name() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org_a, db_a, role_a) = engine
      .seed(
        "gv3_50_pending_a",
        "db_a",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("gv3_50_pending_b", "db_b", "bob", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org_a, base_ms).await?;
    seed_mock_tenant_row(&engine, &org_b, base_ms).await?;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, role_a)?.identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, role_b)?.identity,
    );
    exec(&mut sess_a, "SELECT anydb.mail_enable()").await?;
    exec(&mut sess_b, "SELECT anydb.mail_enable()").await?;

    // Both tenants stay in the pending-verification state, which must never produce a
    // global name claim for either of them.
    let bind_a = exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_bind('pending.example', 'recv_only')",
    )
    .await?;
    assert_pending_bind(&bind_a)?;
    let bind_b = exec(
      &mut sess_b,
      "SELECT anydb.mail_domain_bind('pending.example', 'recv_only')",
    )
    .await?;
    assert_pending_bind(&bind_b)?;
    assert!(
      read_global_domain_claim(&engine, "pending.example")
        .await?
        .is_none(),
      "pending domains must not claim the global name"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
