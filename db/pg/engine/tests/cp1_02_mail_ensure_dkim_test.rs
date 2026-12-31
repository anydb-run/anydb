//! Integration tests for `anydb.mail_dkim_ensure` SQL control-plane functions (`CP1_02`).

use core::{future::Future, pin::Pin};
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, MailDkimEnsureBridge, MailResult, PgModule, QueryOutcome,
  auth::try_auth_lookup,
};
use anydb_rel_sys::GlobalNameRow;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{TEST_MAIL_TABLE_LI, seed_mock_tenant_row};
use simple::{exec, try_exec};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[derive(Default)]
struct FakeDkimState {
  created: bool,
  warmup: bool,
}

struct FakeDkimBridge {
  state: Rc<RefCell<FakeDkimState>>,
}

impl FakeDkimBridge {
  fn new() -> (Self, Rc<RefCell<FakeDkimState>>) {
    let state = Rc::new(RefCell::new(FakeDkimState::default()));
    (
      Self {
        state: Rc::clone(&state),
      },
      state,
    )
  }
}

impl MailDkimEnsureBridge for FakeDkimBridge {
  fn ensure_dkim<'a>(
    &'a self,
    tenant_id: TenantId,
    domain: &'a str,
    include_warmup: bool,
    _caller_is_admin: bool,
  ) -> Pin<Box<dyn Future<Output = MailResult<String>> + 'a>> {
    Box::pin(async move {
      let mut state = self.state.borrow_mut();
      let created = !state.created;
      state.created = true;
      let mut slots = vec![format!(
        "{{\"slot\":0,\"selector\":\"s1\",\"state\":2,\"generation\":1,\"host\":\"s1._domainkey.{domain}\",\"txt\":\"v=DKIM1; k=rsa; p=FAKEPUBLICKEY\"}}"
      )];
      if include_warmup && state.warmup {
        slots.push(format!(
          "{{\"slot\":1,\"selector\":\"s2\",\"state\":1,\"generation\":2,\"host\":\"s2._domainkey.{domain}\",\"txt\":\"v=DKIM1; k=rsa; p=FAKEWARMUPKEY\"}}"
        ));
      }
      Ok(format!(
        "{{\"ok\":true,\"domain\":\"{domain}\",\"tenant_id\":{},\"domain_id\":1,\"created\":{created},\"slots\":[{}]}}",
        tenant_id.get(),
        slots.join(",")
      ))
    })
  }
}

async fn setup_engine() -> TestResult<Rc<support::MockEngine>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok(engine)
}

async fn seed_global_domain_claim(
  engine: &support::MockEngine,
  tid: TenantId,
  name: &str,
  subject_id: u64,
) -> TestResult {
  let mut txn = engine
    .rel_catalog()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      GlobalNameRow::TABLE,
    )
    .await?;
  GlobalNameRow::put(
    &mut txn,
    &GlobalNameRow {
      kind: 1,
      engine_id: EngineId::MAIL.get(),
      name: name.to_owned(),
      tenant_id: tid.get(),
      subject_id,
    },
  )
  .await?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn mail_dkim_ensure_sql_contract_over_bridge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org_a, db_a, alice) = engine
      .seed(
        "dkim_org_a",
        "dkim_db_a",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org_a, base_ms).await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("missing tid_a")?;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, alice)?.identity,
    );
    let (org_b, db_b, bob) = engine
      .seed("dkim_org_b", "dkim_db_b", "bob", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org_b, base_ms).await?;
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, bob)?.identity,
    );

    let (bridge, state) = FakeDkimBridge::new();
    engine.set_mail_dkim_bridge(Some(Rc::new(bridge)));

    exec(&mut sess_a, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_bind('dkim.test', 'both')",
    )
    .await?;

    // 1. First ensure creates active s1 and contains no private key material.
    let first = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.mail_dkim_ensure('dkim.test')::text",
      )
      .await?,
      0,
      0,
    );
    assert!(first.contains("\"ok\":true"));
    assert!(first.contains("\"domain\":\"dkim.test\""));
    assert!(first.contains(&format!("\"tenant_id\":{}", tid_a.get())));
    assert!(first.contains("\"domain_id\":1"));
    assert!(first.contains("\"created\":true"));
    assert!(first.contains("\"selector\":\"s1\""));
    assert!(first.contains("\"state\":2"));
    assert!(first.contains("\"host\":\"s1._domainkey.dkim.test\""));
    assert!(first.contains("v=DKIM1;"));
    for forbidden in ["enc_secret", "private_key", "BEGIN", "PRIVATE KEY"] {
      assert!(!first.contains(forbidden), "secret field leaked: {first}");
    }

    // 2. Second ensure is idempotent: created=false and identical TXT material.
    let second = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.mail_dkim_ensure('dkim.test')::text",
      )
      .await?,
      0,
      0,
    );
    assert!(second.contains("\"created\":false"));
    assert_eq!(
      first.replace("\"created\":true", "\"created\":false"),
      second
    );

    // 3. include_warmup exposes the DKIM_WARMUP s2 slot.
    state.borrow_mut().warmup = true;
    let warm = cell(
      &exec(
        &mut sess_a,
        "SELECT anydb.mail_dkim_ensure('dkim.test', include_warmup => true)::text",
      )
      .await?,
      0,
      0,
    );
    assert!(warm.contains("\"created\":false"));
    assert!(warm.contains("\"selector\":\"s2\""));
    assert!(warm.contains("\"state\":1"));
    assert!(warm.contains("\"host\":\"s2._domainkey.dkim.test\""));
    assert!(!warm.contains("enc_secret"));
    assert!(!warm.contains("private_key"));

    // 4. Cross-tenant calls are rejected with SQLSTATE 42501.
    seed_global_domain_claim(&engine, tid_a, "dkim.test", 1).await?;
    let Err(cross) = try_exec(&mut sess_b, "SELECT anydb.mail_dkim_ensure('dkim.test')").await
    else {
      return Err("expected cross-tenant ensure rejection".into());
    };
    assert_eq!(cross.sqlstate, "42501");

    // 5. Unbound domains report a clear domain diagnostic.
    let Err(missing) = try_exec(&mut sess_a, "SELECT anydb.mail_dkim_ensure('missing.test')").await
    else {
      return Err("expected unbound domain rejection".into());
    };
    assert_eq!(missing.sqlstate, "22023");
    assert!(missing.message.contains("not bound"));

    // 6. Unmounted bridge reports explicit 0A000 unavailability.
    engine.set_mail_dkim_bridge(None);
    let Err(no_bridge) = try_exec(&mut sess_a, "SELECT anydb.mail_dkim_ensure('dkim.test')").await
    else {
      return Err("expected unmounted bridge rejection".into());
    };
    assert_eq!(no_bridge.sqlstate, "0A000");

    Ok(())
  }))
}
