//! Cross-engine single principal, `anydb.resource` isolation, triggers, and custom `EngineAdapterSpi` E2E tests.

use std::{rc::Rc, thread};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{EmbedSqlSession, PgEngineAdapter, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_tenant::{
  AuthSession, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineAuthSpi,
  EngineHub, EngineLoginReq, EventScope, ProvisionReq, ProvisionRes, RetireReq, TenantErr,
  TenantResult as SpiResult, TriggerCtx,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_srv::server::engine_hub::node_engine_hub;
use anydb_tenant::{RESOURCE_ACTIVE, ResourceArgs, RuleArgs};
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime};
use hio_exec::cold_pin;
use hio_sync::AbortSource;

use super::{split_engine, support};

const CUSTOM_ENGINE_ID: EngineId = EngineId::new(42);
const TEST_STACK_BYTE: usize = 16 * 1024 * 1024;

fn run_with_stack<F>(name: &str, f: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  thread::Builder::new()
    .name(String::from(name))
    .stack_size(TEST_STACK_BYTE)
    .spawn(f)
    .map_err(|err| message(format!("spawn test thread {name}: {err}")))?
    .join()
    .map_err(|_| message(format!("test thread {name} panicked")))?
    .map_err(message)
}

#[derive(Debug, Clone, Copy, Default)]
struct CustomExtAdapter;

impl EngineAdapterSpi for CustomExtAdapter {
  const ENGINE_ID: EngineId = CUSTOM_ENGINE_ID;
  const ENGINE_NAME: &'static str = "custom_ext";
  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }
  fn validate_resource_name(name: &str) -> SpiResult<()> {
    if name.len() < 3 || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
      return Err(TenantErr::InvalidResourceName(name.into()));
    }
    Ok(())
  }
  fn parse_config(bytes: &[u8]) -> SpiResult<Vec<u8>> {
    if bytes.len() > 1024 {
      return Err(TenantErr::InvalidConfig("custom config > 1 KiB".into()));
    }
    Ok(bytes.to_vec())
  }
  fn encode_credential(kind: u8, bytes: &[u8]) -> SpiResult<CredentialPayload> {
    if bytes.is_empty() {
      return Err(TenantErr::InvalidCredential);
    }
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }
  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }
  async fn retire(&self, _req: &RetireReq) -> SpiResult<()> {
    Ok(())
  }
}

async fn run_sql(
  session: &mut support::MockSession,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (String, String)> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| (diag.sqlstate.to_owned(), diag.message.to_string()))?;
  match out_li.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => Ok(
      batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|col| col.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
            .collect()
        })
        .collect(),
    ),
    _ => Ok(Vec::new()),
  }
}

async fn exec_rows(
  session: &mut support::MockSession,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, VerifyError> {
  run_sql(session, sql)
    .await
    .map_err(|(state, msg)| message(format!("sql `{sql}` failed ({state}): {msg}")))
}

async fn register_pg_trigger_rule(
  engine: &support::MockEngine,
  tenant_id: u64,
  adm_id: u64,
  max_depth: u8,
) -> Result<u64, VerifyError> {
  let tid = TenantId::new(tenant_id).ok_or_else(|| message("zero tenant id"))?;
  let plane = engine.tenant_plane();
  plane
    .prepare_tenant(tid)
    .await
    .map_err(|err| message(format!("prepare tenant: {err}")))?;
  let caller = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(adm_id).ok_or_else(|| message("adm principal id"))?,
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  plane
    .register_rule(&RuleArgs {
      caller: &caller,
      scope: EventScope::SelfOnly,
      engine_id: EngineId::PG,
      source_pattern: "pg/trig_items",
      target_fn_path: "/s14/hook",
      max_attempts: 1,
      base_backoff_ms: 100,
      max_depth,
      is_alert_rule: false,
    })
    .await
    .map(|rule| rule.rule_id)
    .map_err(|err| message(format!("register trigger rule: {err}")))
}

#[test]
fn s14_cross_engine_single_principal_and_pg_s3_resource_isolation() -> TestResult {
  run_with_stack("s14_cross_engine_isolation", || {
    let rt = mock_runtime().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
    let (engine, _cluster) = split_engine()?;
    let plane = engine.tenant_plane();
    plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .map_err(|err| message(err.to_string()))?;
    let (org_a, db_a, adm_a) = engine
      .seed("s14-alpha", "db_a", "adm_a", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, adm_b) = engine
      .seed("s14-beta", "db_b", "adm_b", TimeoutCeiling::default())
      .await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or_else(|| message("tid a"))?;
    let tid_b = TenantId::new(org_b.tenant_id).ok_or_else(|| message("tid b"))?;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a, adm_a.clone())
        .map_err(|err| message(err.to_string()))?
        .identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b.clone(), db_b, adm_b.clone())
        .map_err(|err| message(err.to_string()))?
        .identity,
    );
    let caller_of = |tid: TenantId, pid: u64| -> Result<AuthSession, VerifyError> {
      Ok(AuthSession {
        tenant_id: tid,
        principal_id: PrincipalId::new(pid).ok_or_else(|| message("adm pid"))?,
        engine_id: EngineId::PG,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      })
    };
    let caller_a = caller_of(tid_a, adm_a.role_id.get())?;
    let caller_b = caller_of(tid_b, adm_b.role_id.get())?;
    let hub = node_engine_hub();
    // Same S3 bucket name `assets` provisioned per tenant stays strictly isolated.
    let mut buckets = Vec::new();
    for caller in [&caller_a, &caller_b] {
      let args = ResourceArgs {
        caller,
        namespace: "default",
        engine_id: EngineId::S3,
        name: "assets",
        config: b"s3v1",
        password: None,
      };
      let record = plane
        .provision_resource(&hub, &args)
        .await
        .map_err(|err| message(format!("provision assets: {err}")))?;
      let grant = plane
        .create_grant(caller, record.resource_id, caller.principal_id.get(), CapMask::ALL)
        .await
        .map_err(|err| message(format!("grant assets: {err}")))?;
      assert_eq!(grant.resource_id, Some(record.resource_id));
      buckets.push(record);
    }
    let bucket_a = buckets.first().ok_or_else(|| message("missing assets a"))?;
    let bucket_b = buckets.get(1).ok_or_else(|| message("missing assets b"))?;
    let foreign_grant = plane
      .get_grant(tid_b, Some(bucket_a.resource_id), caller_b.principal_id.get())
      .await
      .map_err(|err| message(err.to_string()))?;
    assert!(foreign_grant.is_none(), "foreign tenant must not own the bucket grant");
    let forged = format!(
      "INSERT INTO anydb.resource (resource_id, tenant_id, namespace, engine_id, name, incarnation, state) VALUES (9101, {}, 'default', {}, 'forged', 1, 0)",
      tid_a.get(),
      EngineId::S3.get()
    );
    assert!(matches!(
      run_sql(&mut sess_a, &forged).await,
      Err((state, _)) if state == "42501"
    ));
    let rows_a = exec_rows(
      &mut sess_a,
      "SELECT resource_id, tenant_id, name FROM anydb.resource WHERE name = 'assets'",
    )
    .await?;
    assert_eq!(rows_a.len(), 1);
    assert_eq!(rows_a[0][0].as_deref(), Some(bucket_a.resource_id.to_string().as_str()));
    assert_eq!(rows_a[0][1].as_deref(), Some(tid_a.get().to_string().as_str()));
    let rows_b = exec_rows(
      &mut sess_b,
      "SELECT resource_id, tenant_id, name FROM anydb.resource WHERE name = 'assets'",
    )
    .await?;
    assert_eq!(rows_b.len(), 1);
    assert_eq!(rows_b[0][0].as_deref(), Some(bucket_b.resource_id.to_string().as_str()));
    assert_eq!(rows_b[0][1].as_deref(), Some(tid_b.get().to_string().as_str()));
    // Single principal spans PG + S3: DROP ROLE keeps S3 credential alive for cross-engine user.
    exec_rows(
      &mut sess_a,
      "CREATE ROLE cross_s3_u LOGIN PASSWORD 'pg-pass' NOSUPERUSER;",
    )
    .await?;
    exec_rows(
      &mut sess_a,
      "CREATE ROLE pg_only_u LOGIN PASSWORD 'pg-only-pass' NOSUPERUSER;",
    )
    .await?;
    let cross_role = engine
      .get_role_by_name(
        OrgId::new(org_a.tenant_id),
        "cross_s3_u",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or_else(|| message("missing cross_s3_u"))?;
    plane.confirm_cdc_sync();
    plane
      .bind_credential(
        &caller_a,
        cross_role.role_id.get(),
        EngineId::S3,
        1,
        b"s3-ak-sk-verifier",
      )
      .await
      .map_err(|err| message(err.to_string()))?;
    exec_rows(&mut sess_a, "DROP ROLE cross_s3_u;").await?;
    exec_rows(&mut sess_a, "DROP ROLE pg_only_u;").await?;
    plane.confirm_cdc_sync();
    let abort = AbortSource::new();
    let s3_lookup = plane
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::S3,
          principal_name: "cross_s3_u",
          database_name: "",
          tenant_hint: Some("s14-alpha"),
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        None,
        &abort.token(),
      )
      .await
      .map_err(|err| message(err.to_string()))?;
    assert_eq!(s3_lookup.cred_li[0].secret, b"s3-ak-sk-verifier");
    let pg_only_lookup = plane
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "pg_only_u",
          database_name: "",
          tenant_hint: Some("s14-alpha"),
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        None,
        &abort.token(),
      )
      .await;
    assert!(pg_only_lookup.is_err());
    // Feature-pruned hub without S3 adapter refuses S3 retirement; full node_engine_hub succeeds.
    assert!(
      plane
        .delete_tenant(TenantId::ROOT, tid_b, false)
        .await
        .is_err()
    );
    assert!(
      !plane
        .delete_tenant(TenantId::ROOT, tid_b, true)
        .await
        .map_err(|err| message(err.to_string()))?
    );
    let pg_only_hub = EngineHub::new(PgEngineAdapter);
    assert!(matches!(
      plane.drain_retire_with_hub(&pg_only_hub).await,
      Err(err) if err.to_string().contains("engine is not registered")
    ));
    let full_hub = node_engine_hub();
    assert!(full_hub.is_registered(EngineId::S3));
    plane
      .drain_retire_with_hub(&full_hub)
      .await
      .map_err(|err| message(err.to_string()))?;
    assert!(
      plane
        .load_tenant(tid_b)
        .await
        .map_err(|err| message(err.to_string()))?
        .is_none()
    );
    Ok::<(), VerifyError>(())
  }))
  .map_err(|err| err.to_string())
  })
}

#[test]
fn s14_trigger_invoke_large_payload_and_custom_engine_adapter_spi() -> TestResult {
  run_with_stack("s14_trigger_invoke_spi", || {
    let rt = mock_runtime().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
    // Minimal third-party EngineAdapterSpi composed into EngineHub.
    let hub = EngineHub::new(PgEngineAdapter).with(CustomExtAdapter);
    assert!(hub.engine_mask().contains(EngineId::PG));
    assert!(hub.engine_mask().contains(CUSTOM_ENGINE_ID));
    assert!(hub.is_registered(CUSTOM_ENGINE_ID));
    assert!(!hub.is_registered(EngineId::S3));
    hub
      .validate_resource_name(CUSTOM_ENGINE_ID, "ext-res-01")
      .map_err(|err| message(err.to_string()))?;
    assert!(hub.validate_resource_name(CUSTOM_ENGINE_ID, "x").is_err());
    assert!(
      hub
        .parse_config(CUSTOM_ENGINE_ID, &vec![b'a'; 2048])
        .is_err()
    );
    let cred = hub
      .encode_credential(CUSTOM_ENGINE_ID, 1, b"custom-secret")
      .map_err(|err| message(err.to_string()))?;
    assert_eq!(cred.bytes, b"custom-secret");
    let rid = ResourceId::new(77).ok_or_else(|| message("non-zero resource id"))?;
    let prov = hub
      .provision(
        CUSTOM_ENGINE_ID,
        &ProvisionReq {
          tenant_id: TenantId::ROOT,
          resource_id: rid,
          incarnation: 1,
          namespace: "default",
          name: "ext-res-01",
          config: b"v1",
          password: None,
          caller_principal: PrincipalId::new(1).ok_or_else(|| message("pid"))?,
        },
      )
      .await
      .map_err(|err| message(err.to_string()))?;
    assert_eq!(prov.resource_id, rid);
    hub
      .retire(
        CUSTOM_ENGINE_ID,
        &RetireReq {
          tenant_id: TenantId::ROOT,
          resource_id: rid,
          incarnation: 1,
          force: true,
        },
      )
      .await
      .map_err(|err| message(err.to_string()))?;
    // PG SQL trigger validation + large >16 KiB payload commit + trigger_rule guards.
    let (engine, _cluster) = split_engine()?;
    let (org, db, adm) = engine
      .seed("s14_trig", "trig_db", "trig_adm", TimeoutCeiling::default())
      .await?;
    let adm_id = adm.role_id.get();
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, adm)
        .map_err(|err| message(err.to_string()))?
        .identity,
    );
    exec_rows(
      &mut sess,
      "CREATE TABLE trig_items (id INT PRIMARY KEY, body TEXT)",
    )
    .await?;
    exec_rows(
      &mut sess,
      "CREATE TABLE hot_items (id INT PRIMARY KEY, body TEXT)",
    )
    .await?;
    assert!(
      run_sql(
        &mut sess,
        "CREATE TRIGGER bad_timing BEFORE INSERT ON trig_items FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/s14/hook')",
      )
      .await
      .is_err()
    );
    assert!(
      run_sql(
        &mut sess,
        "CREATE TRIGGER bad_path AFTER INSERT ON trig_items FOR EACH ROW EXECUTE FUNCTION anydb.invoke('no_slash')",
      )
      .await
      .is_err()
    );
    exec_rows(
      &mut sess,
      "CREATE TRIGGER ok_hook AFTER INSERT ON trig_items FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/s14/hook')",
    )
    .await?;
    let large_body = "X".repeat(20 * 1024);
    exec_rows(
      &mut sess,
      &format!("INSERT INTO trig_items VALUES (1, '{large_body}')"),
    )
    .await?;
    exec_rows(&mut sess, "INSERT INTO hot_items VALUES (1, 'plain')").await?;
    let tid = org.tenant_id;
    // Direct SQL writes to the control-plane-only table are rejected with 42501.
    assert!(
      matches!(
        run_sql(
          &mut sess,
          &format!(
            "INSERT INTO anydb.trigger_rule (rule_id, tenant_id, scope, engine_mask, source_prefix, event_mask, target_path, max_depth, timeout_ms, max_attempts, base_backoff_ms, enabled, created_ms, is_alert_rule) \
             VALUES (1, {tid}, 1, 1, 'pg/trig_items', 1, '/s14/hook', 4, 1000, 1, 100, true, 1, false)"
          ),
        )
        .await,
        Err((state, _)) if state == "42501"
      ),
      "direct trigger_rule INSERT must be rejected with 42501"
    );
    assert!(
      register_pg_trigger_rule(&engine, tid, adm_id, 99)
        .await
        .is_err(),
      "max_depth above HARD_MAX_DEPTH must be rejected"
    );
    assert_eq!(register_pg_trigger_rule(&engine, tid, adm_id, 4).await?, 1);
    let rules = exec_rows(
      &mut sess,
      "SELECT rule_id, max_depth, target_path FROM anydb.trigger_rule",
    )
    .await?;
    assert_eq!(
      rules,
      vec![vec![
        Some(String::from("1")),
        Some(String::from("4")),
        Some(String::from("s14/hook")),
      ]]
    );
    Ok::<(), VerifyError>(())
  }))
  .map_err(|err| err.to_string())
  })
}

#[test]
fn s14_pg_invoke_trigger_outbox_and_zero_rule_fast_path() -> TestResult {
  run_with_stack("s14_pg_invoke_trigger", || {
    let rt = mock_runtime().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
    let (engine, _cluster) = split_engine()?;
    let (org, db, adm) = engine
      .seed("s14_trig_chain", "trig_db", "trig_adm", TimeoutCeiling::default())
      .await?;
    let adm_id = adm.role_id.get();
    let tid = org.tenant_id;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, adm)
        .map_err(|err| message(err.to_string()))?
        .identity,
    );
    exec_rows(
      &mut sess,
      "CREATE TABLE trig_items (id INT PRIMARY KEY, body TEXT)",
    )
    .await?;
    exec_rows(
      &mut sess,
      "CREATE TABLE hot_items (id INT PRIMARY KEY, body TEXT)",
    )
    .await?;
    // Zero-rule fast path: without any matching rule a plain insert stages zero outbox rows.
    exec_rows(&mut sess, "INSERT INTO hot_items VALUES (1, 'plain')").await?;
    assert_eq!(
      exec_rows(&mut sess, "SELECT COUNT(*) FROM anydb.outbox").await?,
      vec![vec![Some(String::from("0"))]]
    );
    // Register Rule 1 with a two-hop ceiling for `pg/trig_items` inserts.
    let tid_u = TenantId::new(tid).ok_or_else(|| message("zero tenant id"))?;
    let plane = engine.tenant_plane();
    assert_eq!(register_pg_trigger_rule(&engine, tid, adm_id, 2).await?, 1);
    plane.confirm_cdc_sync();
    // The control plane decodes the rule row into its per-core rule cache.
    let cached = plane
      .load_rules(tid_u)
      .await
      .map_err(|err| message(err.to_string()))?;
    assert_eq!(cached.len(), 1);
    assert_eq!(cached[0].rule_id, 1);
    assert_eq!(cached[0].max_depth, 2);
    assert_eq!(cached[0].target_path.as_str(), "s14/hook");
    exec_rows(
      &mut sess,
      "CREATE TRIGGER ok_hook AFTER INSERT ON trig_items FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/s14/hook')",
    )
    .await?;
    // The AFTER INSERT trigger stages one outbox row per inserted row. `anydb.invoke()`
    // staging is rule-less, so the row carries rule_id 0 and increments hop_depth to 1.
    exec_rows(&mut sess, "INSERT INTO trig_items VALUES (1, 'hello-trigger')").await?;
    let staged = exec_rows(
      &mut sess,
      "SELECT rule_id, hop_depth, truncated FROM anydb.outbox ORDER BY event_id",
    )
    .await?;
    assert_eq!(staged.len(), 1);
    assert_eq!(
      staged[0],
      vec![
        Some(String::from("0")),
        Some(String::from("1")),
        Some(String::from("f")),
      ]
    );
    // A >16 KiB payload stages a compact truncated locator envelope (`truncated = true`)
    // while the full 20 KiB body remains queryable in PG.
    let large_body = "Y".repeat(20 * 1024);
    exec_rows(
      &mut sess,
      &format!("INSERT INTO trig_items VALUES (2, '{large_body}')"),
    )
    .await?;
    let outbox_rows = exec_rows(
      &mut sess,
      "SELECT rule_id, hop_depth, truncated, octet_length(payload) FROM anydb.outbox ORDER BY event_id",
    )
    .await?;
    assert_eq!(outbox_rows.len(), 2);
    assert_eq!(outbox_rows[0][2].as_deref(), Some("f"));
    assert_eq!(outbox_rows[1][0].as_deref(), Some("0"));
    assert_eq!(outbox_rows[1][1].as_deref(), Some("1"));
    assert_eq!(outbox_rows[1][2].as_deref(), Some("t"));
    let parse_len = |cell: Option<&str>| -> Result<usize, VerifyError> {
      cell
        .ok_or_else(|| message("missing outbox payload length"))?
        .parse()
        .map_err(|err| message(format!("parse outbox payload length: {err}")))
    };
    let small_payload_bytes = parse_len(outbox_rows[0][3].as_deref())?;
    let large_payload_bytes = parse_len(outbox_rows[1][3].as_deref())?;
    assert!(small_payload_bytes > 0);
    assert!(large_payload_bytes > 0 && large_payload_bytes < 1024);
    assert!(large_payload_bytes < small_payload_bytes);
    assert_eq!(
      exec_rows(&mut sess, "SELECT length(body), body FROM trig_items WHERE id = 2").await?,
      vec![vec![
        Some(String::from("20480")),
        Some(large_body),
      ]]
    );
    // Verify `TriggerCtx` hop-depth ceiling guards and initial empty `anydb.trigger_error` table.
    let hop1 = TriggerCtx::new(1)
      .next(2)
      .ok_or_else(|| message("hop 1 within max_depth=2 must pass"))?;
    let hop2 = hop1
      .next(2)
      .ok_or_else(|| message("hop 2 within max_depth=2 must pass"))?;
    assert_eq!(hop2.hop_depth, 2);
    assert!(hop2.next(2).is_none());
    assert_eq!(
      exec_rows(&mut sess, "SELECT COUNT(*) FROM anydb.trigger_error").await?,
      vec![vec![Some(String::from("0"))]]
    );
    // Rule 1 is active on `pg/trig_items` only, so an unmatched table stages no outbox rows.
    exec_rows(&mut sess, "INSERT INTO hot_items VALUES (2, 'still-no-rule')").await?;
    assert_eq!(
      exec_rows(&mut sess, "SELECT COUNT(*) FROM anydb.outbox").await?,
      vec![vec![Some(String::from("2"))]]
    );
    Ok::<(), VerifyError>(())
  }))
  .map_err(|err| err.to_string())
  })
}

#[test]
fn s14_custom_engine_resource_provision_rotation_and_pg_only_s3_rejection() -> TestResult {
  run_with_stack("s14_custom_resource", || {
    let rt = mock_runtime().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
      let (engine, _cluster) = split_engine()?;
      let hub = EngineHub::new(PgEngineAdapter).with(CustomExtAdapter);
      assert!(hub.is_registered(CUSTOM_ENGINE_ID));
      assert!(!hub.is_registered(EngineId::S3));
      engine
        .tenant_plane()
        .bootstrap_root(EngineMask::ALL)
        .await
        .map_err(|err| message(format!("bootstrap root: {err}")))?;
      let (org, db, adm) = engine
        .seed("s14_ext_res", "ext_res_db", "ext_res_adm", TimeoutCeiling::default())
        .await?;
      let tid = TenantId::new(org.tenant_id).ok_or_else(|| message("zero tenant id"))?;
      let identity = try_auth_lookup(org, db, adm)
        .map_err(|err| message(format!("auth lookup: {err}")))?
        .identity;
      let caller = AuthSession {
        tenant_id: tid,
        principal_id: identity.principal_id,
        engine_id: EngineId::PG,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };
      let plane = engine.tenant_plane();
      plane
        .prepare_tenant(tid)
        .await
        .map_err(|err| message(format!("prepare tenant: {err}")))?;
      let record = plane
        .provision_resource(
          &hub,
          &ResourceArgs {
            caller: &caller,
            namespace: "default",
            engine_id: CUSTOM_ENGINE_ID,
            name: "ext-res-01",
            config: b"v1",
            password: Some(b"ext-secret-v1".as_slice()),
          },
        )
        .await
        .map_err(|err| message(format!("provision custom resource: {err}")))?;
      assert_eq!(record.engine_id, CUSTOM_ENGINE_ID.get());
      assert_eq!(record.name, "ext-res-01");
      assert_eq!(record.incarnation, 1);
      assert_eq!(record.state, RESOURCE_ACTIVE);
      assert!(record.credential_id.is_some());
      let resources = plane
        .resources_of(tid)
        .await
        .map_err(|err| message(format!("resources_of: {err}")))?;
      assert!(
        resources
          .iter()
          .any(|item| item.resource_id == record.resource_id
            && item.engine_id == CUSTOM_ENGINE_ID.get())
      );
      let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity.clone());
      let resource_rows = exec_rows(
        &mut sess,
        &format!(
          "SELECT engine_id, name, incarnation, state FROM anydb.resource WHERE resource_id = {}",
          record.resource_id
        ),
      )
      .await?;
      assert_eq!(resource_rows.len(), 1);
      assert_eq!(
        resource_rows[0][0].as_deref(),
        Some(CUSTOM_ENGINE_ID.get().to_string().as_str())
      );
      assert_eq!(resource_rows[0][1].as_deref(), Some("ext-res-01"));
      assert_eq!(resource_rows[0][2].as_deref(), Some("1"));
      assert_eq!(resource_rows[0][3].as_deref(), Some("0"));
      let cred_id = record
        .credential_id
        .ok_or_else(|| message("missing attached credential id"))?;
      let cred_rows = exec_rows(
        &mut sess,
        &format!(
          "SELECT engine_id, db_user_id, disabled FROM anydb.credential WHERE credential_id = {cred_id}"
        ),
      )
      .await?;
      assert_eq!(cred_rows.len(), 1);
      assert_eq!(
        cred_rows[0][0].as_deref(),
        Some(CUSTOM_ENGINE_ID.get().to_string().as_str())
      );
      assert_eq!(cred_rows[0][2].as_deref(), Some("f"));
      // Rotate the provisioned credential in place and verify the new secret is active.
      let creds = plane
        .credentials_of(tid, identity.principal_id.get(), CUSTOM_ENGINE_ID)
        .await
        .map_err(|err| message(format!("credentials_of: {err}")))?;
      assert_eq!(creds.len(), 1);
      let mut cred = creds.into_iter().next().ok_or_else(|| message("missing credential"))?;
      let cred_key = identity.principal_name.to_string();
      assert_eq!(
        plane
          .credential_by_key(tid, CUSTOM_ENGINE_ID, &cred_key)
          .await
          .map_err(|err| message(format!("credential_by_key: {err}")))?
          .map(|item| item.credential_id),
        Some(cred.credential_id)
      );
      assert_eq!(cred.secret, b"ext-secret-v1");
      cred.secret = b"ext-secret-v2".to_vec();
      plane
        .save_credential(&cred, &cred_key)
        .await
        .map_err(|err| message(format!("save_credential: {err}")))?;
      let rotated = plane
        .credential_by_key(tid, CUSTOM_ENGINE_ID, &cred_key)
        .await
        .map_err(|err| message(format!("credential_by_key rotated: {err}")))?
        .ok_or_else(|| message("rotated credential missing"))?;
      assert_eq!(rotated.credential_id, cred.credential_id);
      assert_eq!(rotated.secret, b"ext-secret-v2");
      let cred_after = exec_rows(
        &mut sess,
        &format!("SELECT COUNT(*) FROM anydb.credential WHERE credential_id = {cred_id}"),
      )
      .await?;
      assert_eq!(cred_after[0][0].as_deref(), Some("1"));
      // A node compiled/assembled without the S3 adapter rejects engine='s3' provisioning.
      let pg_only_hub = EngineHub::new(PgEngineAdapter);
      assert!(!pg_only_hub.is_registered(EngineId::S3));
      let rejected = plane
        .provision_resource(
          &pg_only_hub,
          &ResourceArgs {
            caller: &caller,
            namespace: "default",
            engine_id: EngineId::S3,
            name: "pg-only-bucket",
            config: b"",
            password: None,
          },
        )
        .await;
      match rejected {
        Ok(_) => return Err(message("PG-only node must reject engine='s3' provisioning")),
        Err(err) => assert!(
          err.to_string().contains("engine is not registered"),
          "unexpected PG-only rejection: {err}"
        ),
      }
      assert!(node_engine_hub().is_registered(EngineId::S3));
      Ok::<(), VerifyError>(())
    }))
    .map_err(|err| err.to_string())
  })
}
