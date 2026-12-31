//! Integration tests for the `anydb.tls_cert_set` control-plane SQL function (`CP1_04`).

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{OrgId, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, PgModule, QueryOutcome, TlsCertBridge, TlsCertFut,
  TlsCertSqlErr, auth::try_auth_lookup,
};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask};
use anydb_spi_type::{PrincipalId, TenantId};
use hio::MockRuntime;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};
use support::mock_engine;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
const SQLSTATE_INVALID_PARAMETER: &str = "22023";
const SQLSTATE_DATATYPE_MISMATCH: &str = "42804";
const SQLSTATE_FEATURE_UNSUPPORTED: &str = "0A000";

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[derive(Default)]
struct TlsState {
  owner_li: Vec<(String, TenantId)>,
  call_li: Vec<(TenantId, String, String, String)>,
}

struct FakeTlsBridge {
  state: Rc<RefCell<TlsState>>,
}

impl FakeTlsBridge {
  fn new(state: Rc<RefCell<TlsState>>) -> Self {
    Self { state }
  }
}

impl TlsCertBridge for FakeTlsBridge {
  fn upsert_cert<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    domain: &'a str,
    cert_pem: &'a str,
    key_pem: &'a str,
  ) -> TlsCertFut<'a> {
    Box::pin(async move {
      if domain == "expired.example.org" {
        return Err(TlsCertSqlErr::new(
          SQLSTATE_INVALID_PARAMETER,
          "certificate validity window is invalid or expired",
        ));
      }
      if domain == "mismatch.example.org" {
        return Err(TlsCertSqlErr::new(
          SQLSTATE_INVALID_PARAMETER,
          "certificate chain and private key mismatch",
        ));
      }
      let mut state = self.state.borrow_mut();
      if state
        .owner_li
        .iter()
        .any(|(owned, owner)| owned == domain && *owner != tenant_id)
      {
        return Err(TlsCertSqlErr::new(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "permission denied: tls host is already owned by another tenant",
        ));
      }
      if !state.owner_li.iter().any(|(owned, _)| owned == domain) {
        state.owner_li.push((domain.to_owned(), tenant_id));
      }
      state.call_li.push((
        tenant_id,
        domain.to_owned(),
        cert_pem.to_owned(),
        key_pem.to_owned(),
      ));
      let version = state.call_li.len() as u64;
      Ok(format!(
        "{{\"ok\":true,\"tenant_id\":{},\"host_norm\":\"{domain}\",\"version\":{version},\"not_before_ms\":1,\"not_after_ms\":2,\"unchanged\":false}}",
        tenant_id.get()
      ))
    })
  }
}

#[test]
fn tls_cert_sql_contract_over_bridge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(mock_engine(&AnyDbConfig::default())?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);

    let (org_a, db_a, admin_a) = engine
      .seed("cp104_org_a", "cp104_db_a", "admin_a", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, admin_b) = engine
      .seed("cp104_org_b", "cp104_db_b", "admin_b", TimeoutCeiling::default())
      .await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("missing tid_a")?;
    let tid_b = TenantId::new(org_b.tenant_id).ok_or("missing tid_b")?;
    let viewer_a = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org_a.tenant_id),
        db_a.db_id,
        "viewer_a",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let tenant_admin_a = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org_a.tenant_id),
        db_a.db_id,
        "tenant_admin_a",
        false,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        None,
      ))
      .await?;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), admin_a.clone())?.identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b.clone(), db_b.clone(), admin_b.clone())?.identity,
    );
    let mut sess_viewer = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), viewer_a.clone())?.identity,
    );
    let mut sess_tenant_admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), tenant_admin_a.clone())?.identity,
    );

    let tls_state = Rc::new(RefCell::new(TlsState::default()));
    tls_state
      .borrow_mut()
      .owner_li
      .push((String::from("owned.example.org"), tid_b));
    engine.set_tls_cert_bridge(Some(Rc::new(FakeTlsBridge::new(Rc::clone(&tls_state)))));

    // 1. anydb.tls_cert_set returns metadata and never echoes certificate or private key PEM.
    let cert_marker = "CERT_PEM_MARKER_CP104";
    let key_marker = "PRIVATE_KEY_MARKER_CP104";
    let cert_json = cell(
      &exec(
        &mut sess_a,
        &format!(
          "SELECT anydb.tls_cert_set('mail.example.org', '{cert_marker}', '{key_marker}')::text"
        ),
      )
      .await?,
      0,
      0,
    );
    assert!(cert_json.contains("\"ok\":true"), "{cert_json}");
    assert!(cert_json.contains("\"host_norm\":\"mail.example.org\""));
    assert!(cert_json.contains(&format!("\"tenant_id\":{}", tid_a.get())));
    assert!(!cert_json.contains(cert_marker), "cert leaked: {cert_json}");
    assert!(!cert_json.contains(key_marker), "key leaked: {cert_json}");
    assert!(!cert_json.contains("key_enc"), "ciphertext leaked: {cert_json}");
    assert!(!cert_json.contains("key_pem"), "key field leaked: {cert_json}");
    let tls_calls = tls_state.borrow().call_li.clone();
    assert_eq!(tls_calls.len(), 1);
    assert_eq!(tls_calls[0].1, "mail.example.org");
    assert_eq!(tls_calls[0].2, cert_marker);
    assert_eq!(tls_calls[0].3, key_marker);

    // Named notation reaches the declared parameter names of anydb.tls_cert_set.
    let named_json = cell(
      &exec(
        &mut sess_a,
        &format!(
          "SELECT anydb.tls_cert_set(domain => 'named.example.org', cert_pem => '{cert_marker}', key_pem => '{key_marker}')::text"
        ),
      )
      .await?,
      0,
      0,
    );
    assert!(named_json.contains("\"ok\":true"), "{named_json}");
    assert!(!named_json.contains(key_marker), "key leaked: {named_json}");

    // A non-superuser holding CAP_TENANT_ADMIN may upsert certificates.
    let tenant_admin_json = cell(
      &exec(
        &mut sess_tenant_admin,
        &format!(
          "SELECT anydb.tls_cert_set('tenant-admin.example.org', '{cert_marker}', '{key_marker}')::text"
        ),
      )
      .await?,
      0,
      0,
    );
    assert!(tenant_admin_json.contains("\"ok\":true"));
    assert!(!tenant_admin_json.contains(cert_marker));
    assert!(!tenant_admin_json.contains(key_marker));

    // 2. Expired certificates and mismatched key pairs are rejected without echoing secrets.
    for (domain, expected_msg) in [
      ("expired.example.org", "validity window is invalid or expired"),
      ("mismatch.example.org", "private key mismatch"),
    ] {
      let Err(err) = try_exec(
        &mut sess_a,
        &format!(
          "SELECT anydb.tls_cert_set('{domain}', '{cert_marker}', '{key_marker}')"
        ),
      )
      .await
      else {
        return Err(format!("expected {domain} rejection").into());
      };
      assert_eq!(err.sqlstate, SQLSTATE_INVALID_PARAMETER);
      assert!(err.message.contains(expected_msg), "{}", err.message);
      assert!(!err.message.contains(key_marker));
      assert!(!err.message.contains(cert_marker));
    }

    // 3. A TLS host owned by another tenant is rejected with 42501 and leaks nothing.
    let Err(cross_tls) = try_exec(
      &mut sess_a,
      &format!(
        "SELECT anydb.tls_cert_set('owned.example.org', '{cert_marker}', '{key_marker}')"
      ),
    )
    .await
    else {
      return Err("expected cross-tenant tls rejection".into());
    };
    assert_eq!(cross_tls.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    assert!(!cross_tls.message.contains(key_marker));
    assert!(!cross_tls.message.contains(cert_marker));
    let owned_b = cell(
      &exec(
        &mut sess_b,
        &format!(
          "SELECT anydb.tls_cert_set('owned.example.org', '{cert_marker}', '{key_marker}')::text"
        ),
      )
      .await?,
      0,
      0,
    );
    assert!(owned_b.contains("\"ok\":true"));
    assert!(owned_b.contains(&format!("\"tenant_id\":{}", tid_b.get())));

    // 4. Non-admin callers are denied with 42501 and never see key material.
    let Err(denied) = try_exec(
      &mut sess_viewer,
      &format!(
        "SELECT anydb.tls_cert_set('mail.example.org', '{cert_marker}', '{key_marker}')"
      ),
    )
    .await
    else {
      return Err("expected non-admin rejection".into());
    };
    assert_eq!(denied.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    assert!(!denied.message.contains(key_marker));
    assert!(!denied.message.contains(cert_marker));

    // 5. Non-text arguments are rejected without echoing any secret-bearing argument.
    let Err(bad_tls) = try_exec(
      &mut sess_a,
      &format!(
        "SELECT anydb.tls_cert_set('redact.example.org', '{cert_marker}', 424242)"
      ),
    )
    .await
    else {
      return Err("expected non-text key_pem rejection".into());
    };
    assert!(
      bad_tls.sqlstate == SQLSTATE_INVALID_PARAMETER
        || bad_tls.sqlstate == SQLSTATE_DATATYPE_MISMATCH,
      "unexpected sqlstate: {}",
      bad_tls.sqlstate
    );
    assert!(!bad_tls.message.contains("424242"));
    assert!(!bad_tls.message.contains(cert_marker));
    assert!(!bad_tls.message.contains(key_marker));
    let Err(bad_domain) = try_exec(
      &mut sess_a,
      &format!(
        "SELECT anydb.tls_cert_set(12345, '{cert_marker}', '{key_marker}')"
      ),
    )
    .await
    else {
      return Err("expected non-text domain rejection".into());
    };
    assert!(
      bad_domain.sqlstate == SQLSTATE_INVALID_PARAMETER
        || bad_domain.sqlstate == SQLSTATE_DATATYPE_MISMATCH,
      "unexpected sqlstate: {}",
      bad_domain.sqlstate
    );
    assert!(!bad_domain.message.contains("12345"));
    assert!(!bad_domain.message.contains(key_marker));
    let Err(bad_cert) = try_exec(
      &mut sess_a,
      &format!(
        "SELECT anydb.tls_cert_set('redact-cert.example.org', 777777, '{key_marker}')"
      ),
    )
    .await
    else {
      return Err("expected non-text cert_pem rejection".into());
    };
    assert!(
      bad_cert.sqlstate == SQLSTATE_INVALID_PARAMETER
        || bad_cert.sqlstate == SQLSTATE_DATATYPE_MISMATCH,
      "unexpected sqlstate: {}",
      bad_cert.sqlstate
    );
    assert!(!bad_cert.message.contains("777777"));
    assert!(!bad_cert.message.contains(key_marker));
    assert!(!bad_cert.message.contains(cert_marker));

    // 6. The ControlPlaneOnly ciphertext table rejects direct SQL DML with 42501.
    let tls_dml = format!(
      "INSERT INTO anydb.tls_cert_store (tenant_id, host_norm, cert_pem, enc_key_ver, not_before_ms, not_after_ms, version, updated_ms) VALUES ({}, 'mail.example.org', '{cert_marker}', 1, 1, 2, 1, 1)",
      tid_a.get()
    );
    let Err(tls_dml_err) = try_exec(&mut sess_a, &tls_dml).await else {
      return Err("expected direct tls_cert_store DML rejection".into());
    };
    assert_eq!(tls_dml_err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    assert!(
      tls_dml_err.message.contains("control-plane"),
      "{}",
      tls_dml_err.message
    );

    // 7. An unmounted bridge reports explicit 0A000 feature unavailability.
    engine.set_tls_cert_bridge(None);
    let Err(no_tls) = try_exec(
      &mut sess_a,
      &format!(
        "SELECT anydb.tls_cert_set('mail.example.org', '{cert_marker}', '{key_marker}')"
      ),
    )
    .await
    else {
      return Err("expected unmounted tls bridge rejection".into());
    };
    assert_eq!(no_tls.sqlstate, SQLSTATE_FEATURE_UNSUPPORTED);
    assert!(!no_tls.message.contains(key_marker));
    assert!(!no_tls.message.contains(cert_marker));

    Ok(())
  }))
}
