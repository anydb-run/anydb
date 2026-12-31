//! Integration tests for shared control-plane gate helpers and plugins (`LG5_14`).
//!
//! `control_gate::{datum_i64, jsonb_result}` are `pub(crate)` inside a private
//! module, so this crate exercises them through the five built-in control-plane
//! SQL plugins (`auth`, `dns`, `s3`, `tls_cert`, `trigger`) without changing
//! production visibility.
//!
//! `anydb_auth` has no replaceable bridge trait and formats JSON internally via
//! `write_escaped_json_str`, so invalid JSONB payload handling (`XX000` /
//! `invalid jsonb payload`) is exercised directly on the four bridge-backed
//! plugins (`dns`, `s3`, `tls_cert`, `trigger`), while `auth` covers success and
//! `TenantErr` diagnostic mapping.

use core::{cell::Cell, future::Future, pin::Pin};
use std::{borrow::Cow, error, rc::Rc};

use anydb_base::{OrgId, PgDiag, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, DnsControlBridge, DnsControlFut, DnsControlSqlErr, DnsRecordRmReq,
  DnsRecordSetReq, DnsZoneRmReq, DnsZoneSetReq, EmbedSqlSession, PgModule, QueryOutcome,
  S3CredBridge, S3Result, S3ScopedKeyReq, S3SqlErr, TlsCertBridge, TlsCertFut, TlsCertSqlErr,
  TriggerBridge, TriggerEmitReq, TriggerFut, TriggerReplayReq, TriggerRuleSetReq, TriggerSqlErr,
  auth::try_auth_lookup,
};
use anydb_spi_plugin::{PluginErr, PluginHost, PluginResult, PluginScope, PluginSqlResult};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask};
use anydb_spi_type::{DatabaseId, Datum, PrincipalId, TenantId};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};
use support::{MockEngine, MockSession, mock_engine};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const INVALID_JSON_BODY: &str = "{invalid";
const INVALID_JSON_ERR: &str = "invalid jsonb payload";

#[derive(Clone, Copy)]
enum ReplyMode {
  Ok,
  BadJson,
  ErrDiag,
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn json_u64_field(body: &str, key: &str) -> Option<u64> {
  let needle = format!("\"{key}\":");
  let start = body.find(&needle)? + needle.len();
  let digits: String = body[start..]
    .chars()
    .take_while(char::is_ascii_digit)
    .collect();
  digits.parse::<u64>().ok()
}

async fn expect_err(session: &mut MockSession, sql: &str) -> TestResult<Box<PgDiag>> {
  match try_exec(session, sql).await {
    Ok(out) => Err(format!("expected SQL error for `{sql}`, got {:?}", out.row_li).into()),
    Err(diag) => Ok(diag),
  }
}

struct FakeDnsBridge {
  mode: Rc<Cell<ReplyMode>>,
}

impl DnsControlBridge for FakeDnsBridge {
  fn zone_set<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: DnsZoneSetReq<'a>,
  ) -> DnsControlFut<'a> {
    let mode = self.mode.get();
    let zone_name = req.zone_name.to_owned();
    let zone_kind = req.zone_kind;
    Box::pin(async move {
      match mode {
        ReplyMode::Ok => Ok(format!(
          "{{\"ok\":true,\"tenant_id\":{},\"zone_name\":\"{zone_name}\",\"zone_kind\":{zone_kind}}}",
          tenant_id.get()
        )),
        ReplyMode::BadJson => Ok(String::from(INVALID_JSON_BODY)),
        ReplyMode::ErrDiag => Err(DnsControlSqlErr::new("23505", "dns conflict sentinel")),
      }
    })
  }

  fn zone_rm<'a>(
    &'a self,
    _tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    _req: DnsZoneRmReq<'a>,
  ) -> DnsControlFut<'a> {
    Box::pin(async { Err(DnsControlSqlErr::new("0A000", "unused in LG5_14")) })
  }

  fn record_set<'a>(
    &'a self,
    _tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    _req: DnsRecordSetReq<'a>,
  ) -> DnsControlFut<'a> {
    Box::pin(async { Err(DnsControlSqlErr::new("0A000", "unused in LG5_14")) })
  }

  fn record_rm<'a>(
    &'a self,
    _tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    _req: DnsRecordRmReq,
  ) -> DnsControlFut<'a> {
    Box::pin(async { Err(DnsControlSqlErr::new("0A000", "unused in LG5_14")) })
  }
}

struct FakeS3Bridge {
  mode: Rc<Cell<ReplyMode>>,
}

impl S3CredBridge for FakeS3Bridge {
  fn create_key<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    principal_id: u64,
    _secret: &'a str,
  ) -> Pin<Box<dyn Future<Output = S3Result<String>> + 'a>> {
    let mode = self.mode.get();
    Box::pin(async move {
      match mode {
        ReplyMode::Ok => Ok(format!(
          "{{\"ok\":true,\"tenant_id\":{},\"principal_id\":{principal_id}}}",
          tenant_id.get()
        )),
        ReplyMode::BadJson => Ok(String::from(INVALID_JSON_BODY)),
        ReplyMode::ErrDiag => Err(S3SqlErr::new("22023", "s3 diagnostic sentinel")),
      }
    })
  }

  fn create_scoped_key<'a>(
    &'a self,
    _tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    _req: S3ScopedKeyReq<'a>,
  ) -> Pin<Box<dyn Future<Output = S3Result<String>> + 'a>> {
    Box::pin(async { Err(S3SqlErr::new("0A000", "unused in LG5_14")) })
  }

  fn revoke_key<'a>(
    &'a self,
    _tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    _access_key: &'a str,
  ) -> Pin<Box<dyn Future<Output = S3Result<String>> + 'a>> {
    Box::pin(async { Err(S3SqlErr::new("0A000", "unused in LG5_14")) })
  }
}

struct FakeTlsBridge {
  mode: Rc<Cell<ReplyMode>>,
}

impl TlsCertBridge for FakeTlsBridge {
  fn upsert_cert<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    domain: &'a str,
    _cert_pem: &'a str,
    _key_pem: &'a str,
  ) -> TlsCertFut<'a> {
    let mode = self.mode.get();
    let domain = domain.to_owned();
    Box::pin(async move {
      match mode {
        ReplyMode::Ok => Ok(format!(
          "{{\"ok\":true,\"tenant_id\":{},\"host_norm\":\"{domain}\"}}",
          tenant_id.get()
        )),
        ReplyMode::BadJson => Ok(String::from(INVALID_JSON_BODY)),
        ReplyMode::ErrDiag => Err(TlsCertSqlErr::new("22023", "tls diagnostic sentinel")),
      }
    })
  }
}

struct FakeTriggerBridge {
  mode: Rc<Cell<ReplyMode>>,
  last_error_id: Rc<Cell<u64>>,
}

impl TriggerBridge for FakeTriggerBridge {
  fn emit_event<'a>(&'a self, _req: TriggerEmitReq<'a>) -> TriggerFut<'a> {
    Box::pin(async { Err(TriggerSqlErr::new("0A000", "unused in LG5_14")) })
  }

  fn replay_error<'a>(&'a self, req: TriggerReplayReq) -> TriggerFut<'a> {
    let mode = self.mode.get();
    let last_error_id = Rc::clone(&self.last_error_id);
    Box::pin(async move {
      last_error_id.set(req.error_id);
      match mode {
        ReplyMode::Ok => Ok(format!(
          "{{\"ok\":true,\"tenant_id\":{},\"error_id\":{}}}",
          req.tenant_id.get(),
          req.error_id
        )),
        ReplyMode::BadJson => Ok(String::from(INVALID_JSON_BODY)),
        ReplyMode::ErrDiag => Err(TriggerSqlErr::new("55000", "trigger diagnostic sentinel")),
      }
    })
  }

  fn set_rule<'a>(
    &'a self,
    _tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    _req: TriggerRuleSetReq<'a>,
  ) -> TriggerFut<'a> {
    Box::pin(async { Err(TriggerSqlErr::new("0A000", "unused in LG5_14")) })
  }

  fn rm_rule<'a>(
    &'a self,
    _tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    _rule_id: u64,
  ) -> TriggerFut<'a> {
    Box::pin(async { Err(TriggerSqlErr::new("0A000", "unused in LG5_14")) })
  }
}

struct DirectPluginHost {
  tenant_id: TenantId,
  db_id: DatabaseId,
  principal_id: u64,
}

impl PluginHost for DirectPluginHost {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    Err(PluginErr::diag("0A000", "no sql host"))
  }

  fn get_guc(&self, _name: &str) -> Option<Cow<'_, str>> {
    None
  }

  fn set_guc(&mut self, _name: &str, _value: &str) {}

  fn abort_token(&self) -> AbortToken {
    AbortSource::new().token()
  }

  fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  fn session_principal_id(&self) -> Option<u64> {
    Some(self.principal_id)
  }

  fn db_id(&self) -> DatabaseId {
    self.db_id
  }
}

struct Fixture {
  engine: Rc<MockEngine>,
  sess_admin: MockSession,
  sess_viewer: MockSession,
  admin_id: u64,
  tenant_id: TenantId,
  db_id: DatabaseId,
}

async fn setup_fixture(org_name: &str, db_name: &str) -> TestResult<Fixture> {
  let engine = Rc::new(mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);

  let (org, db, admin) = engine
    .seed(org_name, db_name, "admin", TimeoutCeiling::default())
    .await?;
  let tenant_id = TenantId::new(org.tenant_id).ok_or("missing tenant_id")?;
  let db_id = db.db_id;
  let admin_principal = PrincipalId::new(admin.role_id.get()).ok_or("missing admin principal")?;
  engine.tenant_plane().add_principal(
    tenant_id,
    admin_principal,
    "admin",
    CapMask::from_raw(CAP_TENANT_ADMIN),
    false,
  )?;

  let viewer = engine
    .create_role(CreateRoleSpec::login(
      OrgId::new(org.tenant_id),
      db.db_id,
      "viewer",
      false,
      CapMask::EMPTY,
      None,
    ))
    .await?;
  let viewer_principal =
    PrincipalId::new(viewer.role_id.get()).ok_or("missing viewer principal")?;
  engine.tenant_plane().add_principal(
    tenant_id,
    viewer_principal,
    "viewer",
    CapMask::EMPTY,
    false,
  )?;

  let sess_admin = EmbedSqlSession::new(
    Rc::clone(&engine),
    try_auth_lookup(org.clone(), db.clone(), admin.clone())?.identity,
  );
  let sess_viewer = EmbedSqlSession::new(
    Rc::clone(&engine),
    try_auth_lookup(org, db, viewer)?.identity,
  );
  Ok(Fixture {
    engine,
    sess_admin,
    sess_viewer,
    admin_id: admin.role_id.get(),
    tenant_id,
    db_id,
  })
}

fn assert_direct_datum_i64(
  engine: &MockEngine,
  tenant_id: TenantId,
  db_id: DatabaseId,
  principal_id: u64,
) -> TestResult {
  let scope = PluginScope::new(tenant_id, db_id);
  let func = engine
    .plugin_reg()
    .borrow()
    .resolve_func_in(scope, "trigger_replay", 1)
    .cloned()
    .ok_or("trigger_replay not registered in plugin registry")?;
  let mut host = DirectPluginHost {
    tenant_id,
    db_id,
    principal_id,
  };

  let accepted_non_neg = [
    ("int1", Datum::Int1(11)),
    ("int2", Datum::Int2(12)),
    ("int4", Datum::Int4(13)),
    ("int8", Datum::Int8(14)),
    ("uint1", Datum::Uint1(15)),
    ("uint2", Datum::Uint2(16)),
    ("uint4", Datum::Uint4(17)),
    ("uint8", Datum::Uint8(18)),
    ("int8_max", Datum::Int8(i64::MAX)),
    ("uint8_at_i64_max", Datum::Uint8(i64::MAX as u64)),
  ];
  for (label, datum) in accepted_non_neg {
    let err = func
      .invoke_scalar(&[datum], &mut host)
      .err()
      .ok_or_else(|| format!("{label}: expected session-scope error"))?;
    match err {
      PluginErr::Diag(diag) => {
        assert_eq!(diag.sqlstate, "XX000", "{label}: {}", diag.msg);
        assert!(
          diag.msg.contains("outside an active session scope"),
          "{label}: {}",
          diag.msg
        );
      }
      other => return Err(format!("{label}: unexpected err {other:?}").into()),
    }
  }

  let accepted_neg = [
    ("int1_neg", Datum::Int1(-1)),
    ("int2_neg", Datum::Int2(-1)),
    ("int4_neg", Datum::Int4(-1)),
    ("int8_neg", Datum::Int8(-1)),
    ("int8_min", Datum::Int8(i64::MIN)),
  ];
  for (label, datum) in accepted_neg {
    let err = func
      .invoke_scalar(&[datum], &mut host)
      .err()
      .ok_or_else(|| format!("{label}: expected non-negative error"))?;
    match err {
      PluginErr::Diag(diag) => {
        assert_eq!(diag.sqlstate, "22023", "{label}: {}", diag.msg);
        assert!(
          diag.msg.contains("error_id must be non-negative"),
          "{label}: {}",
          diag.msg
        );
      }
      other => return Err(format!("{label}: unexpected err {other:?}").into()),
    }
  }

  let rejected = [
    ("uint8_over_i64_max", Datum::Uint8(i64::MAX as u64 + 1)),
    ("uint8_max", Datum::Uint8(u64::MAX)),
    ("null", Datum::Null),
    ("bool", Datum::Bool(true)),
    ("text", Datum::Text("1")),
  ];
  for (label, datum) in rejected {
    let err = func
      .invoke_scalar(&[datum], &mut host)
      .err()
      .ok_or_else(|| format!("{label}: expected type/range error"))?;
    match err {
      PluginErr::Diag(diag) => {
        assert_eq!(diag.sqlstate, "22023", "{label}: {}", diag.msg);
        assert!(
          diag.msg.contains("error_id must be bigint"),
          "{label}: {}",
          diag.msg
        );
      }
      other => return Err(format!("{label}: unexpected err {other:?}").into()),
    }
  }

  Ok(())
}

#[test]
fn datum_i64_variants_null_and_bounds_via_sql() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let Fixture {
      engine,
      mut sess_admin,
      tenant_id,
      db_id,
      admin_id,
      ..
    } = setup_fixture("lg514_int_org", "lg514_int_db").await?;

    // Exercise every datum_i64 arm directly without SQL binder casts.
    assert_direct_datum_i64(&engine, tenant_id, db_id, admin_id)?;

    let dns_mode = Rc::new(Cell::new(ReplyMode::Ok));
    let s3_mode = Rc::new(Cell::new(ReplyMode::Ok));
    let trigger_mode = Rc::new(Cell::new(ReplyMode::Ok));
    let last_error_id = Rc::new(Cell::new(0_u64));

    engine.set_dns_bridge(Some(Rc::new(FakeDnsBridge {
      mode: Rc::clone(&dns_mode),
    })));
    engine.set_s3_cred_bridge(Some(Rc::new(FakeS3Bridge {
      mode: Rc::clone(&s3_mode),
    })));
    engine.set_trigger_bridge(Some(Rc::new(FakeTriggerBridge {
      mode: Rc::clone(&trigger_mode),
      last_error_id: Rc::clone(&last_error_id),
    })));

    let max_i64 = i64::MAX as u64;
    let over_i64 = max_i64 + 1;

    // SQL binder coerces trigger_replay arguments to Int8 before plugin dispatch;
    // these queries verify end-to-end SQL cast compatibility (direct Datum
    // variants are covered by assert_direct_datum_i64 above).
    for (expr, expected) in [
      ("'11'::i8", 11_u64),
      ("'12'::int2", 12_u64),
      ("'13'::int4", 13_u64),
      ("'14'::int8", 14_u64),
      ("'15'::u8", 15_u64),
      ("'16'::u16", 16_u64),
      ("'17'::u32", 17_u64),
      ("CAST('18'::u64 AS bigint)", 18_u64),
      ("'9223372036854775807'::bigint", max_i64),
      ("CAST('9223372036854775807'::u64 AS bigint)", max_i64),
    ] {
      last_error_id.set(0);
      let sql = format!("SELECT anydb.trigger_replay({expr})::text");
      let body = cell(&exec(&mut sess_admin, &sql).await?, 0, 0);
      assert_eq!(last_error_id.get(), expected, "expr={expr}");
      assert!(
        body.contains(&format!("\"error_id\":{expected}")),
        "expr={expr}, body={body}"
      );
    }

    // SQL CAST rejects values above i64::MAX with 22003 before plugin dispatch;
    // datum_i64's Uint8 overflow rejection is covered directly above.
    let overflow_sql = format!("SELECT anydb.trigger_replay(CAST('{over_i64}'::u64 AS bigint))");
    let overflow = expect_err(&mut sess_admin, &overflow_sql).await?;
    assert_eq!(overflow.sqlstate, "22003", "{}", overflow.message);

    // NULL and negative values across integer-accepting control plugins.
    let null_trigger =
      expect_err(&mut sess_admin, "SELECT anydb.trigger_replay(NULL::bigint)").await?;
    assert_eq!(null_trigger.sqlstate, "22023");
    assert!(
      null_trigger.message.contains("error_id must be bigint"),
      "{}",
      null_trigger.message
    );
    let neg_trigger =
      expect_err(&mut sess_admin, "SELECT anydb.trigger_replay(-1::bigint)").await?;
    assert_eq!(neg_trigger.sqlstate, "22023");
    assert!(
      neg_trigger
        .message
        .contains("error_id must be non-negative"),
      "{}",
      neg_trigger.message
    );

    let zone_ok = cell(
      &exec(
        &mut sess_admin,
        "SELECT anydb.dns_zone_set('v.example.com', 1::int4)::text",
      )
      .await?,
      0,
      0,
    );
    assert!(zone_ok.contains("\"zone_kind\":1"), "{zone_ok}");
    let null_dns = expect_err(
      &mut sess_admin,
      "SELECT anydb.dns_zone_set('v.example.com', NULL::int4)",
    )
    .await?;
    assert_eq!(null_dns.sqlstate, "22023");
    assert!(
      null_dns.message.contains("zone_kind cannot be NULL"),
      "{}",
      null_dns.message
    );

    let null_s3 = expect_err(
      &mut sess_admin,
      "SELECT anydb.s3_key_new(NULL::bigint, 'lg514-secret')",
    )
    .await?;
    assert_eq!(null_s3.sqlstate, "22023");
    assert!(
      null_s3.message.contains("principal_id must be bigint"),
      "{}",
      null_s3.message
    );
    assert!(!null_s3.message.contains("lg514-secret"));

    for bad_principal in ["0::bigint", "-1::bigint"] {
      let sql = format!("SELECT anydb.s3_key_new({bad_principal}, 'lg514-secret')");
      let err = expect_err(&mut sess_admin, &sql).await?;
      assert_eq!(err.sqlstate, "22023");
      assert!(
        err.message.contains("principal_id must be positive"),
        "{}",
        err.message
      );
      assert!(!err.message.contains("lg514-secret"));
    }

    let ls_null = cell(
      &exec(&mut sess_admin, "SELECT anydb.token_ls(NULL::bigint)::text").await?,
      0,
      0,
    );
    assert!(ls_null.contains("\"ok\":true"), "{ls_null}");

    let revoke_null =
      expect_err(&mut sess_admin, "SELECT anydb.token_revoke(NULL::bigint)").await?;
    assert_eq!(revoke_null.sqlstate, "22023");
    assert!(
      revoke_null.message.contains("credential_id cannot be NULL"),
      "{}",
      revoke_null.message
    );

    let cap_null = expect_err(&mut sess_admin, "SELECT anydb.token_new('x', NULL::bigint)").await?;
    assert_eq!(cap_null.sqlstate, "22023");
    assert!(
      cap_null.message.contains("cap_mask must be bigint"),
      "{}",
      cap_null.message
    );

    Ok(())
  }))
}

#[test]
fn control_plugins_cover_ok_invalid_jsonb_and_diag_errors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let Fixture {
      engine,
      mut sess_admin,
      mut sess_viewer,
      admin_id,
      ..
    } = setup_fixture("lg514_plg_org", "lg514_plg_db").await?;

    // 1. auth control plugin: success and TenantErr diagnostic mapping.
    let issued = cell(
      &exec(&mut sess_admin, "SELECT anydb.token_new('lg514')::text").await?,
      0,
      0,
    );
    assert!(issued.contains("\"ok\":true"), "{issued}");
    let cred_id = json_u64_field(&issued, "credential_id")
      .ok_or("missing credential_id in token_new payload")?;
    let listed = cell(
      &exec(&mut sess_admin, "SELECT anydb.token_ls()::text").await?,
      0,
      0,
    );
    assert!(listed.contains("\"label\":\"lg514\""), "{listed}");
    let revoked = cell(
      &exec(
        &mut sess_admin,
        &format!("SELECT anydb.token_revoke({cred_id}::bigint)::text"),
      )
      .await?,
      0,
      0,
    );
    assert!(revoked.contains("\"revoked\":true"), "{revoked}");

    let auth_not_found =
      expect_err(&mut sess_admin, "SELECT anydb.token_revoke(999999::bigint)").await?;
    assert_eq!(auth_not_found.sqlstate, "42704");
    assert!(
      auth_not_found.message.contains("resource not found"),
      "{}",
      auth_not_found.message
    );

    let auth_invalid = expect_err(
      &mut sess_admin,
      "SELECT anydb.token_new('empty_mask', 0::bigint, 0::bigint)",
    )
    .await?;
    assert_eq!(auth_invalid.sqlstate, "22023");
    assert!(
      auth_invalid
        .message
        .contains("api token engine scope cannot be empty"),
      "{}",
      auth_invalid.message
    );

    let auth_denied = expect_err(
      &mut sess_viewer,
      &format!("SELECT anydb.token_ls({admin_id}::bigint)"),
    )
    .await?;
    assert_eq!(auth_denied.sqlstate, "42501");
    assert!(
      auth_denied.message.contains("permission denied"),
      "{}",
      auth_denied.message
    );

    let auth_unregistered = expect_err(&mut sess_admin, "SELECT anydb.valkey_enable()").await?;
    assert_eq!(auth_unregistered.sqlstate, "XX000");
    assert!(
      auth_unregistered
        .message
        .contains("engine is not registered"),
      "{}",
      auth_unregistered.message
    );

    // 2. dns, s3, tls_cert, and trigger plugins: success, invalid jsonb, and backend diag.
    let dns_mode = Rc::new(Cell::new(ReplyMode::Ok));
    let s3_mode = Rc::new(Cell::new(ReplyMode::Ok));
    let tls_mode = Rc::new(Cell::new(ReplyMode::Ok));
    let trigger_mode = Rc::new(Cell::new(ReplyMode::Ok));
    let last_error_id = Rc::new(Cell::new(0_u64));

    engine.set_dns_bridge(Some(Rc::new(FakeDnsBridge {
      mode: Rc::clone(&dns_mode),
    })));
    engine.set_s3_cred_bridge(Some(Rc::new(FakeS3Bridge {
      mode: Rc::clone(&s3_mode),
    })));
    engine.set_tls_cert_bridge(Some(Rc::new(FakeTlsBridge {
      mode: Rc::clone(&tls_mode),
    })));
    engine.set_trigger_bridge(Some(Rc::new(FakeTriggerBridge {
      mode: Rc::clone(&trigger_mode),
      last_error_id,
    })));

    let dns_sql = "SELECT anydb.dns_zone_set('lg514.example.com')::text";
    let s3_sql = format!("SELECT anydb.s3_key_new({admin_id}::bigint, 'lg514-secret')::text");
    let tls_sql = "SELECT anydb.tls_cert_set('lg514.example.com', 'cert-pem', 'key-pem')::text";
    let trigger_sql = "SELECT anydb.trigger_replay(42::bigint)::text";

    let dns_ok = cell(&exec(&mut sess_admin, dns_sql).await?, 0, 0);
    assert!(dns_ok.contains("\"ok\":true"), "{dns_ok}");
    let s3_ok = cell(&exec(&mut sess_admin, &s3_sql).await?, 0, 0);
    assert!(s3_ok.contains("\"ok\":true"), "{s3_ok}");
    let tls_ok = cell(&exec(&mut sess_admin, tls_sql).await?, 0, 0);
    assert!(tls_ok.contains("\"ok\":true"), "{tls_ok}");
    let trigger_ok = cell(&exec(&mut sess_admin, trigger_sql).await?, 0, 0);
    assert!(trigger_ok.contains("\"ok\":true"), "{trigger_ok}");
    assert!(trigger_ok.contains("\"error_id\":42"), "{trigger_ok}");

    dns_mode.set(ReplyMode::BadJson);
    s3_mode.set(ReplyMode::BadJson);
    tls_mode.set(ReplyMode::BadJson);
    trigger_mode.set(ReplyMode::BadJson);

    for (label, sql) in [
      ("dns", dns_sql),
      ("s3", s3_sql.as_str()),
      ("tls_cert", tls_sql),
      ("trigger", trigger_sql),
    ] {
      let err = expect_err(&mut sess_admin, sql).await?;
      assert_eq!(err.sqlstate, "XX000", "{label}: {}", err.message);
      assert!(
        err.message.contains(INVALID_JSON_ERR),
        "{label}: {}",
        err.message
      );
      assert!(!err.message.contains("lg514-secret"), "{label}");
      assert!(!err.message.contains("key-pem"), "{label}");
    }

    dns_mode.set(ReplyMode::ErrDiag);
    s3_mode.set(ReplyMode::ErrDiag);
    tls_mode.set(ReplyMode::ErrDiag);
    trigger_mode.set(ReplyMode::ErrDiag);

    for (label, sql, expected_state, expected_msg) in [
      ("dns", dns_sql, "23505", "dns conflict sentinel"),
      ("s3", s3_sql.as_str(), "22023", "s3 diagnostic sentinel"),
      ("tls_cert", tls_sql, "22023", "tls diagnostic sentinel"),
      (
        "trigger",
        trigger_sql,
        "55000",
        "trigger diagnostic sentinel",
      ),
    ] {
      let err = expect_err(&mut sess_admin, sql).await?;
      assert_eq!(err.sqlstate, expected_state, "{label}: {}", err.message);
      assert!(
        err.message.contains(expected_msg),
        "{label}: {}",
        err.message
      );
      assert!(!err.message.contains("lg514-secret"), "{label}");
      assert!(!err.message.contains("key-pem"), "{label}");
    }

    Ok(())
  }))
}
