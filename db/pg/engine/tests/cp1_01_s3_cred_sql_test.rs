//! Integration tests for `anydb.s3_*` credential control-plane SQL functions (`CP1_01`).

use core::{future::Future, pin::Pin};
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{OrgId, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, PgModule, QueryOutcome, S3CredBridge, S3Result,
  S3ScopedKeyReq, S3SqlErr, auth::try_auth_lookup,
};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{PrincipalId, TenantId};
use hio::MockRuntime;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};
use support::mock_engine;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn json_str_field<'a>(body: &'a str, key: &str) -> Option<&'a str> {
  let needle = format!("\"{key}\":\"");
  let start = body.find(&needle)? + needle.len();
  let rest = &body[start..];
  let end = rest.find('"')?;
  Some(&rest[..end])
}

struct FakeKey {
  access_key: String,
  tenant_id: TenantId,
  revoked: bool,
}

struct FakeState {
  next_id: u64,
  key_li: Vec<FakeKey>,
  principal_tenant_li: Vec<(u64, TenantId)>,
}

impl FakeState {
  fn principal_tenant(&self, principal_id: u64) -> Option<TenantId> {
    self
      .principal_tenant_li
      .iter()
      .find_map(|(id, tid)| (*id == principal_id).then_some(*tid))
  }
}

struct FakeS3Bridge {
  state: Rc<RefCell<FakeState>>,
}

impl FakeS3Bridge {
  fn new(principal_tenant_li: Vec<(u64, TenantId)>) -> (Self, Rc<RefCell<FakeState>>) {
    let state = Rc::new(RefCell::new(FakeState {
      next_id: 1,
      key_li: Vec::new(),
      principal_tenant_li,
    }));
    (
      Self {
        state: Rc::clone(&state),
      },
      state,
    )
  }

  fn allocate(&self, tenant_id: TenantId) -> (u64, String) {
    let mut state = self.state.borrow_mut();
    let id = state.next_id;
    state.next_id = state.next_id.saturating_add(1);
    let access_key = format!(
      "AK{:032X}",
      tenant_id.get().wrapping_mul(1_000).wrapping_add(id)
    );
    state.key_li.push(FakeKey {
      access_key: access_key.clone(),
      tenant_id,
      revoked: false,
    });
    (id, access_key)
  }
}

impl S3CredBridge for FakeS3Bridge {
  fn create_key<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    principal_id: u64,
    secret: &'a str,
  ) -> Pin<Box<dyn Future<Output = S3Result<String>> + 'a>> {
    Box::pin(async move {
      if secret.is_empty() {
        return Err(S3SqlErr::new("22023", "S3 secret key must not be empty"));
      }
      if let Some(owner) = self.state.borrow().principal_tenant(principal_id)
        && owner != tenant_id
      {
        return Err(S3SqlErr::new(
          "42501",
          "permission denied: target principal is not in the caller tenant",
        ));
      }
      let (id, access_key) = self.allocate(tenant_id);
      Ok(format!(
        "{{\"ok\":true,\"access_key\":\"{access_key}\",\"credential_id\":{id},\"tenant_id\":{},\"principal_id\":{principal_id},\"created_ms\":1}}",
        tenant_id.get()
      ))
    })
  }

  fn create_scoped_key<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    req: S3ScopedKeyReq<'a>,
  ) -> Pin<Box<dyn Future<Output = S3Result<String>> + 'a>> {
    Box::pin(async move {
      if req.secret.is_empty() {
        return Err(S3SqlErr::new("22023", "S3 secret key must not be empty"));
      }
      if req.bucket.is_empty() || req.cap_mask == 0 || req.ttl_secs == 0 {
        return Err(S3SqlErr::new("22023", "invalid scoped S3 credential scope"));
      }
      let (id, access_key) = self.allocate(tenant_id);
      let expires_ms = 1_u64.saturating_add(req.ttl_secs.saturating_mul(1_000));
      let security_token = format!("STS.{id:016x}.FAKEMAC");
      Ok(format!(
        "{{\"ok\":true,\"access_key\":\"{access_key}\",\"credential_id\":{id},\"tenant_id\":{},\"principal_id\":{},\"bucket\":\"{}\",\"key_prefix\":\"{}\",\"cap_mask\":{},\"max_object_bytes\":{},\"expires_ms\":{expires_ms},\"security_token\":\"{security_token}\"}}",
        tenant_id.get(),
        caller_principal_id.get(),
        req.bucket,
        req.key_prefix,
        req.cap_mask,
        req.max_object_bytes,
      ))
    })
  }

  fn revoke_key<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    access_key: &'a str,
  ) -> Pin<Box<dyn Future<Output = S3Result<String>> + 'a>> {
    Box::pin(async move {
      let mut state = self.state.borrow_mut();
      let Some(key) = state
        .key_li
        .iter_mut()
        .find(|key| key.access_key == access_key)
      else {
        return Ok(String::from("{\"ok\":true,\"revoked\":false}"));
      };
      if key.tenant_id != tenant_id {
        return Err(S3SqlErr::new(
          "42501",
          "permission denied: credential belongs to another tenant",
        ));
      }
      key.revoked = true;
      Ok(String::from("{\"ok\":true,\"revoked\":true}"))
    })
  }
}

#[test]
fn s3_credential_sql_contract_over_bridge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(mock_engine(&AnyDbConfig::default())?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);

    let (org_a, db_a, admin_a) = engine
      .seed("s3_org_a", "s3_db_a", "admin_a", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, admin_b) = engine
      .seed("s3_org_b", "s3_db_b", "admin_b", TimeoutCeiling::default())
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

    let (bridge, _state) = FakeS3Bridge::new(vec![
      (admin_a.role_id.get(), tid_a),
      (admin_b.role_id.get(), tid_b),
      (viewer_a.role_id.get(), tid_a),
    ]);
    engine.set_s3_cred_bridge(Some(Rc::new(bridge)));

    // 1. create_key returns non-sensitive metadata and never echoes the secret.
    let secret = "topsecretvalue";
    let created = cell(
      &exec(
        &mut sess_a,
        &format!(
          "SELECT anydb.s3_key_new({}::bigint, '{secret}')::text",
          admin_a.role_id.get()
        ),
      )
      .await?,
      0,
      0,
    );
    assert!(created.contains("\"ok\":true"));
    assert!(created.contains(&format!("\"tenant_id\":{}", tid_a.get())));
    assert!(created.contains(&format!("\"principal_id\":{}", admin_a.role_id.get())));
    let access_key = json_str_field(&created, "access_key")
      .ok_or("missing access_key in create_key response")?
      .to_owned();
    assert!(!access_key.is_empty());
    assert!(!created.contains(secret), "secret leaked: {created}");
    assert!(!created.contains("verifier"), "verifier leaked: {created}");
    assert!(!created.contains("\"secret\""), "secret field leaked: {created}");

    // 2. create_scoped_key carries every scope parameter back without the secret.
    let scoped_secret = "scopedsecretvalue";
    let scoped = cell(
      &exec(
        &mut sess_a,
        &format!(
          "SELECT anydb.s3_key_new('bucket-a', 'uploads/', '{scoped_secret}', 3::int4, 4096::bigint, 120::bigint)::text"
        ),
      )
      .await?,
      0,
      0,
    );
    assert!(scoped.contains("\"bucket\":\"bucket-a\""));
    assert!(scoped.contains("\"key_prefix\":\"uploads/\""));
    assert!(scoped.contains("\"cap_mask\":3"));
    assert!(scoped.contains("\"max_object_bytes\":4096"));
    assert!(scoped.contains("\"expires_ms\":120001"));
    assert!(json_str_field(&scoped, "security_token").is_some());
    assert!(!scoped.contains(scoped_secret), "secret leaked: {scoped}");
    assert!(!scoped.contains("verifier"), "verifier leaked: {scoped}");
    assert!(!scoped.contains("\"secret\""), "secret field leaked: {scoped}");

    // 3. revoke_key revokes the caller tenant key and reports the boolean result.
    let revoked = cell(
      &exec(
        &mut sess_a,
        &format!("SELECT anydb.s3_key_revoke('{access_key}')::text"),
      )
      .await?,
      0,
      0,
    );
    assert!(revoked.contains("\"revoked\":true"));

    // 4. Non-admin callers are denied with 42501 for every anydb.s3_* function.
    for sql in [
      format!(
        "SELECT anydb.s3_key_new({}::bigint, '{secret}')",
        admin_a.role_id.get()
      ),
      format!(
        "SELECT anydb.s3_key_new('bucket-a', 'uploads/', '{secret}', 3::int4, 4096::bigint, 120::bigint)"
      ),
      format!("SELECT anydb.s3_key_revoke('{access_key}')"),
    ] {
      let Err(err) = try_exec(&mut sess_viewer, &sql).await else {
        return Err("expected non-admin s3 rejection".into());
      };
      assert_eq!(err.sqlstate, "42501");
      assert!(!err.message.contains(secret), "secret leaked in error: {}", err.message);
    }

    // 5. Cross-tenant revoke and create_key attempts are denied with 42501.
    let Err(cross_revoke) = try_exec(
      &mut sess_b,
      &format!("SELECT anydb.s3_key_revoke('{access_key}')"),
    )
    .await
    else {
      return Err("expected cross-tenant revoke rejection".into());
    };
    assert_eq!(cross_revoke.sqlstate, "42501");
    let Err(cross_create) = try_exec(
      &mut sess_b,
      &format!(
        "SELECT anydb.s3_key_new({}::bigint, '{secret}')",
        admin_a.role_id.get()
      ),
    )
    .await
    else {
      return Err("expected cross-tenant create_key rejection".into());
    };
    assert_eq!(cross_create.sqlstate, "42501");

    // 6. Unmounted bridge reports explicit 0A000 feature unavailability.
    engine.set_s3_cred_bridge(None);
    let Err(no_bridge) = try_exec(
      &mut sess_a,
      &format!(
        "SELECT anydb.s3_key_new({}::bigint, '{secret}')",
        admin_a.role_id.get()
      ),
    )
    .await
    else {
      return Err("expected unmounted bridge rejection".into());
    };
    assert_eq!(no_bridge.sqlstate, "0A000");
    assert!(!no_bridge.message.contains(secret));
    assert!(!no_bridge.message.contains("verifier"));

    Ok(())
  }))
}
