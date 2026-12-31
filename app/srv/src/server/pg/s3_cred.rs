//! Production `S3CredBridge` backed by the tenant control plane and S3 gateway auth.

use core::{future::Future, pin::Pin};
use std::rc::Rc;

use anydb_pg_engine::{S3CredBridge, S3Result, S3ScopedKeyReq, S3SqlErr};
use anydb_s3_gateway::{
  S3ErrCode, S3Error,
  auth::{
    S3ScopedCred, S3ScopedCredReq, provision_s3_credential, provision_s3_scoped_credential,
    revoke_s3_credential,
  },
  decode_s3_access_key,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{AuthSession, CAP_TENANT_ADMIN, CapMask, TriggerCtx};
use anydb_spi_type::{EngineId, PrincipalId, TenantId};
use anydb_tenant::{CredentialRecord, Error as TenantError, PrincipalRecord, TenantPlane};
use serde::Serialize;

#[derive(Serialize)]
struct CreateKeyResp<'a> {
  ok: bool,
  access_key: &'a str,
  credential_id: u64,
  tenant_id: u64,
  principal_id: u64,
  created_ms: u64,
}

#[derive(Serialize)]
struct ScopedKeyResp<'a> {
  ok: bool,
  access_key: &'a str,
  credential_id: u64,
  tenant_id: u64,
  principal_id: u64,
  bucket: &'a str,
  key_prefix: &'a str,
  cap_mask: u64,
  max_object_bytes: u64,
  expires_ms: u64,
  security_token: &'a str,
}

/// `!Send` bridge backed by one core's `TenantPlane`.
pub(crate) struct TenantS3CredBridge<B: KvStore + Clone + 'static> {
  plane: Rc<TenantPlane<B>>,
}

impl<B: KvStore + Clone + 'static> TenantS3CredBridge<B> {
  /// Wraps the control plane of one core into an engine-facing credential bridge.
  pub(crate) fn new(plane: Rc<TenantPlane<B>>) -> Self {
    Self { plane }
  }

  async fn authorize(
    &self,
    tenant_id: TenantId,
    principal_id: PrincipalId,
  ) -> S3Result<AuthSession> {
    let principal = self
      .plane
      .get_principal(tenant_id, principal_id.get())
      .await
      .map_err(map_tenant_err)?
      .ok_or_else(|| {
        S3SqlErr::new(
          "42501",
          "permission denied: authenticated principal is unavailable",
        )
      })?;
    if !principal.enabled || (principal.cap_mask & CAP_TENANT_ADMIN) == 0 {
      return Err(S3SqlErr::new(
        "42501",
        "permission denied: CAP_TENANT_ADMIN required for s3 operations",
      ));
    }
    Ok(AuthSession {
      tenant_id,
      principal_id,
      engine_id: EngineId::S3,
      cap_mask: CapMask::from_raw(principal.cap_mask),
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    })
  }

  async fn require_tenant_principal(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
  ) -> S3Result<PrincipalRecord> {
    let principal = self
      .plane
      .get_principal(tenant_id, principal_id)
      .await
      .map_err(map_tenant_err)?
      .ok_or_else(|| {
        S3SqlErr::new(
          "42501",
          "permission denied: target principal is not in the caller tenant",
        )
      })?;
    if principal.tenant_id != tenant_id.get() {
      return Err(S3SqlErr::new(
        "42501",
        "permission denied: target principal is not in the caller tenant",
      ));
    }
    Ok(principal)
  }
}

impl<B: KvStore + Clone + 'static> S3CredBridge for TenantS3CredBridge<B> {
  fn create_key<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    principal_id: u64,
    secret: &'a str,
  ) -> Pin<Box<dyn Future<Output = S3Result<String>> + 'a>> {
    Box::pin(async move {
      let caller = self.authorize(tenant_id, caller_principal_id).await?;
      self
        .require_tenant_principal(tenant_id, principal_id)
        .await?;
      let (access_key, record) =
        provision_s3_credential(&self.plane, &caller, principal_id, secret.as_bytes())
          .await
          .map_err(map_s3_err)?;
      render_create_key(&access_key, &record)
    })
  }

  fn create_scoped_key<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    req: S3ScopedKeyReq<'a>,
  ) -> Pin<Box<dyn Future<Output = S3Result<String>> + 'a>> {
    Box::pin(async move {
      let caller = self.authorize(tenant_id, caller_principal_id).await?;
      let req = S3ScopedCredReq {
        principal_id: caller_principal_id.get(),
        secret: req.secret.as_bytes(),
        bucket: req.bucket,
        key_prefix: req.key_prefix,
        cap_mask: req.cap_mask,
        max_object_bytes: req.max_object_bytes,
        ttl_secs: req.ttl_secs,
      };
      let cred = provision_s3_scoped_credential(&self.plane, &caller, &req)
        .await
        .map_err(map_s3_err)?;
      render_scoped_key(tenant_id, caller_principal_id, &cred)
    })
  }

  fn revoke_key<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    access_key: &'a str,
  ) -> Pin<Box<dyn Future<Output = S3Result<String>> + 'a>> {
    Box::pin(async move {
      let caller = self.authorize(tenant_id, caller_principal_id).await?;
      if let Some(decoded) = decode_s3_access_key(access_key)
        && decoded.tenant_id() != Some(tenant_id)
      {
        return Err(S3SqlErr::new(
          "42501",
          "permission denied: credential belongs to another tenant",
        ));
      }
      let revoked = revoke_s3_credential(&self.plane, &caller, access_key)
        .await
        .map_err(map_s3_err)?;
      Ok(format!("{{\"ok\":true,\"revoked\":{revoked}}}"))
    })
  }
}

/// Wraps the core tenant plane into the engine-facing S3 credential bridge.
#[must_use]
pub(crate) fn s3_cred_bridge<B: KvStore + Clone + 'static>(
  plane: Rc<TenantPlane<B>>,
) -> Rc<dyn S3CredBridge> {
  Rc::new(TenantS3CredBridge::new(plane))
}

fn render_create_key(access_key: &str, record: &CredentialRecord) -> S3Result<String> {
  let resp = CreateKeyResp {
    ok: true,
    access_key,
    credential_id: record.credential_id,
    tenant_id: record.tenant_id,
    principal_id: record.principal_id,
    created_ms: record.created_ms,
  };
  sonic_rs::to_string(&resp)
    .map_err(|_| S3SqlErr::new("XX000", "s3 credential response serialization failed"))
}

fn render_scoped_key(
  tenant_id: TenantId,
  caller_principal_id: PrincipalId,
  cred: &S3ScopedCred,
) -> S3Result<String> {
  let resp = ScopedKeyResp {
    ok: true,
    access_key: &cred.access_key,
    credential_id: cred.credential_id,
    tenant_id: tenant_id.get(),
    principal_id: caller_principal_id.get(),
    bucket: &cred.bucket,
    key_prefix: &cred.key_prefix,
    cap_mask: cred.cap_mask,
    max_object_bytes: cred.max_object_bytes,
    expires_ms: cred.expires_ms,
    security_token: &cred.security_token,
  };
  sonic_rs::to_string(&resp)
    .map_err(|_| S3SqlErr::new("XX000", "s3 credential response serialization failed"))
}

fn map_tenant_err(err: TenantError) -> S3SqlErr {
  S3SqlErr::new("XX000", err.to_string())
}

fn map_s3_err(err: S3Error) -> S3SqlErr {
  let sqlstate = match err.code() {
    S3ErrCode::AccessDenied | S3ErrCode::InvalidAccessKeyId | S3ErrCode::SignatureDoesNotMatch => {
      "42501"
    }
    S3ErrCode::InvalidArgument | S3ErrCode::InvalidBucketName | S3ErrCode::InvalidUri => "22023",
    _ => "XX000",
  };
  S3SqlErr::new(sqlstate, err.message().to_owned())
}
