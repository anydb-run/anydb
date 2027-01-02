//! Self-routing `adb1` API token issuance, verification, listing, and revocation.

use anydb_base::crypto::{SHA256_LEN, ct_eq, random_fill, sha256};
use anydb_rel_sys::{CredentialRow, CredentialRowKey, GrantRow, PrincipalRow, PrincipalRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey};
use anydb_spi_tenant::{
  ApiTokenInfo, ApiTokenIssueReq, ApiTokenIssued, ApiTokenListReq, ApiTokenPrincipal,
  ApiTokenRevokeReq, ApiTokenVerifyReq, CAP_CLUSTER_ADMIN, CapMask, TenantErr,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, RowScratch, TenantId};

use crate::{
  error::{Error, Result},
  key::{AllocCategory, decode_row_buf, insert_only},
  model::is_grant_active,
  plane::TenantPlane,
};

/// Credential kind tag stored in `credential.kind` for `adb1` API tokens.
pub const CRED_KIND_API_TOKEN: u8 = 3;
/// Self-routing API token wire prefix.
pub const API_TOKEN_PREFIX: &str = "adb1";
/// Explicit version of the encoded API token verifier.
pub const API_TOKEN_VERIFIER_VERSION: u8 = 1;
/// Control-plane engine id used to colocate API token rows in `credential`.
const API_TOKEN_ENGINE: EngineId = EngineId::SYS;
/// Random secret byte length for one API token.
const API_TOKEN_SECRET_LEN: usize = 32;
/// Minimum timestamp gap between `last_used_ms` writes.
const TOKEN_LAST_USED_THROTTLE_MS: u64 = 60_000;
/// Maximum accepted token label length in bytes.
const API_TOKEN_LABEL_MAX_BYTE: usize = 128;
/// Paging limit for tenant credential scans.
const TOKEN_SCAN_PAGE_LIMIT: usize = 64;

/// Versioned verifier payload stored in `credential.verifier` for one `adb1` token.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct ApiTokenVerifierV1 {
  /// Explicit verifier format version, always [`API_TOKEN_VERIFIER_VERSION`].
  pub version: u8,
  /// SHA-256 digest of the plaintext secret.
  pub secret_sha256: [u8; SHA256_LEN],
  /// Raw engine scope bitmask.
  pub engine_mask: u64,
  /// Raw capability scope bitmask.
  pub cap_mask: u64,
  /// Optional resource scope identifier.
  pub resource_id: Option<u64>,
  /// Human-readable token label.
  pub label: String,
}

fn invalid_token() -> Error {
  Error::Spi(TenantErr::InvalidCredential)
}

fn invalid_arg(message: &'static str) -> Error {
  Error::Spi(TenantErr::InvalidArgument(message))
}

fn token_within_caller_scope(
  caller_cap: CapMask,
  caller_engine_mask: Option<EngineMask>,
  caller_resource_id: Option<ResourceId>,
  token_engine_mask: EngineMask,
  token_cap_mask: CapMask,
  token_resource_id: Option<u64>,
) -> bool {
  if !caller_cap.contains(token_cap_mask) {
    return false;
  }
  if let Some(caller_mask) = caller_engine_mask
    && caller_mask.intersect(token_engine_mask) != token_engine_mask
  {
    return false;
  }
  if let Some(caller_resource) = caller_resource_id
    && token_resource_id != Some(caller_resource.get())
  {
    return false;
  }
  true
}

fn parse_api_token(raw: &str) -> Result<(TenantId, u64, &str)> {
  let mut parts = raw.splitn(4, '.');
  let Some(prefix) = parts.next() else {
    return Err(invalid_token());
  };
  let Some(tenant_raw) = parts.next() else {
    return Err(invalid_token());
  };
  let Some(key_raw) = parts.next() else {
    return Err(invalid_token());
  };
  let Some(secret) = parts.next() else {
    return Err(invalid_token());
  };
  if prefix != API_TOKEN_PREFIX || secret.is_empty() {
    return Err(invalid_token());
  }
  let tenant_raw = tenant_raw.parse::<u64>().map_err(|_| invalid_token())?;
  let tenant_id = TenantId::new(tenant_raw).ok_or_else(invalid_token)?;
  let key_id = key_raw.parse::<u64>().map_err(|_| invalid_token())?;
  if key_id == 0 {
    return Err(invalid_token());
  }
  Ok((tenant_id, key_id, secret))
}

fn decode_verifier(raw: &[u8]) -> Result<ApiTokenVerifierV1> {
  let verifier =
    icode::decode_exact_with_budget::<ApiTokenVerifierV1>(raw, API_TOKEN_LABEL_MAX_BYTE, 1024)
      .map_err(|_| Error::InvalidRow("corrupt api token verifier"))?;
  if verifier.version != API_TOKEN_VERIFIER_VERSION
    || verifier.label.len() > API_TOKEN_LABEL_MAX_BYTE
    || verifier.label.chars().any(char::is_control)
  {
    return Err(Error::InvalidRow("corrupt api token verifier"));
  }
  Ok(verifier)
}

async fn active_principal_in_txn<S: KvStore + Clone>(
  txn: &anydb_store::KvRelTxn<S>,
  tenant_id: TenantId,
  principal_id: u64,
) -> Result<PrincipalRow> {
  let row = PrincipalRow::get(
    txn,
    &PrincipalRowKey {
      tenant_id: tenant_id.get(),
      principal_id,
    },
  )
  .await?
  .ok_or(Error::PermissionDenied)?;
  if row.tenant_id != tenant_id.get() || row.disabled || row.frozen {
    return Err(Error::PermissionDenied);
  }
  Ok(row)
}

async fn grant_mask_in_txn<S: KvStore + Clone>(
  txn: &anydb_store::KvRelTxn<S>,
  tenant_id: TenantId,
  principal_id: u64,
  resource_id: Option<u64>,
  now_ms: u64,
) -> Result<u64> {
  if let Some(resource_id) = resource_id
    && let Some(row) =
      GrantRow::lookup(txn, tenant_id.get(), Some(resource_id), principal_id).await?
  {
    return Ok(if is_grant_active(row.expires_ms, now_ms) {
      row.cap_mask
    } else {
      0
    });
  }
  let Some(row) = GrantRow::lookup(txn, tenant_id.get(), None, principal_id).await? else {
    return Ok(0);
  };
  Ok(if is_grant_active(row.expires_ms, now_ms) {
    row.cap_mask
  } else {
    0
  })
}

pub(crate) async fn caller_effective_cap<S: KvStore + Clone>(
  plane: &TenantPlane<S>,
  tenant_id: TenantId,
  caller_principal_id: PrincipalId,
  caller_scope: Option<CapMask>,
) -> Result<CapMask> {
  let txn = plane.begin_rel(tenant_id, PrincipalRow::TABLE).await?;
  let result = async {
    let caller = active_principal_in_txn(&txn, tenant_id, caller_principal_id.get()).await?;
    let grant_mask = grant_mask_in_txn(
      &txn,
      tenant_id,
      caller.principal_id,
      None,
      plane.current_ms(),
    )
    .await?;
    let granted = CapMask::from_raw(grant_mask);
    Ok(granted.intersect(caller_scope.unwrap_or(CapMask::ALL)))
  }
  .await;
  txn.rollback().await?;
  result
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Issues one self-routing `adb1` API token and returns the plaintext secret once.
  pub async fn issue_api_token(&self, req: ApiTokenIssueReq<'_>) -> Result<ApiTokenIssued> {
    let tenant_id = req.tenant_id;
    let Some(meta) = self.load_tenant(tenant_id).await? else {
      return Err(Error::NotFound);
    };
    if meta.suspended {
      return Err(Error::GateBlocked);
    }
    if req.label.len() > API_TOKEN_LABEL_MAX_BYTE || req.label.chars().any(char::is_control) {
      return Err(invalid_arg("invalid api token label"));
    }
    if req.engine_mask.is_empty() {
      return Err(invalid_arg("api token engine scope cannot be empty"));
    }
    let now = self.current_ms();
    if let Some(expires_ms) = req.expires_ms
      && expires_ms <= now
    {
      return Err(invalid_arg("api token expiration must be in the future"));
    }
    let caller_cap =
      caller_effective_cap(self, tenant_id, req.caller_principal_id, req.caller_scope).await?;
    let caller_is_tenant_admin = caller_cap.contains(CapMask::TENANT_ADMIN);
    let caller_is_cluster_admin =
      tenant_id.is_root() && caller_cap.contains(CapMask::CLUSTER_ADMIN);
    let requested_cap = req.cap_mask;
    if requested_cap.contains(CapMask::CLUSTER_ADMIN) && !caller_is_cluster_admin {
      return Err(Error::PermissionDenied);
    }
    if req.caller_scope.is_some() && !caller_cap.contains(requested_cap) {
      return Err(Error::PermissionDenied);
    }
    if let Some(caller_engine_mask) = req.caller_engine_mask
      && caller_engine_mask.intersect(req.engine_mask) != req.engine_mask
    {
      return Err(Error::PermissionDenied);
    }
    if let Some(caller_resource_id) = req.caller_resource_id
      && req.resource_id != Some(caller_resource_id)
    {
      return Err(Error::PermissionDenied);
    }
    let target_principal_id = req.principal_id.unwrap_or(req.caller_principal_id);
    if !caller_is_tenant_admin {
      if target_principal_id != req.caller_principal_id {
        return Err(Error::PermissionDenied);
      }
      if !caller_cap.contains(requested_cap) {
        return Err(Error::PermissionDenied);
      }
    }
    let txn = self.begin_rel(tenant_id, PrincipalRow::TABLE).await?;
    let target = active_principal_in_txn(&txn, tenant_id, target_principal_id.get()).await;
    txn.rollback().await?;
    let target = target?;

    let credential_id = self.next_global_id(AllocCategory::Credential).await?;
    let key_id = credential_id.to_string();
    let mut secret_bytes = [0u8; API_TOKEN_SECRET_LEN];
    random_fill(&mut secret_bytes)
      .map_err(|_| Error::Spi(TenantErr::Backend(Box::from("random source unavailable"))))?;
    let secret_hex = byte_hex::encode_hex(&secret_bytes);
    let verifier = ApiTokenVerifierV1 {
      version: API_TOKEN_VERIFIER_VERSION,
      secret_sha256: sha256(secret_hex.as_bytes()),
      engine_mask: req.engine_mask.raw(),
      cap_mask: requested_cap.raw(),
      resource_id: req.resource_id.map(ResourceId::get),
      label: req.label.to_owned(),
    };
    let verifier_bytes = icode::encode(&verifier);
    let row = CredentialRow {
      credential_id,
      tenant_id: tenant_id.get(),
      principal_id: target.principal_id,
      engine_id: API_TOKEN_ENGINE.get(),
      kind: CRED_KIND_API_TOKEN,
      cred_key: key_id.clone(),
      verifier: verifier_bytes,
      created_ms: now,
      expires_ms: req.expires_ms,
      last_used_ms: None,
      disabled: false,
    };
    let mut txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    insert_only(&mut txn, &row).await?;
    txn.commit().await?;
    Ok(ApiTokenIssued {
      credential_id,
      tenant_id,
      principal_id: target_principal_id,
      label: req.label.to_owned(),
      engine_mask: req.engine_mask,
      cap_mask: requested_cap,
      resource_id: req.resource_id,
      created_ms: now,
      expires_ms: req.expires_ms,
      token: format!(
        "{API_TOKEN_PREFIX}.{}.{key_id}.{secret_hex}",
        tenant_id.get()
      ),
    })
  }

  /// Lists secret-free API token metadata visible to the caller.
  pub async fn list_api_tokens(&self, req: ApiTokenListReq) -> Result<Vec<ApiTokenInfo>> {
    let tenant_id = req.tenant_id;
    let caller_cap =
      caller_effective_cap(self, tenant_id, req.caller_principal_id, req.caller_scope).await?;
    let caller_is_tenant_admin = caller_cap.contains(CapMask::TENANT_ADMIN);
    let principal_filter = if caller_is_tenant_admin {
      req.principal_id
    } else {
      if let Some(principal_id) = req.principal_id
        && principal_id != req.caller_principal_id
      {
        return Err(Error::PermissionDenied);
      }
      Some(req.caller_principal_id)
    };
    let txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut out = Vec::new();
    loop {
      let range = RowRange::forward(
        shard.clone(),
        start.clone(),
        Vec::new(),
        TOKEN_SCAN_PAGE_LIMIT,
      );
      let mut scan = txn.scan(CredentialRow::TABLE, &range).await?;
      let mut page_cnt = 0usize;
      let mut last_handle: Option<Vec<u8>> = None;
      while page_cnt < TOKEN_SCAN_PAGE_LIMIT
        && scan
          .next_batch(&mut batch, TOKEN_SCAN_PAGE_LIMIT - page_cnt)
          .await?
          > 0
      {
        for raw in batch.iter() {
          page_cnt = page_cnt.saturating_add(1);
          last_handle = Some(raw.handle.to_vec());
          let row: CredentialRow = decode_row_buf(raw, &mut scratch)?;
          if row.tenant_id != tenant_id.get()
            || row.engine_id != API_TOKEN_ENGINE.get()
            || row.kind != CRED_KIND_API_TOKEN
          {
            continue;
          }
          if let Some(filter) = principal_filter
            && row.principal_id != filter.get()
          {
            continue;
          }
          let verifier = match decode_verifier(&row.verifier) {
            Ok(verifier) => verifier,
            Err(err) => {
              drop(scan);
              txn.rollback().await?;
              return Err(err);
            }
          };
          if !token_within_caller_scope(
            caller_cap,
            req.caller_engine_mask,
            req.caller_resource_id,
            EngineMask::from_raw(verifier.engine_mask),
            CapMask::from_raw(verifier.cap_mask),
            verifier.resource_id,
          ) {
            continue;
          }
          let Some(principal_id) = PrincipalId::new(row.principal_id) else {
            drop(scan);
            txn.rollback().await?;
            return Err(Error::InvalidRow("zero principal id in api token"));
          };
          out.push(ApiTokenInfo {
            credential_id: row.credential_id,
            tenant_id,
            principal_id,
            label: verifier.label,
            engine_mask: EngineMask::from_raw(verifier.engine_mask),
            cap_mask: CapMask::from_raw(verifier.cap_mask),
            resource_id: verifier.resource_id.and_then(ResourceId::new),
            created_ms: row.created_ms,
            expires_ms: row.expires_ms,
            last_used_ms: row.last_used_ms,
            enabled: !row.disabled,
          });
        }
      }
      drop(scan);
      if page_cnt < TOKEN_SCAN_PAGE_LIMIT {
        break;
      }
      let Some(mut next_start) = last_handle else {
        break;
      };
      next_start.push(0);
      start = next_start;
    }
    txn.rollback().await?;
    Ok(out)
  }

  /// Disables one API token, making it fail immediately on the next verification.
  pub async fn revoke_api_token(&self, req: ApiTokenRevokeReq) -> Result<bool> {
    let tenant_id = req.tenant_id;
    let caller_cap =
      caller_effective_cap(self, tenant_id, req.caller_principal_id, req.caller_scope).await?;
    let caller_is_tenant_admin = caller_cap.contains(CapMask::TENANT_ADMIN);
    let mut txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let Some(mut row) = CredentialRow::get(
      &txn,
      &CredentialRowKey {
        tenant_id: tenant_id.get(),
        credential_id: req.credential_id,
      },
    )
    .await?
    else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    if row.tenant_id != tenant_id.get()
      || row.engine_id != API_TOKEN_ENGINE.get()
      || row.kind != CRED_KIND_API_TOKEN
    {
      txn.rollback().await?;
      return Err(Error::NotFound);
    }
    if !caller_is_tenant_admin && row.principal_id != req.caller_principal_id.get() {
      txn.rollback().await?;
      return Err(Error::PermissionDenied);
    }
    let allow_corrupt_admin_revoke = caller_is_tenant_admin
      && req.caller_scope.is_none()
      && req.caller_engine_mask.is_none()
      && req.caller_resource_id.is_none()
      && (!tenant_id.is_root() || caller_cap.contains(CapMask::CLUSTER_ADMIN));
    match decode_verifier(&row.verifier) {
      Ok(verifier) => {
        if !token_within_caller_scope(
          caller_cap,
          req.caller_engine_mask,
          req.caller_resource_id,
          EngineMask::from_raw(verifier.engine_mask),
          CapMask::from_raw(verifier.cap_mask),
          verifier.resource_id,
        ) {
          txn.rollback().await?;
          return Err(Error::PermissionDenied);
        }
      }
      Err(err) => {
        if !allow_corrupt_admin_revoke {
          txn.rollback().await?;
          return Err(err);
        }
      }
    }
    if row.disabled {
      txn.rollback().await?;
      return Ok(true);
    }
    row.disabled = true;
    CredentialRow::put(&mut txn, &row).await?;
    txn.commit().await?;
    Ok(true)
  }

  /// Verifies one `adb1` API token and computes its effective capability intersection.
  pub async fn verify_api_token(&self, req: ApiTokenVerifyReq<'_>) -> Result<ApiTokenPrincipal> {
    let (tenant_id, key_id, secret) = parse_api_token(req.token)?;
    let Some(meta) = self.load_tenant(tenant_id).await? else {
      return Err(invalid_token());
    };
    if meta.suspended {
      return Err(Error::GateBlocked);
    }
    let gate = self.load_gate(tenant_id).await?;
    if gate.blocks_engine(req.engine_id) {
      return Err(Error::GateBlocked);
    }
    let now = self.current_ms();
    let mut txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let Some(mut row) = CredentialRow::get(
      &txn,
      &CredentialRowKey {
        tenant_id: tenant_id.get(),
        credential_id: key_id,
      },
    )
    .await?
    else {
      txn.rollback().await?;
      return Err(invalid_token());
    };
    if row.tenant_id != tenant_id.get()
      || row.engine_id != API_TOKEN_ENGINE.get()
      || row.kind != CRED_KIND_API_TOKEN
      || row.disabled
      || row.expires_ms.is_some_and(|expires_ms| now >= expires_ms)
    {
      txn.rollback().await?;
      return Err(invalid_token());
    }
    let Ok(verifier) = decode_verifier(&row.verifier) else {
      txn.rollback().await?;
      return Err(invalid_token());
    };
    let digest = sha256(secret.as_bytes());
    if !ct_eq(&digest, &verifier.secret_sha256) {
      txn.rollback().await?;
      return Err(invalid_token());
    }
    let principal = match active_principal_in_txn(&txn, tenant_id, row.principal_id).await {
      Ok(principal) => principal,
      Err(err) => {
        txn.rollback().await?;
        return Err(err);
      }
    };
    if !EngineMask::from_raw(verifier.engine_mask).contains(req.engine_id) {
      txn.rollback().await?;
      return Err(Error::PermissionDenied);
    }
    if verifier.cap_mask & CAP_CLUSTER_ADMIN != 0 && !tenant_id.is_root() {
      txn.rollback().await?;
      return Err(Error::PermissionDenied);
    }
    let token_resource = verifier.resource_id;
    let req_resource = req.resource_id.map(ResourceId::get);
    if token_resource.is_some() && req_resource.is_none() {
      txn.rollback().await?;
      return Err(Error::PermissionDenied);
    }
    if let (Some(req_resource), Some(token_resource)) = (req_resource, token_resource)
      && req_resource != token_resource
    {
      txn.rollback().await?;
      return Err(Error::PermissionDenied);
    }
    let grant_resource = req_resource.or(token_resource);
    let grant_mask =
      match grant_mask_in_txn(&txn, tenant_id, principal.principal_id, grant_resource, now).await {
        Ok(mask) => mask,
        Err(err) => {
          txn.rollback().await?;
          return Err(err);
        }
      };
    let effective_cap =
      CapMask::from_raw(grant_mask).intersect(CapMask::from_raw(verifier.cap_mask));
    if !effective_cap.contains(req.required_cap) {
      txn.rollback().await?;
      return Err(Error::PermissionDenied);
    }
    if req.require_root_cluster_admin
      && (!tenant_id.is_root() || !effective_cap.contains(CapMask::CLUSTER_ADMIN))
    {
      txn.rollback().await?;
      return Err(Error::PermissionDenied);
    }
    let should_update = row
      .last_used_ms
      .is_none_or(|last| now.saturating_sub(last) >= TOKEN_LAST_USED_THROTTLE_MS);
    if should_update {
      row.last_used_ms = Some(now);
      CredentialRow::put(&mut txn, &row).await?;
      txn.commit().await?;
    } else {
      txn.rollback().await?;
    }
    let Some(principal_id) = PrincipalId::new(row.principal_id) else {
      return Err(invalid_token());
    };
    Ok(ApiTokenPrincipal {
      tenant_id,
      principal_id,
      credential_id: row.credential_id,
      effective_cap,
      engine_mask: EngineMask::from_raw(verifier.engine_mask),
      resource_id: verifier.resource_id.and_then(ResourceId::new),
      label: verifier.label,
    })
  }
}
