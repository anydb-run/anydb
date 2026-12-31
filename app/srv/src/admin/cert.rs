//! Worker channel contract and validation core for TLS certificate upserts (`EM1_04`).

use core::fmt;
#[cfg(feature = "mail_send")]
use core::num::NonZeroU64;
#[cfg(feature = "mail_send")]
use core::result::Result as CoreResult;

#[cfg(feature = "mail_send")]
use anydb_base::encode_hex;
#[cfg(feature = "mail_send")]
use anydb_mail_core::DkimKeyring;
#[cfg(feature = "mail_send")]
use anydb_mail_server::cert::{
  TlsCertUpsertInput, normalize_tls_host, tls_cert_row_key, upsert_tls_cert_kv,
};
#[cfg(feature = "mail_send")]
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_rel::{
  RowKeyAad, SpiRowCodec, discover_colocated_tenants, ordkey, row_key, try_encode_spi_key_col,
  unique_index_key,
};
#[cfg(feature = "mail_send")]
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx, sys_table_id};
#[cfg(feature = "mail_send")]
use anydb_spi_type::{
  ColId, ColSchema, Datum, EngineId, IndexId, KeyspaceId, PrincipalId, RowScratch, SqlType,
  TenantId,
};
#[cfg(feature = "mail_send")]
use anydb_tenant::{CertEventKind, CertEventPayload, TenantPlane};
#[cfg(feature = "mail_send")]
use hio_cert::{validate_cert_key_pair, validate_cert_validity, validate_pem_bundle_syntax};
#[cfg(feature = "mail_send")]
use hio_http_base::vocab::StatusCode;
use serde::{Deserialize, Serialize};
#[cfg(feature = "mail_send")]
use x509_lite::extract_pem_leaf_sha256;
use x509_lite::extract_pem_validity_ms;

/// Renewal warning window used to classify near-expiry certificate upserts.
#[cfg(feature = "mail_send")]
const CERT_EXPIRING_WINDOW_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// Strict JSON request body for TLS certificate upserts.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsCertUpsertReq {
  /// Owning non-zero tenant identifier.
  pub tenant_id: u64,
  /// Exact or single-label wildcard host name (`mail.example.org` or `*.example.org`).
  pub host_norm: String,
  /// Full certificate chain in PEM encoding (leaf first).
  pub cert_pem: String,
  /// Unencrypted private key in PEM encoding (never logged or written plaintext).
  pub key_pem: String,
}

/// Strict JSON success response returned by a TLS certificate upsert.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TlsCertUpsertResp {
  /// Always `true` on success.
  pub ok: bool,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Canonical normalized host name.
  pub host_norm: String,
  /// Strictly monotonic per-host version stored in `tls_cert_store`.
  pub version: u64,
  /// Leaf certificate validity start in Unix milliseconds.
  pub not_before_ms: u64,
  /// Leaf certificate validity end in Unix milliseconds.
  pub not_after_ms: u64,
  /// Whether the payload matched the active certificate and key without bumping version.
  pub unchanged: bool,
}

/// Safe diagnostic error returned by cross-core `tls_cert_store` upserts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsCertUpsertErr {
  /// HTTP status code returned to the caller (`400` or `503`/`500`).
  pub status: u16,
  /// Secret-free diagnostic message.
  pub message: String,
}

/// Validated upsert command handed to a KV-owning core.
pub struct TlsCertUpsertCmd {
  /// Normalized target tenant identifier.
  pub tenant_id: u64,
  /// Normalized host name.
  pub host_norm: String,
  /// Validated certificate chain PEM.
  pub cert_pem: String,
  /// Validated private key PEM.
  pub key_pem: String,
  /// Parsed leaf certificate `notBefore` in Unix milliseconds.
  pub not_before_ms: u64,
  /// Parsed leaf certificate `notAfter` in Unix milliseconds.
  pub not_after_ms: u64,
  /// Request receipt timestamp in Unix milliseconds.
  pub now_ms: u64,
}

impl fmt::Debug for TlsCertUpsertCmd {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("TlsCertUpsertCmd")
      .field("tenant_id", &self.tenant_id)
      .field("host_norm", &self.host_norm)
      .field("not_before_ms", &self.not_before_ms)
      .field("not_after_ms", &self.not_after_ms)
      .field("now_ms", &self.now_ms)
      .finish_non_exhaustive()
  }
}

/// Validates PEM syntax, rustls cryptographic key-pair match, and X.509 validity window.
#[cfg(feature = "mail_send")]
pub async fn validate_upsert_request(
  req: &TlsCertUpsertReq,
  now_ms: u64,
) -> CoreResult<(String, u64, u64), TlsCertUpsertErr> {
  if req.tenant_id == 0 {
    return Err(bad_req("tenant_id must be non-zero"));
  }
  let Some(host_norm) = normalize_tls_host(&req.host_norm) else {
    return Err(bad_req("invalid host_norm"));
  };
  if let Err(err) = validate_pem_bundle_syntax(&req.cert_pem, &req.key_pem) {
    return Err(bad_req(&err));
  }
  let (not_before_ms, not_after_ms) = validate_cert_validity(&req.cert_pem, now_ms)
    .map_err(|_| bad_req("certificate validity window is invalid or expired"))?;
  validate_cert_key_pair(&req.cert_pem, &req.key_pem)
    .map_err(|_| bad_req("certificate chain and private key mismatch"))?;
  Ok((host_norm, not_before_ms, not_after_ms))
}

/// Executes one validated [`TlsCertUpsertCmd`] against `kv` using `keyring`.
#[cfg(feature = "mail_send")]
pub async fn execute_tls_cert_upsert<B: KvStore + Clone>(
  kv: &B,
  keyring: &DkimKeyring,
  cmd: &TlsCertUpsertCmd,
) -> CoreResult<TlsCertUpsertResp, TlsCertUpsertErr> {
  if cmd.tenant_id == 0 {
    return Err(bad_req("tenant_id must be non-zero"));
  }
  let host_norm = normalize_tls_host(&cmd.host_norm).ok_or_else(|| bad_req("invalid host_norm"))?;
  let (not_before_ms, not_after_ms) = validate_cert_validity(&cmd.cert_pem, cmd.now_ms)
    .map_err(|_| bad_req("certificate validity window is invalid or expired"))?;
  if cmd.not_before_ms != not_before_ms || cmd.not_after_ms != not_after_ms {
    return Err(bad_req("certificate validity window is invalid or expired"));
  }
  let fingerprint = extract_pem_leaf_sha256(&cmd.cert_pem).map(|digest| encode_hex(&digest));
  if let Err(err) = verify_host_ownership(kv, cmd.tenant_id, &host_norm).await {
    if let Some(fp) = fingerprint.as_deref() {
      emit_cert_control_event(
        kv,
        CertEventPayload {
          tenant_id: cmd.tenant_id,
          domain: host_norm.clone(),
          cert_version: 0,
          fingerprint_sha256: fp.to_owned(),
          not_after_ms: cmd.not_after_ms,
          event_kind: CertEventKind::Failed,
        },
      )
      .await;
    }
    return Err(err);
  }
  let out = match upsert_tls_cert_kv(
    kv,
    keyring,
    TlsCertUpsertInput {
      tenant_id: cmd.tenant_id,
      raw_host: &host_norm,
      cert_pem: &cmd.cert_pem,
      key_pem: &cmd.key_pem,
      not_before_ms: cmd.not_before_ms,
      not_after_ms: cmd.not_after_ms,
      now_ms: cmd.now_ms,
    },
  )
  .await
  {
    Ok(out) => out,
    Err(err) => {
      if let Some(fp) = fingerprint.as_deref() {
        emit_cert_control_event(
          kv,
          CertEventPayload {
            tenant_id: cmd.tenant_id,
            domain: host_norm.clone(),
            cert_version: 0,
            fingerprint_sha256: fp.to_owned(),
            not_after_ms: cmd.not_after_ms,
            event_kind: CertEventKind::Failed,
          },
        )
        .await;
      }
      return Err(TlsCertUpsertErr {
        status: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
        message: err.to_string(),
      });
    }
  };
  if !out.unchanged
    && let Some(fp) = fingerprint.as_deref()
  {
    let event_kind = upsert_cert_event_kind(out.version, out.row.not_after_ms, cmd.now_ms);
    emit_cert_control_event(
      kv,
      CertEventPayload {
        tenant_id: cmd.tenant_id,
        domain: out.host_norm.clone(),
        cert_version: out.version,
        fingerprint_sha256: fp.to_owned(),
        not_after_ms: out.row.not_after_ms,
        event_kind,
      },
    )
    .await;
  }
  Ok(TlsCertUpsertResp {
    ok: true,
    tenant_id: cmd.tenant_id,
    host_norm: out.host_norm,
    version: out.version,
    not_before_ms: cmd.not_before_ms,
    not_after_ms: cmd.not_after_ms,
    unchanged: out.unchanged,
  })
}

#[cfg(feature = "mail_send")]
fn upsert_cert_event_kind(version: u64, not_after_ms: u64, now_ms: u64) -> CertEventKind {
  if not_after_ms <= now_ms.saturating_add(CERT_EXPIRING_WINDOW_MS) {
    CertEventKind::Expiring
  } else if version <= 1 {
    CertEventKind::Issued
  } else {
    CertEventKind::Renewed
  }
}

/// Emits one sanitized `sys/cert/<domain_norm>` event into the tenant outbox without
/// failing the already committed `tls_cert_store` mutation (for example when the
/// control plane was not initialized in an isolated mail-only topology).
#[cfg(feature = "mail_send")]
async fn emit_cert_control_event<B: KvStore + Clone>(kv: &B, cert: CertEventPayload) {
  if cert.tenant_id == 0 || cert.fingerprint_sha256.is_empty() {
    return;
  }
  let Some(tenant_id) = TenantId::new(cert.tenant_id) else {
    return;
  };
  let plane = match TenantPlane::new(kv.clone()) {
    Ok(plane) => plane,
    Err(err) => {
      log::debug!("skip cert trigger event: tenant plane init failed: {err}");
      return;
    }
  };
  let caller = AuthSession {
    tenant_id,
    principal_id: PrincipalId::from_nonzero(NonZeroU64::MIN),
    engine_id: EngineId::SYS,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(cert.cert_version.max(1)),
    is_system: true,
  };
  if let Err(err) = plane.emit_cert_event(&caller, &cert, None).await {
    log::debug!(
      "skip cert trigger event for tenant={} domain={}: {err}",
      cert.tenant_id,
      cert.domain
    );
  }
}

#[cfg(feature = "mail_send")]
const GLOBAL_NAME_KIND_DOMAIN: u8 = 1;

#[cfg(feature = "mail_send")]
static GLOBAL_NAME_COLS: [ColSchema; 5] = [
  ColSchema::new(ColId::new(1), "kind", SqlType::Uint1, true),
  ColSchema::new(ColId::new(2), "engine_id", SqlType::Uint2, true),
  ColSchema::new(ColId::new(3), "name", SqlType::Text, true),
  ColSchema::new(ColId::new(4), "tenant_id", SqlType::Uint8, true),
  ColSchema::new(ColId::new(5), "subject_id", SqlType::Uint8, true),
];

#[cfg(feature = "mail_send")]
fn domain_candidates(host_norm: &str) -> Vec<&str> {
  if let Some(base) = host_norm.strip_prefix("*.") {
    return vec![base];
  }
  let mut out = vec![host_norm];
  let mut cur = host_norm;
  while let Some((_, rest)) = cur.split_once('.') {
    if rest.contains('.') {
      out.push(rest);
    }
    cur = rest;
  }
  out
}

#[cfg(feature = "mail_send")]
async fn global_domain_owner<B: KvStore>(
  kv: &B,
  domain: &str,
) -> CoreResult<Option<u64>, TlsCertUpsertErr> {
  let mut handle = Vec::with_capacity(3 + domain.len() + 2);
  handle.extend_from_slice(&ordkey::encode_u8_arr(GLOBAL_NAME_KIND_DOMAIN));
  handle.extend_from_slice(&ordkey::encode_u16_arr(EngineId::MAIL.get()));
  ordkey::encode_bytes(domain.as_bytes(), &mut handle);
  let key = row_key(false, &[], sys_table_id::GLOBAL_NAME, &handle)
    .map_err(|err| internal_err(err.to_string()))?;
  let Some(raw) = kv
    .get(key.as_slice(), None, None)
    .await
    .map_err(internal_err)?
  else {
    return Ok(None);
  };
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), key.as_slice());
  let decoded = SpiRowCodec
    .decode_row_with_aad(&GLOBAL_NAME_COLS, &raw, &[], &mut scratch, aad)
    .map_err(|err| internal_err(err.to_string()))?;
  match decoded.get(ColId::new(4)) {
    Some(Datum::Uint8(tid)) if tid > 0 => Ok(Some(tid)),
    _ => Err(internal_err("corrupt tenant_id in global_name row")),
  }
}

#[cfg(feature = "mail_send")]
async fn tenant_owns_unique_domain_idx<B: KvStore>(
  kv: &B,
  tenant_id: u64,
  table: anydb_spi_type::TableId,
  domain: &str,
) -> CoreResult<bool, TlsCertUpsertErr> {
  let mut key_bytes = Vec::new();
  try_encode_spi_key_col(
    &[Datum::Uint8(tenant_id), Datum::Text(domain)],
    &mut key_bytes,
  )
  .map_err(|err| internal_err(err.to_string()))?;
  let ukey = unique_index_key(
    true,
    &tenant_id.to_be_bytes(),
    table,
    IndexId::new(1),
    &key_bytes,
  )
  .map_err(|err| internal_err(err.to_string()))?;
  let hit = kv
    .get(ukey.as_slice(), None, None)
    .await
    .map_err(internal_err)?;
  Ok(hit.is_some())
}

#[cfg(feature = "mail_send")]
async fn verify_host_ownership<B: KvStore>(
  kv: &B,
  tenant_id: u64,
  host_norm: &str,
) -> CoreResult<(), TlsCertUpsertErr> {
  if host_norm.starts_with("*.") && tenant_id != TenantId::ROOT.get() {
    return Err(forbidden("wildcard tls certificate requires root tenant"));
  }
  for other_tid in discover_colocated_tenants(kv).await.map_err(internal_err)? {
    let other_tid = other_tid.get();
    if other_tid == tenant_id {
      continue;
    }
    let other_key =
      tls_cert_row_key(other_tid, host_norm).map_err(|err| internal_err(err.to_string()))?;
    if kv
      .get(&other_key, None, None)
      .await
      .map_err(internal_err)?
      .is_some()
    {
      return Err(forbidden("tls host is already owned by another tenant"));
    }
  }
  let candidates = domain_candidates(host_norm);
  let mut global_owned_by_caller = false;
  for &cand in &candidates {
    if let Some(owner_tid) = global_domain_owner(kv, cand).await? {
      if owner_tid != tenant_id {
        return Err(forbidden("domain belongs to another tenant"));
      }
      global_owned_by_caller = true;
    }
  }
  if tenant_id == TenantId::ROOT.get() || global_owned_by_caller {
    return Ok(());
  }
  for &cand in &candidates {
    if tenant_owns_unique_domain_idx(kv, tenant_id, sys_table_id::MAIL_DOMAIN, cand).await?
      || tenant_owns_unique_domain_idx(kv, tenant_id, sys_table_id::MAIL_CNAME_BASE, cand).await?
    {
      return Ok(());
    }
  }
  Err(forbidden("host domain is not owned by tenant"))
}

#[cfg(feature = "mail_send")]
fn bad_req(msg: &str) -> TlsCertUpsertErr {
  TlsCertUpsertErr {
    status: StatusCode::BAD_REQUEST.as_u16(),
    message: msg.to_owned(),
  }
}

#[cfg(feature = "mail_send")]
fn forbidden(msg: &str) -> TlsCertUpsertErr {
  TlsCertUpsertErr {
    status: StatusCode::FORBIDDEN.as_u16(),
    message: msg.to_owned(),
  }
}

#[cfg(feature = "mail_send")]
fn internal_err(msg: impl fmt::Display) -> TlsCertUpsertErr {
  TlsCertUpsertErr {
    status: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
    message: msg.to_string(),
  }
}

/// Extracts `(not_before_ms, not_after_ms)` from the first CERTIFICATE PEM block.
pub fn extract_leaf_validity_ms(cert_pem: &str) -> Option<(u64, u64)> {
  extract_pem_validity_ms(cert_pem)
}
