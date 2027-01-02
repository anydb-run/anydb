//! S3 request target routing, percent encoding, and tenant credential lookup.

use core::{net::IpAddr, num::NonZeroU64};

pub(crate) use anydb_base::now_ms;
use anydb_base::now_us;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_tenant::{AuthSession, CapMask, TenantGate, TriggerCtx};
use anydb_spi_type::{EngineId, PrincipalId, TenantId};
pub use anydb_tenant::AccessKeyId as S3AccessKeyId;
use anydb_tenant::{
  CAP_TENANT_ADMIN, CredentialRecord, Error as TenantError, PrincipalRecord, TenantPlane,
};

/// Encodes a self-routing `AK2` S3 Access Key ID embedding `tenant_id` and full 64-bit `cred_id`.
#[must_use]
pub fn encode_s3_access_key_u64(tenant_id: TenantId, cred_id: u64) -> String {
  S3AccessKeyId::encode_u64(tenant_id, cred_id).format_ak2()
}

/// Decodes and integrity-verifies a self-routing `AK2` S3 Access Key ID (`AK2<48hex>`).
#[must_use]
pub fn decode_s3_access_key(raw: &str) -> Option<S3AccessKeyId> {
  S3AccessKeyId::parse_ak2(raw)
}
use hio::srv::Method;
use hio_http_base::grammar::split_port;

pub use crate::sigv4::{provision_s3_scoped_credential, revoke_s3_credential};
use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  policy_cache::cache_principal_name,
  sigv4::{decode_scoped_cred, map_sigv4_err},
};

/// Read capability bit on S3 bucket resources (`GetObject`, `HeadObject`, `ListObjects`, `HeadBucket`).
pub const CAP_S3_READ: u64 = 1 << 0;
/// Write capability bit on S3 bucket resources (`PutObject`, `CopyObject`, `CreateMultipartUpload`, `UploadPart`).
pub const CAP_S3_WRITE: u64 = 1 << 1;
/// Delete capability bit on S3 bucket resources (`DeleteObject`, `DeleteObjects`, `DeleteBucket`).
pub const CAP_S3_DELETE: u64 = 1 << 2;
/// Admin capability bit on S3 bucket resources (`PutBucketNotificationConfiguration`).
pub const CAP_S3_ADMIN: u64 = 1 << 3;
/// Combined S3 capability bits.
pub const CAP_S3_ALL: u64 = CAP_S3_READ | CAP_S3_WRITE | CAP_S3_DELETE | CAP_S3_ADMIN;

/// Parsed S3 request target (`bucket`, optional `key`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Target {
  /// Target bucket name, or `None` for service-level `GET /` (`ListBuckets`).
  pub bucket: Option<String>,
  /// Target object key inside `bucket`, or `None` for bucket-level operations.
  pub key: Option<String>,
}

/// Decoded URL query parameter list preserving wire order.
#[derive(Debug, Clone, Default)]
pub struct QueryParams {
  decoded: Vec<(String, String)>,
  raw: Vec<(String, String)>,
}

impl QueryParams {
  /// Parses a raw HTTP query string (without leading `?`).
  pub fn parse(raw_query: &str) -> S3Result<Self> {
    if raw_query.is_empty() {
      return Ok(Self::default());
    }
    let mut decoded = Vec::new();
    let mut raw = Vec::new();
    for pair in raw_query.split('&') {
      if pair.is_empty() {
        continue;
      }
      let (k_raw, v_raw) = pair.split_once('=').unwrap_or((pair, ""));
      let k = percent_decode(k_raw)?;
      let v = percent_decode(v_raw)?;
      decoded.push((k, v));
      raw.push((k_raw.to_owned(), v_raw.to_owned()));
    }
    Ok(Self { decoded, raw })
  }

  /// Returns `true` if a query parameter named `key` is present (even with empty value).
  #[must_use]
  pub fn has(&self, key: &str) -> bool {
    self.decoded.iter().any(|(k, _)| k == key)
  }

  /// Returns the first decoded value for `key`.
  #[must_use]
  pub fn get(&self, key: &str) -> Option<&str> {
    self
      .decoded
      .iter()
      .find(|(k, _)| k == key)
      .map(|(_, v)| v.as_str())
  }

  /// Returns raw `(key, value)` pairs as received on the wire.
  #[must_use]
  pub fn raw_pairs(&self) -> &[(String, String)] {
    &self.raw
  }

  /// Returns decoded `(key, value)` pairs in wire order.
  #[must_use]
  pub fn decoded_pairs(&self) -> &[(String, String)] {
    &self.decoded
  }
}

/// Decodes `%XX` sequences into UTF-8 text, leaving `+` literal as required by S3 URIs.
pub fn percent_decode(raw: &str) -> S3Result<String> {
  aws_sigv4::percent_decode(raw).map_err(map_sigv4_err)
}

/// Parsed S3 request route including optional vhost tenant slug and target `(bucket, key)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct S3Route {
  pub tenant_slug: Option<String>,
  pub target: S3Target,
}

fn decode_vhost_key(raw_path: &str) -> S3Result<Option<String>> {
  let rest = raw_path.strip_prefix('/').unwrap_or(raw_path);
  if rest.is_empty() {
    Ok(None)
  } else {
    Ok(Some(percent_decode(rest)?))
  }
}

fn strip_vhost_suffix<'a>(host: &'a str, base_domain: Option<&str>) -> Option<&'a str> {
  let base = base_domain
    .map(|b| b.trim_matches('.'))
    .filter(|b| !b.is_empty())
    .unwrap_or("localhost");
  let host_bytes = host.as_bytes();
  let base_bytes = base.as_bytes();
  let split = host_bytes.len().checked_sub(base_bytes.len() + 1)?;
  if split == 0 || host_bytes.get(split) != Some(&b'.') {
    return None;
  }
  if !host_bytes
    .get(split + 1..)?
    .eq_ignore_ascii_case(base_bytes)
  {
    return None;
  }
  host.get(..split)
}

/// Extracts optional vhost tenant slug and `(bucket, key)` using `<bucket>.<base_domain>` or
/// `<bucket>.<tenant>.<base_domain>` (or `.localhost`), falling back to path-style `/{bucket}/{key}`.
pub(crate) fn parse_s3_route(
  host_header: Option<&str>,
  raw_path: &str,
  base_domain: Option<&str>,
) -> S3Result<S3Route> {
  if let Some(host_raw) = host_header {
    let host = split_port(host_raw.trim())
      .map(|(host, _)| host)
      .map_err(|err| S3Error::new(S3ErrCode::InvalidUri, err.text()))?;
    let host_clean = host.trim_matches(['[', ']']);
    if host_clean.parse::<IpAddr>().is_err()
      && let Some(prefix) = strip_vhost_suffix(host, base_domain)
    {
      if !prefix.contains('.') {
        let mut bucket = percent_decode(prefix)?;
        bucket.make_ascii_lowercase();
        return Ok(S3Route {
          tenant_slug: None,
          target: S3Target {
            bucket: Some(bucket),
            key: decode_vhost_key(raw_path)?,
          },
        });
      }
      if let Some((bucket_raw, slug_raw)) = prefix.rsplit_once('.')
        && !bucket_raw.is_empty()
        && !bucket_raw.contains('.')
        && !slug_raw.is_empty()
      {
        let mut slug = percent_decode(slug_raw)?;
        slug.make_ascii_lowercase();
        let mut bucket = percent_decode(bucket_raw)?;
        bucket.make_ascii_lowercase();
        return Ok(S3Route {
          tenant_slug: Some(slug),
          target: S3Target {
            bucket: Some(bucket),
            key: decode_vhost_key(raw_path)?,
          },
        });
      }
    }
  }

  let trimmed = raw_path.strip_prefix('/').unwrap_or(raw_path);
  if trimmed.is_empty() {
    return Ok(S3Route {
      tenant_slug: None,
      target: S3Target {
        bucket: None,
        key: None,
      },
    });
  }
  let target = match trimmed.split_once('/') {
    Some((b_raw, k_raw)) => {
      if b_raw.is_empty() {
        return Err(S3Error::new(
          S3ErrCode::InvalidBucketName,
          "empty bucket name",
        ));
      }
      let bucket = percent_decode(b_raw)?;
      let key = if k_raw.is_empty() {
        None
      } else {
        Some(percent_decode(k_raw)?)
      };
      S3Target {
        bucket: Some(bucket),
        key,
      }
    }
    None => S3Target {
      bucket: Some(percent_decode(trimmed)?),
      key: None,
    },
  };
  Ok(S3Route {
    tenant_slug: None,
    target,
  })
}

/// Extracts `(bucket, key)` using virtual-hosted-style when `Host` matches `<bucket>.<base_domain>`
/// or `<bucket>.<tenant>.<base_domain>`, falling back to path-style `/{bucket}/{key}`.
pub fn parse_s3_target(
  host_header: Option<&str>,
  raw_path: &str,
  base_domain: Option<&str>,
) -> S3Result<S3Target> {
  Ok(parse_s3_route(host_header, raw_path, base_domain)?.target)
}

/// Issues a self-routing `AK2` S3 Access Key ID and persists its `CredentialRow` for `principal_id`.
pub async fn provision_s3_credential<S: KvStore + Clone>(
  plane: &TenantPlane<S>,
  caller: &AuthSession,
  principal_id: u64,
  secret: &[u8],
) -> S3Result<(String, CredentialRecord)> {
  if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
    return Err(S3Error::new(
      S3ErrCode::AccessDenied,
      "tenant admin capability required to provision S3 credentials",
    ));
  }
  if secret.is_empty() {
    return Err(S3Error::new(
      S3ErrCode::InvalidArgument,
      "S3 secret key must not be empty",
    ));
  }
  let Some(principal) = plane.get_principal(caller.tenant_id, principal_id).await? else {
    return Err(S3Error::new(
      S3ErrCode::InvalidAccessKeyId,
      "principal does not exist in caller tenant",
    ));
  };
  if !principal.enabled {
    return Err(S3Error::new(
      S3ErrCode::AccessDenied,
      "target principal is disabled",
    ));
  }
  let cred_id = plane.alloc_global(b"credential_id").await?;
  let access_key = encode_s3_access_key_u64(caller.tenant_id, cred_id);
  let now = now_ms();
  let record = CredentialRecord {
    credential_id: cred_id,
    tenant_id: caller.tenant_id.get(),
    principal_id,
    engine_id: EngineId::S3.get(),
    kind: 1,
    secret: secret.to_vec(),
    enabled: true,
    created_ms: now,
    expires_ms: None,
  };
  plane.save_credential(&record, &access_key).await?;
  Ok((access_key, record))
}

#[inline]
pub(crate) fn now_secs() -> i64 {
  now_us() / 1_000_000
}

/// Synchronizes CDC once when stale and verifies that `tenant_id` has a fresh gate snapshot.
pub(crate) async fn check_gate_fresh_synced<S: KvStore + CdcSource + Clone>(
  plane: &TenantPlane<S>,
  tenant_id: TenantId,
) -> S3Result<TenantGate> {
  if plane.gate_is_stale() {
    plane.sync_gate_cdc().await?;
  }
  Ok(plane.check_gate_fresh(tenant_id)?)
}

async fn refresh_tenant_state_raw<S: KvStore + CdcSource + Clone>(
  plane: &TenantPlane<S>,
  tenant_id: TenantId,
) -> Result<(), TenantError> {
  if plane.gate_is_stale() {
    plane.sync_gate_cdc().await?;
  }
  if plane.cached_gate_if_present(tenant_id).is_none()
    || !plane.has_cached_tenant(tenant_id)
    || !plane.has_prepared_rules(tenant_id)
  {
    plane.prepare_tenant(tenant_id).await?;
  }
  if let Some(meta) = plane.cached_tenant(tenant_id) {
    let gate = plane.cached_gate(tenant_id);
    if gate.epoch.get() < meta.epoch
      || gate.has_local_rule_mask.raw() != meta.has_local_rule_mask
      || gate.suspended != meta.suspended
      || gate.quota_exceeded != meta.quota_exceeded
      || gate.engine_mask.raw() != meta.engine_mask
    {
      if gate.epoch.get() < meta.epoch || gate.has_local_rule_mask.raw() != meta.has_local_rule_mask
      {
        let _ = plane.load_rules(tenant_id).await?;
      }
      plane.refresh_gate(&meta).await?;
    }
  }
  Ok(())
}

/// Ensures `plane`'s per-core gate and rule caches reflect the latest KV state for `tenant_id`.
pub(crate) async fn refresh_tenant_state<S: KvStore + CdcSource + Clone>(
  plane: &TenantPlane<S>,
  tenant_id: TenantId,
) -> S3Result<()> {
  refresh_tenant_state_raw(plane, tenant_id)
    .await
    .map_err(S3Error::from)
}

const CRED_KIND_PERMANENT: u8 = 1;
pub(crate) const CRED_KIND_SCOPED: u8 = 2;

pub(crate) fn denied(msg: &str) -> S3Error {
  S3Error::new(S3ErrCode::AccessDenied, msg)
}

/// Decoded scope constraints enforced for a temporary scoped S3 session credential.
pub(crate) struct ScopedS3Cred {
  pub(crate) secret: Vec<u8>,
  pub(crate) token_digest: [u8; 32],
  pub(crate) bucket: String,
  pub(crate) key_prefix: String,
  pub(crate) cap_mask: u64,
  pub(crate) max_object_bytes: u64,
  pub(crate) expires_ms: u64,
}

/// Resolved S3 credential carrying either a permanent secret or a scoped session scope.
pub(crate) enum ResolvedS3Credential {
  Permanent {
    tenant_id: TenantId,
    principal: PrincipalRecord,
    secret: Vec<u8>,
  },
  Scoped {
    tenant_id: TenantId,
    principal: PrincipalRecord,
    scope: ScopedS3Cred,
  },
}

/// Request payload for provisioning a time-limited scoped S3 credential.
#[derive(Debug, Clone, Copy)]
pub struct S3ScopedCredReq<'a> {
  /// Principal that owns the issued scoped credential.
  pub principal_id: u64,
  /// Secret bytes bound to the scoped credential.
  pub secret: &'a [u8],
  /// Bucket the credential is limited to.
  pub bucket: &'a str,
  /// Required object key prefix (`""` allows the whole bucket).
  pub key_prefix: &'a str,
  /// Non-empty subset of [`CAP_S3_ALL`] granted to the credential.
  pub cap_mask: u64,
  /// Maximum payload bytes for write operations (`0` only without write capability).
  pub max_object_bytes: u64,
  /// Lifetime in seconds (`1..=604800`).
  pub ttl_secs: u64,
}

/// Issued time-limited scoped S3 credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ScopedCred {
  /// Allocated credential identifier.
  pub credential_id: u64,
  /// Issued self-routing S3 access key identifier.
  pub access_key: String,
  /// Session token that must accompany every signed request.
  pub security_token: String,
  /// Bucket the credential is limited to.
  pub bucket: String,
  /// Required object key prefix.
  pub key_prefix: String,
  /// Granted subset of [`CAP_S3_ALL`].
  pub cap_mask: u64,
  /// Maximum payload bytes for write operations.
  pub max_object_bytes: u64,
  /// Expiration timestamp in epoch milliseconds.
  pub expires_ms: u64,
}

struct CredentialLookup {
  tenant_id: TenantId,
  principal: PrincipalRecord,
  kind: u8,
  verifier: Vec<u8>,
  expires_ms: Option<u64>,
}

/// Resolves `access_key` to its owning tenant, principal, kind, and raw verifier bytes.
/// Uses constant error shapes before credential verification to eliminate tenant/principal/key enumeration side-channels.
async fn lookup_s3_credential<S: KvStore + CdcSource + Clone>(
  plane: &TenantPlane<S>,
  access_key: &str,
) -> S3Result<CredentialLookup> {
  let invalid_ak = || S3Error::new(S3ErrCode::InvalidAccessKeyId, "invalid S3 access key");
  let (tenant_id, lookup_key) = if let Some(ak) = decode_s3_access_key(access_key) {
    let tid = ak.tenant_id().ok_or_else(invalid_ak)?;
    (tid, access_key)
  } else if let Some((principal, tenant_route)) = access_key.rsplit_once('@') {
    if principal.is_empty() || tenant_route.is_empty() {
      return Err(invalid_ak());
    }
    let tid = plane
      .resolve_tenant_name(tenant_route)
      .await?
      .ok_or_else(invalid_ak)?;
    (tid, principal)
  } else {
    let Some(tid) = plane.resolve_s3_access_key_tenant(access_key).await? else {
      return Err(invalid_ak());
    };
    (tid, access_key)
  };

  if let Err(err) = refresh_tenant_state_raw(plane, tenant_id).await {
    return Err(match err {
      TenantError::NotFound => invalid_ak(),
      other => S3Error::from(other),
    });
  }
  // Verify credential record and owner existence before exposing tenant gate state
  // so forged AK2 ids cannot probe whether an arbitrary tenant_id exists or is suspended.
  let Some(record) = plane
    .credential_by_key(tenant_id, EngineId::S3, lookup_key)
    .await?
  else {
    return Err(invalid_ak());
  };
  let CredentialRecord {
    principal_id,
    kind,
    secret: verifier,
    enabled,
    expires_ms,
    ..
  } = record;
  if !enabled {
    return Err(invalid_ak());
  }
  let Some(principal) = plane.get_principal(tenant_id, principal_id).await? else {
    return Err(invalid_ak());
  };
  let gate = if let Ok(gate) = plane.check_gate_fresh(tenant_id) {
    gate
  } else {
    check_gate_fresh_synced(plane, tenant_id).await?
  };
  if gate.suspended || !gate.engine_mask.contains(EngineId::S3) {
    return Err(S3Error::new(
      S3ErrCode::AccessDenied,
      "S3 engine disabled or tenant suspended",
    ));
  }
  let now = now_ms();
  if expires_ms.is_some_and(|exp| now >= exp) {
    return Err(S3Error::new(
      S3ErrCode::AccessDenied,
      "S3 credential expired",
    ));
  }
  if !principal.enabled {
    return Err(denied("S3 principal is disabled"));
  }
  cache_principal_name(plane, tenant_id, principal_id, &principal.name);
  Ok(CredentialLookup {
    tenant_id,
    principal,
    kind,
    verifier,
    expires_ms,
  })
}

pub(crate) async fn resolve_s3_credential<S: KvStore + CdcSource + Clone>(
  plane: &TenantPlane<S>,
  access_key: &str,
) -> S3Result<(TenantId, PrincipalRecord, Vec<u8>)> {
  let found = lookup_s3_credential(plane, access_key).await?;
  if found.kind != CRED_KIND_PERMANENT {
    return Err(denied(
      "scoped S3 credentials cannot sign this request flow",
    ));
  }
  Ok((found.tenant_id, found.principal, found.verifier))
}

/// Resolves `access_key` into either a permanent secret or a decoded scoped session.
pub(crate) async fn resolve_s3_auth_credential<S: KvStore + CdcSource + Clone>(
  plane: &TenantPlane<S>,
  access_key: &str,
) -> S3Result<ResolvedS3Credential> {
  let found = lookup_s3_credential(plane, access_key).await?;
  match found.kind {
    CRED_KIND_PERMANENT => Ok(ResolvedS3Credential::Permanent {
      tenant_id: found.tenant_id,
      principal: found.principal,
      secret: found.verifier,
    }),
    CRED_KIND_SCOPED => {
      let scope = decode_scoped_cred(&found.verifier, found.expires_ms)?;
      Ok(ResolvedS3Credential::Scoped {
        tenant_id: found.tenant_id,
        principal: found.principal,
        scope,
      })
    }
    _ => Err(denied("unsupported S3 credential kind")),
  }
}

pub(crate) fn has_response_overrides(query: &QueryParams) -> bool {
  const OVERRIDE_KEYS: [&str; 6] = [
    "response-content-type",
    "response-content-language",
    "response-expires",
    "response-cache-control",
    "response-content-disposition",
    "response-content-encoding",
  ];
  OVERRIDE_KEYS.iter().any(|k| query.get(k).is_some())
}

pub(crate) fn is_public_read_query(query: &QueryParams, has_key: bool) -> bool {
  const BUCKET_PRIVATE: [&str; 14] = [
    "notification",
    "location",
    "cors",
    "tagging",
    "policy",
    "policyStatus",
    "publicAccessBlock",
    "versioning",
    "lifecycle",
    "encryption",
    "object-lock",
    "quota",
    "usage",
    "uploads",
  ];
  const OBJ_PRIVATE: [&str; 4] = ["tagging", "retention", "legal-hold", "attributes"];
  if has_key {
    OBJ_PRIVATE.iter().all(|k| !query.has(k)) && query.get("uploadId").is_none()
  } else {
    BUCKET_PRIVATE.iter().all(|k| !query.has(k))
  }
}

/// Validates anonymous public-read eligibility for `(method, bucket, key, query)` and builds a read-only session.
pub(crate) fn anonymous_session_for_target(
  method: &Method,
  has_bucket: bool,
  has_key: bool,
  query: &QueryParams,
  explicit_tid: Option<TenantId>,
  trace_id: u64,
) -> S3Result<AuthSession> {
  if !matches!(method, &Method::Get | &Method::Head)
    || !has_bucket
    || has_response_overrides(query)
    || !is_public_read_query(query, has_key)
  {
    return Err(denied("missing authentication credentials"));
  }
  Ok(AuthSession {
    tenant_id: explicit_tid.unwrap_or(TenantId::ROOT),
    principal_id: PrincipalId::from_nonzero(NonZeroU64::MIN),
    engine_id: EngineId::S3,
    cap_mask: CapMask::from_raw(CAP_S3_READ),
    trigger_ctx: TriggerCtx::new(trace_id),
    is_system: false,
  })
}

fn is_allowed_object_param(key: &str) -> bool {
  matches!(
    key,
    "versionId"
      | "uploadId"
      | "partNumber"
      | "uploads"
      | "tagging"
      | "retention"
      | "legal-hold"
      | "attributes"
      | "max-parts"
      | "part-number-marker"
      | "encoding-type"
      | "response-content-type"
      | "response-content-language"
      | "response-expires"
      | "response-cache-control"
      | "response-content-disposition"
      | "response-content-encoding"
  )
}

fn is_allowed_bucket_subresource(key: &str) -> bool {
  matches!(
    key,
    "notification"
      | "uploads"
      | "delete"
      | "location"
      | "cors"
      | "tagging"
      | "policy"
      | "policyStatus"
      | "publicAccessBlock"
      | "versioning"
      | "versions"
      | "lifecycle"
      | "encryption"
      | "object-lock"
      | "quota"
      | "usage"
  )
}

fn is_allowed_bucket_list_param(key: &str) -> bool {
  matches!(
    key,
    "list-type"
      | "prefix"
      | "delimiter"
      | "max-keys"
      | "continuation-token"
      | "start-after"
      | "marker"
      | "encoding-type"
      | "fetch-owner"
      | "key-marker"
      | "version-id-marker"
      | "max-uploads"
      | "upload-id-marker"
  )
}

fn is_passthrough_param(key: &str) -> bool {
  key == "x-id"
    || key
      .as_bytes()
      .get(..6)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"x-amz-"))
}

pub(crate) fn validate_query_params(
  method: Method,
  has_key: bool,
  query: &QueryParams,
) -> S3Result<()> {
  for (k, _) in query.decoded_pairs() {
    if is_passthrough_param(k) {
      continue;
    }
    let allowed = if has_key {
      is_allowed_object_param(k)
    } else {
      is_allowed_bucket_subresource(k) || (method == Method::Get && is_allowed_bucket_list_param(k))
    };
    if !allowed {
      return Err(S3Error::new(
        S3ErrCode::NotImplemented,
        format!("unsupported S3 subresource or parameter: {k}"),
      ));
    }
  }
  Ok(())
}
