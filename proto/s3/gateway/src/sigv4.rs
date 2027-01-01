//! AWS SigV4 header and presigned query verification backed by `aws_sigv4`.

use core::{net::IpAddr, str::from_utf8};

use anydb_base::crypto::sha256;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{EngineId, PrincipalId, TenantId};
use anydb_tenant::{CAP_TENANT_ADMIN, CredentialRecord, TenantPlane};
use aws_sigv4::{
  CanonicalInput, EMPTY_SHA256_HEX, HeaderLookup, STREAMING_SIGNED, STREAMING_SIGNED_TRAILER,
  STREAMING_UNSIGNED_TRAILER, UNSIGNED_PAYLOAD, ct_eq, derive_signing_key, parse_request,
  parse_sha256_hex, verify_request,
};
use byte_hex::{encode_hex, encode_hex_32};
use hio::srv::{Ctx, Method};
use hio_exec::cold::debug_cold_pin;
use hio_http_base::grammar::split_port;
use icode::{Decode, Encode};

pub use crate::sigv4_sign::{
  SigV4PresignOpts, SigV4SignReq, presign_sigv4_query, presign_sigv4_query_with, sha256_hex,
  sign_sigv4_headers,
};
use crate::{
  auth::{
    CAP_S3_ADMIN, CAP_S3_ALL, CAP_S3_DELETE, CAP_S3_READ, CAP_S3_WRITE, CRED_KIND_SCOPED,
    QueryParams, ResolvedS3Credential, S3Route, S3ScopedCred, S3ScopedCredReq, ScopedS3Cred,
    denied, encode_s3_access_key_u64, now_ms, now_secs, percent_decode, resolve_s3_auth_credential,
  },
  error::{S3ErrCode, S3Error, S3Result, retry_s3_kv},
  sigv4_chunked::{AwsChunkedCfg, ReqPayloadStream, StreamingKind},
};

struct CtxHeaderLookup<'a, G>(&'a Ctx<G>);

impl<G> HeaderLookup for CtxHeaderLookup<'_, G> {
  fn header(&self, lower_name: &str) -> Option<&str> {
    self.0.header(lower_name)
  }

  fn collect_headers<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>) {
    out.extend(self.0.head().field_li());
  }
}

pub(crate) fn map_sigv4_err(err: aws_sigv4::Error) -> S3Error {
  let code = match err {
    aws_sigv4::Error::InvalidUri(_) => S3ErrCode::InvalidUri,
    aws_sigv4::Error::MalformedAuth(_) => S3ErrCode::AuthorizationHeaderMalformed,
    aws_sigv4::Error::MissingSecurityHeader(_) => S3ErrCode::MissingSecurityHeader,
    aws_sigv4::Error::Anonymous | aws_sigv4::Error::Expired => S3ErrCode::AccessDenied,
    aws_sigv4::Error::RequestTimeTooSkewed(_) => S3ErrCode::RequestTimeTooSkewed,
    aws_sigv4::Error::SignatureDoesNotMatch(_) => S3ErrCode::SignatureDoesNotMatch,
    aws_sigv4::Error::ContentSha256Mismatch => S3ErrCode::ContentSha256Mismatch,
    aws_sigv4::Error::InvalidChunked(_) => S3ErrCode::InvalidArgument,
    aws_sigv4::Error::TrailerDigestMismatch(_) => S3ErrCode::BadDigest,
  };
  S3Error::new(code, err.to_string())
}

/// Parses an AWS SigV4 timestamp `YYYYMMDDTHHMMSSZ` into Unix seconds.
pub fn parse_amz_date(raw: &str) -> S3Result<i64> {
  aws_sigv4::parse_amz_date(raw).map_err(map_sigv4_err)
}

/// Bucket subresource query names that expose bucket configuration instead of object listings.
const BUCKET_CONFIG_QUERY: &[&str] = &[
  "policy",
  "policyStatus",
  "cors",
  "lifecycle",
  "versioning",
  "encryption",
  "notification",
  "tagging",
  "object-lock",
  "quota",
  "usage",
  "location",
  "publicAccessBlock",
];

/// Rejects dotted `Host` values whose virtual-host bucket escapes the scoped bucket.
fn enforce_host_scope(
  host_header: Option<&str>,
  raw_path: &str,
  base_domain: Option<&str>,
  scope: &ScopedS3Cred,
) -> S3Result<()> {
  let Some(host_raw) = host_header else {
    return Ok(());
  };
  let host_clean = split_port(host_raw.trim())
    .map(|(host, _)| host)
    .map_err(|err| S3Error::new(S3ErrCode::InvalidUri, err.text()))?
    .trim_matches(['[', ']']);
  if host_clean.parse::<IpAddr>().is_ok() {
    return Ok(());
  }
  let host_lower = host_clean.to_ascii_lowercase();
  let base_lower = base_domain
    .map(|b| b.trim_matches('.').to_ascii_lowercase())
    .filter(|b| !b.is_empty());
  if base_lower.as_deref() == Some(host_lower.as_str()) {
    return Ok(());
  }
  if let Some((bucket, rest)) = host_lower.split_once('.')
    && !rest.is_empty()
  {
    if bucket != scope.bucket.as_str() {
      return Err(denied("scoped vhost bucket mismatch"));
    }
    let key = raw_path.strip_prefix('/').unwrap_or(raw_path);
    if !key.is_empty() && !percent_decode(key)?.starts_with(&scope.key_prefix) {
      return Err(denied("scoped vhost key prefix mismatch"));
    }
  }
  Ok(())
}

fn require_scope_cap(caps: u64, need: u64) -> S3Result<()> {
  if caps & need == need {
    Ok(())
  } else {
    Err(denied("scoped credential capability denied"))
  }
}

/// Verifies session token presence, expiry, and digest match for a scoped credential.
fn verify_scoped_token(scope: &ScopedS3Cred, token: Option<&str>) -> S3Result<()> {
  let tok = token.ok_or_else(|| denied("missing X-Amz-Security-Token"))?;
  if tok.is_empty() || now_ms() >= scope.expires_ms {
    return Err(denied("scoped S3 session credential expired"));
  }
  if !ct_eq(&sha256(tok.as_bytes()), &scope.token_digest) {
    return Err(denied("X-Amz-Security-Token mismatch"));
  }
  Ok(())
}

/// Validates an `x-amz-copy-source` value against the scoped bucket and key prefix.
fn check_copy_source_scope(copy_source: &str, scope: &ScopedS3Cred) -> S3Result<()> {
  let raw = copy_source
    .split_once('?')
    .map_or(copy_source, |(path, _)| path);
  let trimmed = raw.strip_prefix('/').unwrap_or(raw);
  let Some((bucket_raw, key_raw)) = trimmed.split_once('/') else {
    return Err(denied("malformed x-amz-copy-source for scoped credential"));
  };
  let src_bucket = percent_decode(bucket_raw)?;
  let src_key = percent_decode(key_raw)?;
  if src_bucket != scope.bucket || !src_key.starts_with(&scope.key_prefix) {
    return Err(denied("x-amz-copy-source outside scope"));
  }
  Ok(())
}

/// Enforces bucket, listing, and capability scope for a bucket-level request.
fn enforce_bucket_scope(
  query: &QueryParams,
  method: Method,
  caps: u64,
  scope: &ScopedS3Cred,
) -> S3Result<()> {
  let bucket_wide = scope.key_prefix.is_empty();
  match method {
    Method::Get if BUCKET_CONFIG_QUERY.iter().any(|name| query.has(name)) => {
      require_scope_cap(caps, CAP_S3_ADMIN)?;
      if bucket_wide {
        Ok(())
      } else {
        Err(denied("prefix forbids bucket config"))
      }
    }
    Method::Get => {
      require_scope_cap(caps, CAP_S3_READ)?;
      if bucket_wide
        || query
          .get("prefix")
          .is_some_and(|p| p.starts_with(&scope.key_prefix))
      {
        Ok(())
      } else {
        Err(denied("scoped listing prefix escapes the key prefix"))
      }
    }
    Method::Head => {
      require_scope_cap(caps, CAP_S3_READ)?;
      if bucket_wide {
        Ok(())
      } else {
        Err(denied("prefix forbids bucket access"))
      }
    }
    Method::Post if query.has("delete") => {
      require_scope_cap(caps, CAP_S3_DELETE)?;
      if bucket_wide {
        Ok(())
      } else {
        Err(denied("prefix forbids batch delete"))
      }
    }
    Method::Put | Method::Delete => {
      require_scope_cap(caps, CAP_S3_ADMIN)?;
      if bucket_wide {
        Ok(())
      } else {
        Err(denied("prefix forbids bucket access"))
      }
    }
    _ => Err(denied("bucket-level request denied")),
  }
}

/// Enforces key prefix and capability scope for an object-level request.
fn enforce_object_scope<G>(
  ctx: &Ctx<G>,
  key: &str,
  method: Method,
  caps: u64,
  scope: &ScopedS3Cred,
) -> S3Result<()> {
  if !key.starts_with(&scope.key_prefix) {
    return Err(denied("scoped credential key prefix mismatch"));
  }
  match method {
    Method::Get | Method::Head => require_scope_cap(caps, CAP_S3_READ),
    Method::Put => match ctx.header("x-amz-copy-source") {
      Some(copy_source) => {
        require_scope_cap(caps, CAP_S3_WRITE | CAP_S3_READ)?;
        check_copy_source_scope(copy_source, scope)
      }
      None => require_scope_cap(caps, CAP_S3_WRITE),
    },
    Method::Post => require_scope_cap(caps, CAP_S3_WRITE),
    Method::Delete => require_scope_cap(caps, CAP_S3_DELETE),
    _ => Err(denied("object-level request denied")),
  }
}

fn parse_len_header(value: Option<&str>) -> Option<u64> {
  value.and_then(|raw| raw.trim().parse::<u64>().ok())
}

/// Enforces `max_object_bytes` against the declared or buffered payload length.
fn enforce_scope_max_object_bytes<G>(
  ctx: &Ctx<G>,
  scope: &ScopedS3Cred,
  streaming: Option<StreamingKind>,
  prebuffered_body: Option<&[u8]>,
) -> S3Result<()> {
  if scope.max_object_bytes == 0 {
    return Ok(());
  }
  let payload_len = if streaming.is_some() {
    parse_len_header(ctx.header("x-amz-decoded-content-length"))
      .or_else(|| parse_len_header(ctx.header("content-length")))
  } else if let Some(buf) = prebuffered_body {
    Some(buf.len() as u64)
  } else {
    parse_len_header(ctx.header("content-length")).or_else(|| ctx.body_len_hint())
  };
  let Some(len) = payload_len else {
    return Err(denied("unbounded payload length"));
  };
  if len > scope.max_object_bytes {
    return Err(denied("request payload exceeds scoped max_object_bytes"));
  }
  Ok(())
}

struct ScopedCheckReq<'a> {
  principal_caps: u64,
  base_domain: Option<&'a str>,
  route: &'a S3Route,
  scope: &'a ScopedS3Cred,
  token: Option<&'a str>,
  streaming: Option<StreamingKind>,
  prebuffered_body: Option<&'a [u8]>,
}

/// Enforces token, bucket, key prefix, capability, and payload-size scope for one request.
fn enforce_scoped_request<G>(
  ctx: &Ctx<G>,
  query: &QueryParams,
  req: ScopedCheckReq<'_>,
) -> S3Result<()> {
  let ScopedCheckReq {
    principal_caps,
    base_domain,
    route,
    scope,
    token,
    streaming,
    prebuffered_body,
  } = req;
  verify_scoped_token(scope, token)?;
  let caps = principal_caps & scope.cap_mask;
  enforce_host_scope(ctx.header("host"), ctx.head().path(), base_domain, scope)?;
  if route.target.bucket.as_deref() != Some(scope.bucket.as_str()) {
    return Err(denied("scoped credential bucket mismatch"));
  }
  let method = ctx.method();
  match route.target.key.as_deref() {
    None => enforce_bucket_scope(query, method, caps, scope),
    Some(key) => {
      enforce_object_scope(ctx, key, method, caps, scope)?;
      if matches!(method, Method::Put | Method::Post) {
        enforce_scope_max_object_bytes(ctx, scope, streaming, prebuffered_body)?;
      }
      Ok(())
    }
  }
}

enum PayloadSha256 {
  Static(&'static str),
  Hex([u8; 64]),
}

impl PayloadSha256 {
  fn as_str(&self) -> S3Result<&str> {
    match self {
      Self::Static(s) => Ok(s),
      Self::Hex(buf) => {
        from_utf8(buf).map_err(|_| S3Error::new(S3ErrCode::InternalError, "non-utf8 sha256 hex"))
      }
    }
  }
}

/// Constant-time comparison of `hdr_hash` against a 64-byte lowercase SHA-256 hex digest.
fn hdr_sha256_eq(hdr_hash: &str, expected_lower: &[u8]) -> bool {
  let raw = hdr_hash.as_bytes();
  if raw.len() != expected_lower.len() || raw.len() > 64 {
    return false;
  }
  let mut norm = [0_u8; 64];
  for (dst, &src) in norm[..raw.len()].iter_mut().zip(raw) {
    *dst = src.to_ascii_lowercase();
  }
  ct_eq(&norm[..raw.len()], expected_lower)
}

async fn verify_hdr_payload_sha256<G>(
  ctx: &Ctx<G>,
  hdr_hash: &str,
  streaming: &mut Option<StreamingKind>,
  stream_sha256: &mut Option<[u8; 32]>,
  prebuffered_body: &mut Option<Vec<u8>>,
) -> S3Result<PayloadSha256> {
  let hdr_hash = hdr_hash.trim();
  if hdr_hash.eq_ignore_ascii_case(UNSIGNED_PAYLOAD) {
    return Ok(PayloadSha256::Static(UNSIGNED_PAYLOAD));
  }
  for (marker, kind) in [
    (STREAMING_SIGNED, StreamingKind::Signed),
    (STREAMING_SIGNED_TRAILER, StreamingKind::SignedTrailer),
    (STREAMING_UNSIGNED_TRAILER, StreamingKind::UnsignedTrailer),
  ] {
    if hdr_hash == marker {
      *streaming = Some(kind);
      return Ok(PayloadSha256::Static(marker));
    }
  }
  if ctx.has_stream_body() {
    let expect_continue = ctx.header("expect").is_some_and(|v| {
      v.split(',')
        .any(|p| p.trim().eq_ignore_ascii_case("100-continue"))
    });
    if !expect_continue && ctx.body_len_hint().is_some_and(|n| n <= 64 * 1024) {
      let buf = debug_cold_pin(|| ctx.read_body(64 * 1024))
        .await
        .map_err(|err| {
          S3Error::new(
            S3ErrCode::InvalidRequest,
            format!("failed reading request payload: {err}"),
          )
        })?;
      let computed = encode_hex_32(&sha256(buf.as_slice()));
      if !hdr_sha256_eq(hdr_hash, &computed) {
        return Err(S3Error::new(S3ErrCode::ContentSha256Mismatch, SHA_MISMATCH));
      }
      *prebuffered_body = Some(buf.as_slice().to_vec());
      return Ok(PayloadSha256::Hex(computed));
    }
    let parsed = parse_sha256_hex(hdr_hash)
      .ok_or_else(|| S3Error::new(S3ErrCode::ContentSha256Mismatch, SHA_MISMATCH))?;
    *stream_sha256 = Some(parsed);
    return Ok(PayloadSha256::Hex(encode_hex_32(&parsed)));
  }
  if ctx.body().is_empty() {
    if !hdr_sha256_eq(hdr_hash, EMPTY_SHA256_HEX.as_bytes()) {
      return Err(S3Error::new(S3ErrCode::ContentSha256Mismatch, SHA_MISMATCH));
    }
    return Ok(PayloadSha256::Static(EMPTY_SHA256_HEX));
  }
  let computed = encode_hex_32(&sha256(ctx.body()));
  if !hdr_sha256_eq(hdr_hash, &computed) {
    return Err(S3Error::new(S3ErrCode::ContentSha256Mismatch, SHA_MISMATCH));
  }
  Ok(PayloadSha256::Hex(computed))
}

/// Payload digest mismatch message shared by header-signed verification paths.
const SHA_MISMATCH: &str = "x-amz-content-sha256 does not match body digest";

/// Per-request routing and timing inputs for [`authenticate_sigv4_stream_or_anon`].
pub(crate) struct SigV4AuthOpts<'a> {
  pub(crate) max_skew_secs: Option<u64>,
  pub(crate) trace_id: u64,
  pub(crate) base_domain: Option<&'a str>,
  pub(crate) route: &'a S3Route,
}

/// Authenticates `ctx` and yields a streaming [`ReqPayloadStream`], returning `Ok(None)` only for anonymous requests.
pub(crate) async fn authenticate_sigv4_stream_or_anon<G, S: KvStore + CdcSource + Clone>(
  ctx: &Ctx<G>,
  query: &QueryParams,
  plane: &TenantPlane<S>,
  opts: SigV4AuthOpts<'_>,
) -> S3Result<Option<(AuthSession, ReqPayloadStream, Option<u64>)>> {
  let hdr_lookup = CtxHeaderLookup(ctx);
  let parsed = match parse_request(query.raw_pairs(), &hdr_lookup) {
    Ok(p) => p,
    Err(aws_sigv4::Error::Anonymous) => return Ok(None),
    Err(err) => return Err(map_sigv4_err(err)),
  };
  if parsed.service() != "s3" {
    return Err(S3Error::new(
      S3ErrCode::AuthorizationHeaderMalformed,
      "credential scope service must be s3",
    ));
  }

  let mut streaming: Option<StreamingKind> = None;
  let mut stream_sha256: Option<[u8; 32]> = None;
  let mut prebuffered_body: Option<Vec<u8>> = None;
  let payload_hash = if parsed.presigned() {
    match ctx.header("x-amz-content-sha256") {
      None => PayloadSha256::Static(UNSIGNED_PAYLOAD),
      Some(h) if h.trim().eq_ignore_ascii_case(UNSIGNED_PAYLOAD) => {
        PayloadSha256::Static(UNSIGNED_PAYLOAD)
      }
      Some(hdr_hash) => {
        debug_cold_pin(|| {
          verify_hdr_payload_sha256(
            ctx,
            hdr_hash,
            &mut streaming,
            &mut stream_sha256,
            &mut prebuffered_body,
          )
        })
        .await?
      }
    }
  } else if let Some(hdr_hash) = ctx.header("x-amz-content-sha256") {
    debug_cold_pin(|| {
      verify_hdr_payload_sha256(
        ctx,
        hdr_hash,
        &mut streaming,
        &mut stream_sha256,
        &mut prebuffered_body,
      )
    })
    .await?
  } else if ctx.has_stream_body() {
    return Err(S3Error::new(
      S3ErrCode::MissingSecurityHeader,
      "x-amz-content-sha256 header is required for header-signed streaming requests",
    ));
  } else if ctx.body().is_empty() {
    PayloadSha256::Static(EMPTY_SHA256_HEX)
  } else {
    PayloadSha256::Hex(encode_hex_32(&sha256(ctx.body())))
  };

  let method_str = match ctx.method() {
    Method::Other => ctx.method_str(),
    m => m.as_str(),
  };
  let canon_input = CanonicalInput {
    method: method_str,
    raw_path: ctx.head().path(),
    query_pairs: query.raw_pairs(),
    headers: &hdr_lookup,
    payload_sha256: payload_hash.as_str()?,
  };

  let access_key = parsed.access_key();
  let resolved = debug_cold_pin(|| {
    retry_s3_kv(8, || async {
      resolve_s3_auth_credential(plane, access_key).await
    })
  })
  .await?;
  let (tenant_id, principal, secret, scope) = match &resolved {
    ResolvedS3Credential::Permanent {
      tenant_id,
      principal,
      secret,
    } => (*tenant_id, principal, secret.as_slice(), None),
    ResolvedS3Credential::Scoped {
      tenant_id,
      principal,
      scope,
    } => (*tenant_id, principal, scope.secret.as_slice(), Some(scope)),
  };
  let seed_sig = verify_request(
    &parsed,
    &canon_input,
    secret,
    now_secs(),
    opts.max_skew_secs,
  )
  .map_err(map_sigv4_err)?;

  match scope {
    None => {
      if parsed.security_token().is_some() {
        return Err(denied("invalid or unissued temporary security token"));
      }
    }
    Some(scope) => enforce_scoped_request(
      ctx,
      query,
      ScopedCheckReq {
        principal_caps: principal.cap_mask,
        base_domain: opts.base_domain,
        route: opts.route,
        scope,
        token: parsed.security_token(),
        streaming,
        prebuffered_body: prebuffered_body.as_deref(),
      },
    )?,
  }

  let payload_stream = if let Some(buf) = prebuffered_body {
    ReqPayloadStream::with_prebuffered(buf)
  } else {
    let chunked_cfg = streaming.map(|kind| {
      let k_signing = if kind == StreamingKind::UnsignedTrailer {
        [0_u8; 32]
      } else {
        derive_signing_key(secret, parsed.date(), parsed.region(), "s3")
      };
      AwsChunkedCfg {
        kind,
        trailer_hdr: ctx.header("x-amz-trailer").map(str::to_owned),
        k_signing,
        amz_date: parsed.amz_date().to_owned(),
        scope: parsed.credential_scope(),
        seed_sig,
      }
    });
    ReqPayloadStream::from_ctx(ctx, stream_sha256, chunked_cfg)?
  };

  let Some(principal_id) = PrincipalId::new(principal.principal_id) else {
    return Err(denied("zero principal id is invalid"));
  };
  Ok(Some((
    AuthSession {
      tenant_id,
      principal_id,
      engine_id: EngineId::S3,
      cap_mask: CapMask::from_raw(match scope {
        Some(scope) => principal.cap_mask & scope.cap_mask,
        None => principal.cap_mask,
      }),
      trigger_ctx: TriggerCtx::new(opts.trace_id),
      is_system: false,
    },
    payload_stream,
    scope.and_then(|s| (s.max_object_bytes > 0).then_some(s.max_object_bytes)),
  )))
}

const SCOPED_WIRE_MAGIC: [u8; 4] = *b"STS2";
const SCOPED_TOKEN_TAG: &str = "STS2";
const SCOPED_TOKEN_DOMAIN: &[u8] = b"anydb-s3-sts2-scope-v1";
const MAX_SCOPED_TTL_SECS: u64 = 604_800;

fn invalid_argument(msg: &str) -> S3Error {
  S3Error::new(S3ErrCode::InvalidArgument, msg)
}

/// Wire payload persisted in `CredentialRow::verifier` for scoped session credentials.
#[derive(Encode, Decode)]
struct ScopedCredWire {
  magic: [u8; 4],
  secret: Vec<u8>,
  token_digest: [u8; 32],
  bucket: String,
  key_prefix: String,
  cap_mask: u64,
  max_object_bytes: u64,
  expires_ms: u64,
}

struct ScopedTokenInput<'a> {
  secret: &'a [u8],
  cred_id: u64,
  tenant_id: TenantId,
  principal_id: u64,
  bucket: &'a str,
  key_prefix: &'a str,
  cap_mask: u64,
  max_object_bytes: u64,
  expires_ms: u64,
}

fn push_token_field(out: &mut Vec<u8>, bytes: &[u8]) {
  out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
  out.extend_from_slice(bytes);
}

fn scoped_token_mac(input: &ScopedTokenInput<'_>) -> [u8; 32] {
  let mut buf =
    Vec::with_capacity(input.secret.len() + input.bucket.len() + input.key_prefix.len() + 64);
  push_token_field(&mut buf, SCOPED_TOKEN_DOMAIN);
  push_token_field(&mut buf, input.secret);
  buf.extend_from_slice(&input.cred_id.to_be_bytes());
  buf.extend_from_slice(&input.tenant_id.get().to_be_bytes());
  buf.extend_from_slice(&input.principal_id.to_be_bytes());
  push_token_field(&mut buf, input.bucket.as_bytes());
  push_token_field(&mut buf, input.key_prefix.as_bytes());
  buf.extend_from_slice(&input.cap_mask.to_be_bytes());
  buf.extend_from_slice(&input.max_object_bytes.to_be_bytes());
  buf.extend_from_slice(&input.expires_ms.to_be_bytes());
  sha256(&buf)
}

pub(crate) fn decode_scoped_cred(
  verifier: &[u8],
  row_expires_ms: Option<u64>,
) -> S3Result<ScopedS3Cred> {
  let wire: ScopedCredWire =
    icode::decode(verifier).map_err(|_| denied("malformed scoped S3 credential payload"))?;
  if wire.magic != SCOPED_WIRE_MAGIC {
    return Err(denied("unknown scoped S3 credential payload magic"));
  }
  if wire.secret.is_empty() || wire.bucket.is_empty() || wire.cap_mask == 0 {
    return Err(denied("incomplete scoped S3 credential scope"));
  }
  if wire.cap_mask & !CAP_S3_ALL != 0
    || (wire.cap_mask & CAP_S3_WRITE != 0 && wire.max_object_bytes == 0)
  {
    return Err(denied("invalid scoped S3 credential capabilities"));
  }
  if row_expires_ms != Some(wire.expires_ms) {
    return Err(denied("scoped S3 credential expiry mismatch"));
  }
  Ok(ScopedS3Cred {
    secret: wire.secret,
    token_digest: wire.token_digest,
    bucket: wire.bucket,
    key_prefix: wire.key_prefix,
    cap_mask: wire.cap_mask,
    max_object_bytes: wire.max_object_bytes,
    expires_ms: wire.expires_ms,
  })
}

/// Provisions a time-limited scoped S3 session credential bound to one bucket and key prefix.
pub async fn provision_s3_scoped_credential<S: KvStore + Clone>(
  plane: &TenantPlane<S>,
  caller: &AuthSession,
  req: &S3ScopedCredReq<'_>,
) -> S3Result<S3ScopedCred> {
  if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
    return Err(denied("tenant admin capability required"));
  }
  if req.secret.is_empty() {
    return Err(invalid_argument("scoped S3 secret key must not be empty"));
  }
  if req.bucket.is_empty() {
    return Err(invalid_argument("scoped S3 bucket must not be empty"));
  }
  if req.cap_mask == 0 || (req.cap_mask & !CAP_S3_ALL) != 0 {
    return Err(invalid_argument(
      "scoped S3 capability mask has unsupported bits",
    ));
  }
  if req.ttl_secs == 0 || req.ttl_secs > MAX_SCOPED_TTL_SECS {
    return Err(invalid_argument(
      "scoped S3 credential ttl_secs out of range",
    ));
  }
  if (req.cap_mask & CAP_S3_WRITE) != 0 && req.max_object_bytes == 0 {
    return Err(invalid_argument(
      "write-capable scoped credential needs max_object_bytes",
    ));
  }
  let Some(principal) =
    debug_cold_pin(|| plane.get_principal(caller.tenant_id, req.principal_id)).await?
  else {
    return Err(S3Error::new(
      S3ErrCode::InvalidAccessKeyId,
      "principal does not exist in caller tenant",
    ));
  };
  if !principal.enabled {
    return Err(denied("target principal is disabled"));
  }
  if principal.cap_mask & req.cap_mask != req.cap_mask {
    return Err(denied(
      "principal lacks capabilities requested by the scoped credential",
    ));
  }
  let cred_id = debug_cold_pin(|| plane.alloc_global(b"credential_id")).await?;
  let access_key = encode_s3_access_key_u64(caller.tenant_id, cred_id)?;
  let now = now_ms();
  let expires_ms = now.saturating_add(req.ttl_secs.saturating_mul(1000));
  let mac = scoped_token_mac(&ScopedTokenInput {
    secret: req.secret,
    cred_id,
    tenant_id: caller.tenant_id,
    principal_id: req.principal_id,
    bucket: req.bucket,
    key_prefix: req.key_prefix,
    cap_mask: req.cap_mask,
    max_object_bytes: req.max_object_bytes,
    expires_ms,
  });
  let security_token = format!("{SCOPED_TOKEN_TAG}.{cred_id:016x}.{}", encode_hex(&mac));
  let wire = ScopedCredWire {
    magic: SCOPED_WIRE_MAGIC,
    secret: req.secret.to_vec(),
    token_digest: sha256(security_token.as_bytes()),
    bucket: req.bucket.to_owned(),
    key_prefix: req.key_prefix.to_owned(),
    cap_mask: req.cap_mask,
    max_object_bytes: req.max_object_bytes,
    expires_ms,
  };
  let record = CredentialRecord {
    credential_id: cred_id,
    tenant_id: caller.tenant_id.get(),
    principal_id: req.principal_id,
    engine_id: EngineId::S3.get(),
    kind: CRED_KIND_SCOPED,
    secret: icode::encode(&wire),
    enabled: true,
    created_ms: now,
    expires_ms: Some(expires_ms),
  };
  debug_cold_pin(|| plane.save_credential(&record, &access_key)).await?;
  Ok(S3ScopedCred {
    credential_id: cred_id,
    access_key,
    security_token,
    bucket: req.bucket.to_owned(),
    key_prefix: req.key_prefix.to_owned(),
    cap_mask: req.cap_mask,
    max_object_bytes: req.max_object_bytes,
    expires_ms,
  })
}

/// Disables the S3 credential named by `access_key` inside the caller tenant.
pub async fn revoke_s3_credential<S: KvStore + Clone>(
  plane: &TenantPlane<S>,
  caller: &AuthSession,
  access_key: &str,
) -> S3Result<bool> {
  if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
    return Err(denied("tenant admin capability required"));
  }
  Ok(debug_cold_pin(|| plane.revoke_credential(caller.tenant_id, EngineId::S3, access_key)).await?)
}
