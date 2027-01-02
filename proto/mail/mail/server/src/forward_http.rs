//! Unauthenticated public HTTP handlers for forwarding destination confirmation and
//! RFC 8058 one-click opt-out, plus DKIM-signed verification email construction (`EM1_10`).

use core::{fmt::Write as _, net::IpAddr, str::from_utf8};

use anydb_mail_core::{
  Error as CoreError, FWD_TOKEN_CONFIRM, FWD_TOKEN_OPTOUT, MailAllocCategory, MailBlobCoord,
  MailForwardDestRecord, MailPlane, OutboxRecord, OutboxReq, coord_blob_ref, forward_object_key,
  normalize_domain, normalize_forward_dest, placement_for_size,
};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore, PutCond};
use anydb_spi_proto::EventEmitSpi;
use anydb_spi_rel::{RelKey, RelRow, RowBuilder, StaticTable, row_key, static_row_aad_key};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, KeyspaceId, RowKeyAad, TenantId};
use byte_hex::{decode_hex_array, encode_hex, hex_digit};
#[cfg(feature = "send")]
use mail_auth_core::DkimSigner;
use serde::Deserialize;
use smtp_codec::split_mailbox_norm;

#[cfg(feature = "send")]
use crate::outbound::dkim_material_for;
use crate::{
  error::{Error, Result},
  events::{MailEventPayload, MailEventStage, stage_mail_event_in_txn},
  util::{format_rfc2822_utc, new_trace_id, sanitize_header_value},
};

/// Public path serving confirmation preview (`GET`) and atomic confirmation (`POST`).
pub const FORWARD_CONFIRM_PATH: &str = "/mail/forward/confirm";
/// Public path serving RFC 8058 one-click opt-out (`POST`).
pub const FORWARD_OPTOUT_PATH: &str = "/mail/forward/optout";
const TOKEN_BYTE_LEN: usize = 32;
const MAX_HTTP_BODY_BYTES: usize = 16 * 1024;

/// Framework-agnostic public HTTP request envelope compatible with `hio::srv::Router`.
#[derive(Debug, Clone)]
pub struct ForwardHttpReq<'a> {
  /// HTTP method (`"GET"`, `"POST"`, etc.).
  pub method: &'a str,
  /// Normalized request path without query string.
  pub path: &'a str,
  /// Raw URL query string (without leading `?`).
  pub query: &'a str,
  /// Request header pairs `(name, value)`.
  pub headers: &'a [(&'a str, &'a str)],
  /// Raw request body bytes.
  pub body: &'a [u8],
  /// Connected socket peer IP address.
  pub peer_ip: Option<IpAddr>,
  /// Whether forwarded proxy IP headers (`CF-Connecting-IP`, `X-Real-IP`, `X-Forwarded-For`)
  /// may be trusted for audit recording.
  pub trust_proxy_ip: bool,
  /// Current event timestamp in milliseconds.
  pub now_ms: u64,
}

/// Framework-agnostic HTTP response emitted by the public forward verification endpoints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardHttpResp {
  /// HTTP status code (`200`, `400`, `404`, `405`, `410`).
  pub status: u16,
  /// Response `Content-Type` header value.
  pub content_type: &'static str,
  /// Static security headers (`Cache-Control`, `X-Content-Type-Options`, `X-Frame-Options`, `CSP`).
  pub headers: Vec<(&'static str, &'static str)>,
  /// UTF-8 HTML or plain-text response body.
  pub body: Vec<u8>,
}

/// Inputs required to build a `verify@<base>` confirmation email (`EM1_10`).
#[derive(Debug, Clone)]
pub struct VerifyEmailBuildReq<'a> {
  /// Verified platform or sender domain hosting `verify@<sender_domain>`.
  pub sender_domain: &'a str,
  /// Target forwarding recipient address (`local@domain`).
  pub recipient: &'a str,
  /// Public HTTPS base URL hosting `/mail/forward/confirm` and `/mail/forward/optout`.
  pub public_base_url: &'a str,
  /// Raw 256-bit confirmation token returned by `MailPlane::add_forward_dest`.
  pub confirm_token: &'a [u8],
  /// Raw 256-bit one-click opt-out token returned by `MailPlane::add_forward_dest`.
  pub optout_token: &'a [u8],
  /// Reporting MTA hostname used for fallback `Message-ID`.
  pub hostname: &'a str,
  /// Creation timestamp in milliseconds.
  pub now_ms: u64,
}

/// Built `verify@<base>` RFC 5322 email ready for signing and outbox submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyEmailBuild {
  /// Canonical `verify@<sender_domain>` envelope and header sender address.
  pub envelope_from: String,
  /// Normalized recipient address.
  pub recipient: String,
  /// HTTPS confirmation link (`{public_base_url}/mail/forward/confirm?t={code}`).
  pub confirm_url: String,
  /// HTTPS RFC 8058 one-click opt-out link (`{public_base_url}/mail/forward/optout?t={code}`).
  pub optout_url: String,
  /// Hex-encoded verification token usable directly by CLI/API confirmation callers.
  pub verify_code: String,
  /// CRLF-formatted RFC 5322 message payload with RFC 8058 `List-Unsubscribe` headers.
  pub raw_eml: Vec<u8>,
}

/// Parameters for queuing a DKIM-signed verification email and linking `verify_outbox_id`.
#[derive(Debug, Clone)]
pub struct QueueVerifyEmailReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owning domain identifier (used for outbox metadata and optional domain daily quota when present).
  pub domain_id: u64,
  /// Object storage bucket resource identifier for raw mail payload persistence.
  pub bucket_resource_id: u64,
  /// Verified platform or sender domain hosting `verify@<sender_domain>`.
  pub sender_domain: &'a str,
  /// Target forwarding recipient address (`local@domain`).
  pub recipient: &'a str,
  /// Public HTTPS base URL hosting `/mail/forward/confirm` and `/mail/forward/optout`.
  pub public_base_url: &'a str,
  /// Raw 256-bit confirmation token.
  pub confirm_token: &'a [u8],
  /// Raw 256-bit one-click opt-out token.
  pub optout_token: &'a [u8],
  /// Reporting MTA hostname.
  pub hostname: &'a str,
  /// Event timestamp in milliseconds.
  pub now_ms: u64,
}

/// Encodes raw 256-bit token bytes into lowercase hexadecimal (`64` ASCII chars).
#[must_use]
pub fn encode_forward_token_hex(raw_token: &[u8]) -> String {
  encode_hex(raw_token)
}

/// Decodes a `64`-character hexadecimal forward token into raw `32`-byte token bytes.
#[must_use]
pub fn decode_forward_token_hex(raw_hex: &str) -> Option<Vec<u8>> {
  decode_hex_array::<TOKEN_BYTE_LEN>(raw_hex.trim().as_bytes()).map(|bytes| bytes.to_vec())
}

fn percent_decode(raw: &str, plus_as_space: bool) -> Option<String> {
  let b = raw.as_bytes();
  let (mut out, mut i) = (Vec::with_capacity(b.len()), 0usize);
  while i < b.len() {
    match b[i] {
      b'%' => {
        out.push((hex_digit(*b.get(i + 1)?)? << 4) | hex_digit(*b.get(i + 2)?)?);
        i += 3;
      }
      b'+' if plus_as_space => {
        out.push(b' ');
        i += 1;
      }
      byte => {
        out.push(byte);
        i += 1;
      }
    }
  }
  String::from_utf8(out).ok()
}

fn find_kv_param(encoded: &str, key: &str, plus_as_space: bool) -> Option<String> {
  for pair in encoded.trim_start_matches('?').split('&') {
    if let Some((k, v)) = pair.split_once('=')
      && let Some(dk) = percent_decode(k, plus_as_space)
      && dk.eq_ignore_ascii_case(key)
    {
      return percent_decode(v, plus_as_space);
    }
  }
  None
}

fn header_value<'a>(headers: &'a [(&'a str, &'a str)], name: &str) -> Option<&'a str> {
  headers
    .iter()
    .find(|(k, _)| k.eq_ignore_ascii_case(name))
    .map(|(_, v)| v.trim())
}

#[derive(Deserialize)]
struct ForwardTokenJson {
  #[serde(default)]
  t: Option<String>,
  #[serde(default)]
  token: Option<String>,
}

fn extract_json_token_field(body: &str) -> Option<String> {
  let trimmed = body.trim_start_matches([' ', '\t', '\r', '\n']);
  // Only a top-level JSON object is accepted, so an array cannot fill the
  // positional field slots of the derived struct.
  if !trimmed.starts_with('{') {
    return None;
  }
  let parsed: ForwardTokenJson = sonic_rs::from_str(trimmed).ok()?;
  parsed.t.or(parsed.token)
}

fn extract_post_token(req: &ForwardHttpReq<'_>) -> Option<Vec<u8>> {
  if req.body.len() > MAX_HTTP_BODY_BYTES {
    return None;
  }
  if let Some(tok) = find_kv_param(req.query, "t", false).and_then(|s| decode_forward_token_hex(&s))
  {
    return Some(tok);
  }
  let body_str = (!req.body.is_empty())
    .then(|| from_utf8(req.body).ok())
    .flatten()?;
  find_kv_param(body_str, "t", true)
    .and_then(|s| decode_forward_token_hex(&s))
    .or_else(|| extract_json_token_field(body_str).and_then(|s| decode_forward_token_hex(&s)))
}

fn resolve_client_ip(headers: &[(&str, &str)], peer_ip: Option<IpAddr>, trust: bool) -> String {
  if trust {
    for hdr in ["cf-connecting-ip", "x-real-ip"] {
      if let Some(ip) = header_value(headers, hdr).and_then(|v| v.parse::<IpAddr>().ok()) {
        return ip.to_string();
      }
    }
    if let Some(ip) = header_value(headers, "x-forwarded-for")
      .and_then(|v| v.split(',').find_map(|p| p.trim().parse::<IpAddr>().ok()))
    {
      return ip.to_string();
    }
  }
  peer_ip.map_or_else(String::new, |ip| ip.to_string())
}

fn html_escape(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  for ch in raw.chars() {
    let esc = match ch {
      '&' => "&amp;",
      '<' => "&lt;",
      '>' => "&gt;",
      '"' => "&quot;",
      '\'' => "&#x27;",
      '/' => "&#x2f;",
      _ => {
        out.push(ch);
        continue;
      }
    };
    out.push_str(esc);
  }
  out
}

fn html_resp(status: u16, title: &str, body_html: &str) -> ForwardHttpResp {
  let doc = format!(
    "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
     <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>{}</title></head>\
     <body style=\"font-family:system-ui,sans-serif;max-width:520px;margin:48px auto;padding:16px;\">{body_html}</body></html>",
    html_escape(title)
  );
  ForwardHttpResp {
    status,
    content_type: "text/html; charset=utf-8",
    headers: vec![
      ("cache-control", "no-store, max-age=0"),
      ("x-content-type-options", "nosniff"),
      ("x-frame-options", "DENY"),
      (
        "content-security-policy",
        "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'",
      ),
    ],
    body: doc.into_bytes(),
  }
}

fn err_page(status: u16, title: &str, detail: &str) -> ForwardHttpResp {
  html_resp(status, title, &format!("<h1>{title}</h1><p>{detail}</p>"))
}

fn consume_err_page(err: CoreError, op: &str) -> ForwardHttpResp {
  match err {
    CoreError::PermissionDenied => err_page(
      410,
      "Link unavailable",
      &format!("{op} token expired or already used."),
    ),
    CoreError::NotFound => err_page(404, "Not found", "Forwarding destination does not exist."),
    _ => err_page(
      500,
      "Temporary error",
      &format!("Unable to process {op} right now."),
    ),
  }
}

fn validate_one_click_optout_headers(req: &ForwardHttpReq<'_>) -> bool {
  if req.body.len() > MAX_HTTP_BODY_BYTES
    || header_value(req.headers, "list-unsubscribe-post")
      .is_some_and(|h| !h.eq_ignore_ascii_case("List-Unsubscribe=One-Click"))
  {
    return false;
  }
  if req.body.is_empty() {
    return true;
  }
  let Ok(trimmed) = from_utf8(req.body).map(str::trim) else {
    return false;
  };
  trimmed.eq_ignore_ascii_case("List-Unsubscribe=One-Click")
    || find_kv_param(trimmed, "t", true).is_some()
}

/// Renders the confirmation page for `GET /mail/forward/confirm?t=<token>`.
///
/// Strictly read-only via [`MailPlane::lookup_forward_token`] so enterprise mail gateway
/// link-prefetch scanners never activate a forwarding destination.
pub async fn handle_forward_confirm_get<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &ForwardHttpReq<'_>,
) -> ForwardHttpResp {
  let Some(raw_token) =
    find_kv_param(req.query, "t", false).and_then(|s| decode_forward_token_hex(&s))
  else {
    return err_page(400, "Invalid link", "Missing or malformed token.");
  };
  let idx = match plane.lookup_forward_token(&raw_token, req.now_ms).await {
    Ok(Some(row)) => row,
    Ok(None) => {
      return err_page(
        410,
        "Link unavailable",
        "Verification link expired or used.",
      );
    }
    Err(_) => return err_page(500, "Temporary error", "Please retry later."),
  };
  if idx.token_kind != FWD_TOKEN_CONFIRM {
    return err_page(400, "Invalid link", "Token is not for confirmation.");
  }
  let (dest_esc, tok_hex) = (
    html_escape(&idx.dest_norm),
    encode_forward_token_hex(&raw_token),
  );
  html_resp(
    200,
    "Confirm email forwarding",
    &format!(
      "<h1>Confirm email forwarding</h1>\
       <p>Click below to authorize forwarding to <code>{dest_esc}</code>.</p>\
       <form method=\"POST\" action=\"{FORWARD_CONFIRM_PATH}\">\
       <input type=\"hidden\" name=\"t\" value=\"{tok_hex}\">\
       <button type=\"submit\">Confirm forwarding destination</button></form>"
    ),
  )
}

/// Atomically consumes a confirmation token via `POST /mail/forward/confirm` and emits
/// a `forward_dest_verified` mail path event.
pub async fn handle_forward_confirm_post<S: KvStore + Clone, O: ObjStore, E: EventEmitSpi>(
  plane: &MailPlane<S, O>,
  emitter: &E,
  req: &ForwardHttpReq<'_>,
) -> ForwardHttpResp {
  let Some(raw_token) = extract_post_token(req) else {
    return err_page(400, "Invalid request", "Missing or malformed token.");
  };
  let client_ip = resolve_client_ip(req.headers, req.peer_ip, req.trust_proxy_ip);
  let record = match plane
    .consume_forward_token(&raw_token, FWD_TOKEN_CONFIRM, &client_ip, req.now_ms)
    .await
  {
    Ok(rec) => rec,
    Err(err) => return consume_err_page(err, "confirmation"),
  };

  if let Some(tid) = TenantId::new(record.tenant_id)
    && emitter.has_rules(tid, EngineId::MAIL, false)
  {
    let path = format!("mail/forward/{}", record.dest_norm);
    let payload = MailEventPayload {
      outbox_id: record.verify_outbox_id,
      account_id: record.dest_id,
      trace_id: record.dest_id,
      ..MailEventPayload::default()
    };
    let enqueue_res = plane
      .with_raw_txn(tid, MailForwardDestRecord::TABLE, |writer| {
        stage_mail_event_in_txn(
          emitter,
          writer,
          &MailEventStage {
            tenant_id: tid,
            path: &path,
            kind: "forward_dest_verified",
            occurrence_id: record.dest_id,
            payload: &payload,
            ctx: &TriggerCtx {
              trace_id: record.dest_id,
              hop_depth: 0,
            },
            commit_ts: req.now_ms,
          },
        )
        .map(|_| ())
      })
      .await;
    if let Err(err) = enqueue_res {
      log::warn!(
        "mail forward_dest_verified event enqueue failed: tenant_id={} dest_id={} err={err}",
        tid.get(),
        record.dest_id
      );
    }
  }

  let dest_esc = html_escape(&record.dest_norm);
  let body = format!(
    "<h1>Forwarding verified</h1><p><code>{dest_esc}</code> is now authorized to receive forwarded mail.</p>"
  );
  html_resp(200, "Forwarding destination verified", &body)
}

/// Atomically processes a recipient opt-out via `POST /mail/forward/optout?t=<token>`,
/// supporting RFC 8058 `List-Unsubscribe-Post: List-Unsubscribe=One-Click`.
pub async fn handle_forward_optout_post<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &ForwardHttpReq<'_>,
) -> ForwardHttpResp {
  if !validate_one_click_optout_headers(req) {
    return err_page(400, "Invalid request", "Malformed RFC 8058 payload.");
  }
  let Some(raw_token) = extract_post_token(req) else {
    return err_page(400, "Invalid request", "Missing or malformed token.");
  };
  let record = match plane
    .consume_forward_token(&raw_token, FWD_TOKEN_OPTOUT, "", req.now_ms)
    .await
  {
    Ok(rec) => rec,
    Err(err) => return consume_err_page(err, "opt-out"),
  };
  let dest_esc = html_escape(&record.dest_norm);
  let body = format!(
    "<h1>Unsubscribed</h1><p>Forwarding to <code>{dest_esc}</code> has been revoked and disabled.</p>"
  );
  html_resp(200, "Unsubscribed from forwarding", &body)
}

/// Dispatches unauthenticated public forwarding verification endpoints (`/mail/forward/confirm`
/// and `/mail/forward/optout`), returning `None` for any unrelated path.
pub async fn dispatch_forward_http<S: KvStore + Clone, O: ObjStore, E: EventEmitSpi>(
  plane: &MailPlane<S, O>,
  emitter: &E,
  req: &ForwardHttpReq<'_>,
) -> Option<ForwardHttpResp> {
  match (req.path, req.method) {
    (FORWARD_CONFIRM_PATH, "GET") => Some(handle_forward_confirm_get(plane, req).await),
    (FORWARD_CONFIRM_PATH, "POST") => Some(handle_forward_confirm_post(plane, emitter, req).await),
    (FORWARD_OPTOUT_PATH, "POST") => Some(handle_forward_optout_post(plane, req).await),
    (FORWARD_CONFIRM_PATH, _) | (FORWARD_OPTOUT_PATH, _) => {
      Some(err_page(405, "Method not allowed", "Unsupported method."))
    }
    _ => None,
  }
}

/// Builds a strictly CRLF-formatted `verify@<sender_domain>` confirmation email containing
/// the verification URL, verification code, and RFC 8058 `List-Unsubscribe` headers.
pub fn build_forward_verify_email(req: &VerifyEmailBuildReq<'_>) -> Result<VerifyEmailBuild> {
  let domain_norm = normalize_domain(req.sender_domain)?;
  let recipient = normalize_forward_dest(req.recipient)?;
  if req.confirm_token.len() != TOKEN_BYTE_LEN || req.optout_token.len() != TOKEN_BYTE_LEN {
    return Err(Error::Config("forward verification token must be 32 bytes"));
  }
  let base_url = req.public_base_url.trim().trim_end_matches('/');
  if !base_url.starts_with("https://") && !base_url.starts_with("http://") {
    return Err(Error::Config("invalid public_base_url scheme"));
  }
  let confirm_hex = encode_forward_token_hex(req.confirm_token);
  let optout_hex = encode_forward_token_hex(req.optout_token);
  let confirm_clean =
    sanitize_header_value(&format!("{base_url}{FORWARD_CONFIRM_PATH}?t={confirm_hex}"));
  let optout_clean =
    sanitize_header_value(&format!("{base_url}{FORWARD_OPTOUT_PATH}?t={optout_hex}"));
  let envelope_from = format!("verify@{domain_norm}");
  let host_clean = sanitize_header_value(req.hostname);
  let msg_host = if host_clean.is_empty() {
    &domain_norm
  } else {
    &host_clean
  };
  let date_str = format_rfc2822_utc(req.now_ms);
  let mut rand_bytes = [0_u8; 16];
  getrandom::fill(&mut rand_bytes).map_err(|_| Error::Config("os entropy failure"))?;
  let msg_nonce = encode_hex(&rand_bytes[..8]);
  let boundary_nonce = encode_hex(&rand_bytes[8..]);
  let boundary = format!("anydb-fwd-verify-{boundary_nonce}");

  let mut out = String::with_capacity(2048);
  let _ = write!(
    out,
    "From: Mail Forwarding Verification <{envelope_from}>\r\nTo: <{recipient}>\r\n\
     Subject: Confirm email forwarding to {recipient}\r\nDate: {date_str}\r\n\
     Message-ID: <verify-{msg_nonce}-{}@{msg_host}>\r\nAuto-Submitted: auto-generated\r\n\
     List-Unsubscribe: <{optout_clean}>\r\nList-Unsubscribe-Post: List-Unsubscribe=One-Click\r\n\
     MIME-Version: 1.0\r\nContent-Type: multipart/alternative; boundary=\"{boundary}\"\r\n\r\n\
     --{boundary}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Transfer-Encoding: 8bit\r\n\r\n\
     Please confirm that you want to receive forwarded mail at {recipient}.\r\n\
     Confirm link: {confirm_clean}\r\nVerification code: {confirm_hex}\r\nOne-click opt-out: {optout_clean}\r\n\r\n\
     --{boundary}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Transfer-Encoding: 8bit\r\n\r\n\
     <html><body><p>Confirm email forwarding for <code>{}</code>:</p>\r\n\
     <p><a href=\"{}\">Confirm forwarding destination</a></p>\r\n\
     <p>Verification code: <code>{confirm_hex}</code></p>\r\n\
     <p>Did not request this? <a href=\"{}\">Opt out</a></p></body></html>\r\n\
     --{boundary}--\r\n",
    req.now_ms,
    html_escape(&recipient),
    html_escape(&confirm_clean),
    html_escape(&optout_clean)
  );

  Ok(VerifyEmailBuild {
    envelope_from,
    recipient,
    confirm_url: confirm_clean,
    optout_url: optout_clean,
    verify_code: confirm_hex,
    raw_eml: out.into_bytes(),
  })
}

fn outbox_dest_key(tenant_id: TenantId, outbox_id: u64) -> Vec<u8> {
  let tid = tenant_id.get().to_be_bytes();
  let tbl = MailForwardDestRecord::TABLE.get().to_be_bytes();
  [b"s\x08", &tid[..], &tbl[..], b"x", &outbox_id.to_be_bytes()].concat()
}

/// Builds, optionally DKIM-signs, persists, and queues a `verify@<base>` confirmation email,
/// atomically linking `outbox.outbox_id` to `mail_forward_dest.verify_outbox_id`.
pub async fn queue_forward_verify_email<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &QueueVerifyEmailReq<'_>,
) -> Result<(VerifyEmailBuild, OutboxRecord)> {
  if req.bucket_resource_id == 0 {
    return Err(Error::Config("mail bucket_resource_id must be non-zero"));
  }
  let built = build_forward_verify_email(&VerifyEmailBuildReq {
    sender_domain: req.sender_domain,
    recipient: req.recipient,
    public_base_url: req.public_base_url,
    confirm_token: req.confirm_token,
    optout_token: req.optout_token,
    hostname: req.hostname,
    now_ms: req.now_ms,
  })?;
  let (_, domain_norm) = split_mailbox_norm(&built.envelope_from)
    .ok_or(Error::Config("invalid verify sender domain"))?;
  let (_, rcpt_domain) =
    split_mailbox_norm(&built.recipient).ok_or(Error::Config("invalid verify recipient"))?;

  let mut signed_raw = built.raw_eml.clone();
  #[cfg(feature = "send")]
  if let Some(mat) = dkim_material_for(plane, &domain_norm)
    .await?
    .into_iter()
    .next()
  {
    let sig = DkimSigner::new(&mat.domain, &mat.selector, mat.key)
      .with_timestamp(req.now_ms / 1_000)
      .sign(&built.raw_eml)
      .map_err(|_| Error::Config("verify email DKIM signing failed"))?;
    signed_raw = [sig.as_bytes(), b"\r\n", &built.raw_eml].concat();
  }
  #[cfg(not(feature = "send"))]
  let _ = domain_norm;

  let mut dest_row = plane
    .get_forward_dest(req.tenant_id, &built.recipient)
    .await?
    .ok_or(Error::Mail(CoreError::NotFound))?;
  let outbox_id = plane.alloc_id(MailAllocCategory::Outbox).await?;
  let prev_outbox_id = dest_row.verify_outbox_id;
  // Preserve `verify_state`/`updated_ms` so `idx_mail_forward_dest_state` stays exact in txn.
  dest_row.verify_outbox_id = outbox_id;
  let dest_norm_bytes = dest_row.dest_norm.as_bytes().to_vec();
  let dest_key = dest_row.key();
  let dest_shard = dest_key.shard_key();
  let dest_handle = dest_key.to_handle();
  let kv_key = static_row_aad_key(
    MailForwardDestRecord::TABLE,
    dest_shard.as_slice(),
    dest_handle.as_slice(),
  )?;
  let mut dest_rval = Vec::new();
  {
    let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
    let mut builder = RowBuilder::new_with_aad(&mut dest_rval, aad);
    dest_row.encode(&mut builder)?;
  }
  let dest_rkey = row_key(
    !MailForwardDestRecord::SCHEMA.shard_by.is_empty(),
    dest_shard.as_slice(),
    MailForwardDestRecord::TABLE,
    dest_handle.as_slice(),
  )?
  .into_vec();
  let canon_key_text = forward_object_key(req.tenant_id.get(), outbox_id);
  let canon_key = ObjKey::parse(&canon_key_text)?;
  let _ = plane
    .obj()
    .put(&canon_key, &signed_raw, PutCond::if_absent())
    .await?;
  let raw_blob_ref = coord_blob_ref(
    req.bucket_resource_id,
    MailBlobCoord::Forward {
      tenant_id: req.tenant_id.get(),
      outbox_id,
    },
    &signed_raw,
    placement_for_size(signed_raw.len()),
  );
  let rcpt_li = [built.recipient.clone()];
  let trace_id = new_trace_id()?;
  let outbox_req = OutboxReq {
    tenant_id: req.tenant_id,
    domain_id: req.domain_id,
    account_id: None,
    message_id: 0,
    envelope_from: &built.envelope_from,
    rcpt_domain: &rcpt_domain,
    rcpt_to_li: &rcpt_li,
    raw_blob_ref,
    trace_id,
    hop_depth: 0,
    now_ms: req.now_ms,
  };
  let res = plane
    .create_outbox_with_id(outbox_id, &outbox_req, |writer, row| {
      MailPlane::<S, O>::stage_forward_reclaim_in_writer(
        writer,
        req.tenant_id,
        row.outbox_id,
        req.now_ms,
      )?;
      if prev_outbox_id > 0 && prev_outbox_id != outbox_id {
        writer.put_raw(outbox_dest_key(req.tenant_id, prev_outbox_id), Vec::new())?;
      }
      writer.put_raw(
        outbox_dest_key(req.tenant_id, outbox_id),
        dest_norm_bytes.clone(),
      )?;
      writer.put_raw(dest_rkey.clone(), dest_rval.clone())?;
      Ok::<(), Error>(())
    })
    .await;
  if res.is_err() {
    let _ = plane.obj().delete(&canon_key, DeleteCond::any()).await;
  }
  Ok((built, res?))
}
