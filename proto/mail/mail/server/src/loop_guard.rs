//! Four-layer inbound forwarding loop guard (`EM1_11`):
//! 1. Standard RFC 9228 `Delivered-To`, spoof-resistant HMAC `X-AnyDB-Loop`,
//!    RFC 3834 `Auto-Submitted` / Null Reverse-Path guard, and `Received:` cap;
//! 2. Static DFS cycle detection in `anydb_mail_core`;
//! 3. Bounded per-core `S3Fifo` short-term duplicate-forwarding breaker;
//! 4. Zero-bounce-storm SMTP `550 5.4.6` refusal semantics.

use anydb_spi_type::TenantId;
use byte_hex::encode_hex;
use crypto_base::ct_eq;
use ihash::{HashSet, HashSetExt};
use s3fifo::S3Fifo;
use smtp_codec::{should_suppress_auto_reply_raw, split_mailbox_norm};

use crate::{
  config::MailServerConfig,
  error::{Error, Result},
  util::{format_rfc2822_utc, header_value_str, sanitize_header_value, split_header_lines},
};

/// Default tightened `Received:` hop cap (`EM1_11`).
pub const DEFAULT_MAX_RECEIVED_HOPS: usize = 25;
/// Default maximum internal forwarding hops carried by signed `X-AnyDB-Loop` headers.
pub const DEFAULT_MAX_INTERNAL_FORWARD_HOPS: usize = 3;
/// Default per-core `S3Fifo` dedup breaker capacity in entries.
pub const DEFAULT_LOOP_DEDUP_CAP: usize = 8_192;
/// Default per-core `S3Fifo` short-term forwarding dedup TTL (`10` minutes).
pub const DEFAULT_LOOP_DEDUP_TTL_MS: u64 = 10 * 60 * 1_000;
/// Maximum forwards allowed for the same message and recipient inside `dedup_ttl_ms`.
pub const LOOP_DEDUP_MAX_FORWARDS_IN_WINDOW: u8 = 2;

const LOOP_KEY_DERIVE_CTX: &str = "anydb.mail.loop_guard.v1";
const LOOP_SIG_BYTE_LEN: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DedupEntry {
  count: u8,
  window_start_ms: u64,
}

/// Verified `X-AnyDB-Loop` header record after constant-time keyed BLAKE3 verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VerifiedLoopHeader {
  pub hop: usize,
  pub rcpt_tag: String,
  pub rule_id: u64,
}

/// Parameters evaluated on one inbound `ACTION_FORWARD` hop before queuing outbox work.
pub(crate) struct ForwardLoopCheckReq<'a> {
  pub tenant_id: TenantId,
  pub recipient_norm: &'a str,
  pub target_norm: &'a str,
  pub rule_id: u64,
  pub raw_eml: &'a [u8],
  pub now_ms: u64,
}

/// Parameters used when prepending forwarding trace and loop-prevention headers.
pub(crate) struct ForwardLoopHeaderReq<'a> {
  pub secret: &'a [u8; 32],
  pub tenant_id: TenantId,
  pub recipient_norm: &'a str,
  pub rule_id: u64,
  pub next_hop: usize,
  pub hostname: &'a str,
  pub peer_helo: &'a str,
  pub now_ms: u64,
}

/// Derives the 32-byte HMAC key for `X-AnyDB-Loop` from `srs_secret` or cluster `boot_key`.
pub fn build_loop_secret(cfg: &MailServerConfig, boot_key: &[u8; 32]) -> Result<[u8; 32]> {
  let master: &[u8; 32] = match &cfg.srs_secret {
    Some(secret) => {
      if *secret == [0u8; 32] {
        return Err(Error::Config("srs_secret must not be all-zero"));
      }
      secret
    }
    None => {
      if *boot_key == [0u8; 32] {
        return Err(Error::Config("boot_key must not be all-zero"));
      }
      boot_key
    }
  };
  Ok(blake3::derive_key(LOOP_KEY_DERIVE_CTX, master))
}

fn keyed_hex_prefix(secret: &[u8; 32], input: &[u8], byte_len: usize) -> String {
  let digest = blake3::keyed_hash(secret, input);
  let slice = &digest.as_bytes()[..byte_len.min(32)];
  encode_hex(slice)
}

fn rcpt_hmac_tag(secret: &[u8; 32], tenant_id: TenantId, rcpt_norm: &str) -> String {
  let input = format!(
    "{}:{}",
    tenant_id.get(),
    rcpt_norm.trim().to_ascii_lowercase()
  );
  keyed_hex_prefix(secret, input.as_bytes(), 8)
}

fn sign_loop_body(secret: &[u8; 32], body: &str) -> String {
  keyed_hex_prefix(secret, body.as_bytes(), LOOP_SIG_BYTE_LEN)
}

/// Formats one signed `X-AnyDB-Loop` header value (`v1; hop=<n>; rcpt=<hmac8>; rule=<id>; sig=<hmac12>`).
#[must_use]
pub fn format_anydb_loop_header(
  secret: &[u8; 32],
  tenant_id: TenantId,
  rcpt_norm: &str,
  rule_id: u64,
  hop: usize,
) -> String {
  let rcpt_tag = rcpt_hmac_tag(secret, tenant_id, rcpt_norm);
  let body = format!("v1; hop={hop}; rcpt={rcpt_tag}; rule={rule_id}");
  let sig = sign_loop_body(secret, &body);
  format!("{body}; sig={sig}")
}

fn strip_plus_tag(local: &str) -> &str {
  if local.starts_with('"') {
    return local;
  }
  match local.split_once('+') {
    Some((base, _)) if !base.is_empty() => base,
    _ => local,
  }
}

fn normalize_delivered_addr(raw: &str) -> Option<String> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return None;
  }
  let (local, domain) = if trimmed.ends_with('>')
    && let Some(lt) = trimmed.rfind('<')
  {
    let inner = &trimmed[lt + 1..trimmed.len() - 1];
    split_mailbox_norm(inner).or_else(|| split_mailbox_norm(trimmed))?
  } else {
    split_mailbox_norm(trimmed)?
  };
  Some(format!("{}@{domain}", strip_plus_tag(&local)))
}

fn delivered_set_contains(delivered_set: &HashSet<String>, addr: &str) -> bool {
  match normalize_delivered_addr(addr) {
    Some(norm) => delivered_set.contains(&norm),
    None => delivered_set.contains(&addr.trim().to_ascii_lowercase()),
  }
}

/// Extracts normalized RFC 9228 `Delivered-To` addresses from top-level headers.
#[must_use]
pub fn parse_delivered_to_set(raw_eml: &[u8]) -> HashSet<String> {
  let (headers, ..) = split_header_lines(raw_eml);
  let mut out = HashSet::new();
  for hdr in headers {
    if !hdr.name.eq_ignore_ascii_case(b"delivered-to") {
      continue;
    }
    let Some(val) = header_value_str(&hdr) else {
      continue;
    };
    if let Some(norm) = normalize_delivered_addr(val) {
      out.insert(norm);
    }
  }
  out
}

/// Parses and verifies all `X-AnyDB-Loop` headers; forged or malformed entries are ignored.
#[must_use]
pub(crate) fn parse_verified_loop_headers(
  raw_eml: &[u8],
  secret: &[u8; 32],
) -> Vec<VerifiedLoopHeader> {
  let (headers, ..) = split_header_lines(raw_eml);
  let mut out = Vec::new();
  for hdr in headers {
    if !hdr.name.eq_ignore_ascii_case(b"x-anydb-loop") {
      continue;
    }
    let Some(val) = header_value_str(&hdr) else {
      continue;
    };
    if let Some(parsed) = verify_one_loop_header(val, secret) {
      out.push(parsed);
    }
  }
  out
}

fn verify_one_loop_header(raw_val: &str, secret: &[u8; 32]) -> Option<VerifiedLoopHeader> {
  let mut ver_ok = false;
  let mut hop: Option<usize> = None;
  let mut rcpt_tag: Option<String> = None;
  let mut rule_id: Option<u64> = None;
  let mut sig: Option<&str> = None;

  for part in raw_val.split(';') {
    let token = part.trim();
    if token.is_empty() {
      continue;
    }
    if token == "v1" {
      ver_ok = true;
      continue;
    }
    let Some((k, v)) = token.split_once('=') else {
      continue;
    };
    let val = v.trim();
    match k.trim() {
      "hop" => hop = val.parse::<usize>().ok(),
      "rcpt" => {
        if !val.is_empty() {
          rcpt_tag = Some(val.to_ascii_lowercase());
        }
      }
      "rule" => rule_id = val.parse::<u64>().ok(),
      "sig" => sig = Some(val),
      _ => {}
    }
  }

  if !ver_ok {
    return None;
  }
  let hop = hop?;
  let rcpt_tag = rcpt_tag?;
  let rule_id = rule_id?;
  let sig = sig?;

  let canonical_body = format!("v1; hop={hop}; rcpt={rcpt_tag}; rule={rule_id}");
  let expected_sig = sign_loop_body(secret, &canonical_body);
  let sig_bytes = sig.as_bytes();
  if sig_bytes.len() != expected_sig.len() || sig_bytes.len() > LOOP_SIG_BYTE_LEN * 2 {
    return None;
  }
  let mut sig_lower = [0u8; LOOP_SIG_BYTE_LEN * 2];
  sig_lower[..sig_bytes.len()].copy_from_slice(sig_bytes);
  sig_lower[..sig_bytes.len()].make_ascii_lowercase();
  if !ct_eq(&sig_lower[..sig_bytes.len()], expected_sig.as_bytes()) {
    return None;
  }
  Some(VerifiedLoopHeader {
    hop,
    rcpt_tag,
    rule_id,
  })
}

/// Returns `true` when RFC 3834 / Null Reverse-Path auto-reply suppression applies (`EM1_11`).
#[must_use]
pub fn should_suppress_auto_reply(sender: &str, raw_eml: &[u8]) -> bool {
  should_suppress_auto_reply_raw(sender, raw_eml)
}

/// Prepends `Received`, RFC 9228 `Delivered-To`, and signed `X-AnyDB-Loop` headers
/// onto `raw_eml` before forwarding (`EM1_11`).
#[must_use]
pub(crate) fn prepend_forward_loop_headers(
  raw_eml: &[u8],
  req: &ForwardLoopHeaderReq<'_>,
) -> Vec<u8> {
  let host = sanitize_header_value(req.hostname);
  let helo = sanitize_header_value(req.peer_helo);
  let rcpt_clean = sanitize_header_value(req.recipient_norm);
  let date_str = format_rfc2822_utc(req.now_ms);
  let loop_val = format_anydb_loop_header(
    req.secret,
    req.tenant_id,
    &rcpt_clean,
    req.rule_id,
    req.next_hop,
  );
  let prefix = format!(
    "Received: from {helo} by {host} with ESMTP; {date_str}\r\n\
     Delivered-To: {rcpt_clean}\r\n\
     X-AnyDB-Loop: {loop_val}\r\n"
  );
  let mut out = Vec::with_capacity(prefix.len() + raw_eml.len());
  out.extend_from_slice(prefix.as_bytes());
  out.extend_from_slice(raw_eml);
  out
}

fn extract_dedup_msg_fingerprint(raw_eml: &[u8]) -> [u8; 32] {
  let (headers, body_offset, _) = split_header_lines(raw_eml);
  for hdr in headers {
    if hdr.name.eq_ignore_ascii_case(b"message-id")
      && let Some(val) = header_value_str(&hdr)
    {
      let trimmed = val.trim();
      if !trimmed.is_empty() {
        return *blake3::hash(trimmed.as_bytes()).as_bytes();
      }
    }
  }
  let body = raw_eml.get(body_offset..).unwrap_or(raw_eml);
  *blake3::hash(body).as_bytes()
}

fn build_dedup_key(
  tenant_id: TenantId,
  rcpt_norm: &str,
  target_norm: &str,
  msg_fp: &[u8; 32],
) -> [u8; 32] {
  let rcpt_clean = rcpt_norm.trim().to_ascii_lowercase();
  let target_clean = target_norm.trim().to_ascii_lowercase();
  let mut hasher = blake3::Hasher::new();
  hasher.update(&tenant_id.get().to_be_bytes());
  hasher.update(&(rcpt_clean.len() as u64).to_be_bytes());
  hasher.update(rcpt_clean.as_bytes());
  hasher.update(&(target_clean.len() as u64).to_be_bytes());
  hasher.update(target_clean.as_bytes());
  hasher.update(msg_fp);
  *hasher.finalize().as_bytes()
}

/// Per-core bounded forwarding loop detector combining signed trace headers
/// and an `S3Fifo` short-term deduplication breaker (`EM1_11`).
pub(crate) struct LoopGuard {
  secret: [u8; 32],
  max_internal_forward_hops: usize,
  dedup_ttl_ms: u64,
  dedup_cache: S3Fifo<[u8; 32], DedupEntry>,
}

impl LoopGuard {
  /// Constructs a per-core loop guard backed by an 8192-slot `S3Fifo`.
  #[must_use]
  pub fn new(secret: [u8; 32], max_internal_forward_hops: usize, dedup_ttl_ms: u64) -> Self {
    Self {
      secret,
      max_internal_forward_hops: max_internal_forward_hops.max(1),
      dedup_ttl_ms: dedup_ttl_ms.max(1),
      dedup_cache: S3Fifo::new(DEFAULT_LOOP_DEDUP_CAP),
    }
  }

  /// Read-only check indicating whether forwarding `raw_eml` for `rcpt_norm`
  /// would pass RFC 9228 `Delivered-To` and `X-AnyDB-Loop` depth guards (`EM1_05`).
  #[must_use]
  pub fn can_forward_recipient(
    &self,
    tenant_id: TenantId,
    rcpt_norm: &str,
    rule_id: u64,
    raw_eml: &[u8],
  ) -> bool {
    let rcpt_clean = rcpt_norm.trim().to_ascii_lowercase();
    let delivered_set = parse_delivered_to_set(raw_eml);
    if delivered_set_contains(&delivered_set, &rcpt_clean) {
      return false;
    }
    let verified = parse_verified_loop_headers(raw_eml, &self.secret);
    let expected_tag = rcpt_hmac_tag(&self.secret, tenant_id, &rcpt_clean);
    for entry in &verified {
      if entry.hop >= self.max_internal_forward_hops
        || ct_eq(entry.rcpt_tag.as_bytes(), expected_tag.as_bytes())
        || (rule_id != 0 && entry.rule_id == rule_id)
      {
        return false;
      }
    }
    true
  }

  /// Verifies all loop guards for one inbound `ACTION_FORWARD` target and
  /// advances the per-core `S3Fifo` counter, returning the next `X-AnyDB-Loop` hop.
  pub fn check_and_record_forward(&mut self, req: &ForwardLoopCheckReq<'_>) -> Result<usize> {
    let rcpt_norm = req.recipient_norm.trim().to_ascii_lowercase();
    let target_norm = req.target_norm.trim().to_ascii_lowercase();

    // Layer 1A: RFC 9228 `Delivered-To` (applies ONLY to `ACTION_FORWARD`).
    let delivered_set = parse_delivered_to_set(req.raw_eml);
    if delivered_set_contains(&delivered_set, &rcpt_norm)
      || delivered_set_contains(&delivered_set, &target_norm)
    {
      return Err(Error::LoopDepthExceeded);
    }

    // Layer 1B: Anti-spoofing HMAC `X-AnyDB-Loop`.
    let verified = parse_verified_loop_headers(req.raw_eml, &self.secret);
    let expected_tag = rcpt_hmac_tag(&self.secret, req.tenant_id, &rcpt_norm);
    let mut max_hop = 0_usize;
    for entry in &verified {
      max_hop = max_hop.max(entry.hop);
      if entry.hop >= self.max_internal_forward_hops
        || ct_eq(entry.rcpt_tag.as_bytes(), expected_tag.as_bytes())
        || (req.rule_id != 0 && entry.rule_id == req.rule_id)
      {
        return Err(Error::LoopDepthExceeded);
      }
    }

    // Layer 3: Bounded per-core `S3Fifo` short-term duplicate breaker (for stripped headers).
    let msg_fp = extract_dedup_msg_fingerprint(req.raw_eml);
    let dedup_key = build_dedup_key(req.tenant_id, &rcpt_norm, &target_norm, &msg_fp);
    let next_entry = match self.dedup_cache.peek(&dedup_key).copied() {
      Some(prev) if req.now_ms.saturating_sub(prev.window_start_ms) <= self.dedup_ttl_ms => {
        if prev.count >= LOOP_DEDUP_MAX_FORWARDS_IN_WINDOW {
          return Err(Error::LoopDepthExceeded);
        }
        DedupEntry {
          count: prev.count.saturating_add(1),
          window_start_ms: prev.window_start_ms,
        }
      }
      _ => DedupEntry {
        count: 1,
        window_start_ms: req.now_ms,
      },
    };
    let _ = self.dedup_cache.insert(dedup_key, next_entry, 1);

    Ok(max_hop.saturating_add(1))
  }
}
