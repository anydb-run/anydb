//! Zero-regex SMTP command, envelope, authentication, and reply codecs.

use core::{
  net::{Ipv4Addr, Ipv6Addr},
  result::Result as CoreResult,
  str::FromStr,
  time::Duration,
};

#[cfg(feature = "send")]
use base64::{Engine as _, engine::general_purpose::STANDARD};

/// Default maximum accepted message size (25 MiB).
pub const DEFAULT_MAX_MSG_BYTE: usize = 25 * 1024 * 1024;
/// Default maximum recipient count per envelope.
pub const DEFAULT_MAX_RCPT_CNT: usize = 100;
/// Default per-operation I/O timeout.
pub const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);
/// Default maximum concurrent sessions accepted per core.
pub const DEFAULT_MAX_CONN: usize = 1024;
/// Default maximum concurrent sessions accepted from a single peer IP per core.
pub const DEFAULT_MAX_CONN_PER_IP: usize = 64;
/// Default maximum lifetime of a single SMTP session (mitigates Slowloris).
pub const DEFAULT_SESSION_TIMEOUT: Duration = Duration::from_secs(300);
/// Default maximum wire bytes accepted across a single SMTP session.
pub const DEFAULT_SESSION_MAX_BYTE: usize = 32 * 1024 * 1024;
/// Default maximum consecutive error/unrecognized commands before `421` disconnect.
pub const DEFAULT_MAX_BAD_CMD: u32 = 10;
/// Default maximum failed `AUTH` attempts within a single submission session.
pub const DEFAULT_MAX_AUTH_FAIL: u32 = 5;
/// Default per-failure delay applied before replying to failed `AUTH` attempts.
pub const DEFAULT_AUTH_FAIL_DELAY: Duration = Duration::from_millis(200);
/// RFC 5321 maximum command line length including CRLF headroom.
pub(crate) const MAX_CMD_LINE_BYTE: usize = 4096;
/// RFC 5321 maximum reply line length.
#[cfg(feature = "send")]
pub(crate) const MAX_REPLY_LINE_BYTE: usize = 8192;
/// RFC 5321 §4.5.3.1.1 maximum local-part byte length.
const MAX_LOCAL_BYTE: usize = 64;
/// RFC 5321 §4.5.3.1.2 maximum domain byte length.
const MAX_DOMAIN_BYTE: usize = 255;
/// RFC 5321 §4.5.3.1.3 maximum reverse/forward-path mailbox length.
const MAX_ADDR_BYTE: usize = 254;

/// Listener role controlling TLS and authentication enforcement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerRole {
  /// Port `25` inbound MX listener (plaintext with opportunistic `STARTTLS`).
  #[cfg(feature = "recv")]
  Inbound25,
  /// Port `465` implicit-TLS authenticated submission listener.
  #[cfg(feature = "send")]
  Submit465,
  /// Port `587` submission listener requiring `STARTTLS` before advertising `AUTH`.
  #[cfg(feature = "send")]
  Submit587,
}

/// Configuration for [`crate::SmtpServer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SmtpServerCfg {
  /// Protocol role enforced by the session state machine.
  pub role: ServerRole,
  /// Hostname announced in the `220` greeting and `EHLO` banner.
  pub hostname: String,
  /// Maximum decoded message size accepted during `DATA`.
  pub max_msg_byte: usize,
  /// Maximum number of `RCPT TO` entries accepted per transaction.
  pub max_rcpt_cnt: usize,
  /// Deadline applied to individual reads and writes.
  pub io_timeout: Duration,
  /// Whether to advertise and accept `STARTTLS` when a TLS config is installed.
  pub enable_starttls: bool,
  /// Maximum concurrent sessions served per core (`0` uses `DEFAULT_MAX_CONN`).
  pub max_conn: usize,
  /// Maximum concurrent sessions per source IP (`0` uses `DEFAULT_MAX_CONN_PER_IP`).
  pub max_conn_per_ip: usize,
  /// Maximum total lifetime of a single session.
  pub session_timeout: Duration,
  /// Maximum total wire bytes read across a single session.
  pub session_max_byte: usize,
  /// Maximum consecutive command/syntax errors before closing with `421`.
  pub max_bad_cmd: u32,
  /// Maximum failed `AUTH` attempts per submission session before `455` close.
  pub max_auth_fail: u32,
  /// Delay injected on each failed `AUTH` attempt to throttle brute-force retries.
  pub auth_fail_delay: Duration,
}

impl SmtpServerCfg {
  /// Builds default configuration for `role` and `hostname`.
  pub fn new(role: ServerRole, hostname: impl Into<String>) -> Self {
    Self {
      role,
      hostname: hostname.into(),
      max_msg_byte: DEFAULT_MAX_MSG_BYTE,
      max_rcpt_cnt: DEFAULT_MAX_RCPT_CNT,
      io_timeout: DEFAULT_IO_TIMEOUT,
      enable_starttls: true,
      max_conn: DEFAULT_MAX_CONN,
      max_conn_per_ip: DEFAULT_MAX_CONN_PER_IP,
      session_timeout: DEFAULT_SESSION_TIMEOUT,
      session_max_byte: DEFAULT_SESSION_MAX_BYTE,
      max_bad_cmd: DEFAULT_MAX_BAD_CMD,
      max_auth_fail: DEFAULT_MAX_AUTH_FAIL,
      auth_fail_delay: DEFAULT_AUTH_FAIL_DELAY,
    }
  }

  /// Builds default inbound port-25 MX configuration.
  #[cfg(feature = "recv")]
  pub fn inbound(hostname: impl Into<String>) -> Self {
    Self::new(ServerRole::Inbound25, hostname)
  }

  /// Builds default port-465 implicit-TLS submission configuration.
  #[cfg(feature = "send")]
  pub fn submit_465(hostname: impl Into<String>) -> Self {
    Self {
      enable_starttls: false,
      ..Self::new(ServerRole::Submit465, hostname)
    }
  }

  /// Builds default port-587 mandatory-`STARTTLS` submission configuration.
  #[cfg(feature = "send")]
  pub fn submit_587(hostname: impl Into<String>) -> Self {
    Self::new(ServerRole::Submit587, hostname)
  }
}

/// Splits an SMTP command line into its uppercase verb and raw argument tail.
///
/// Requires strict CRLF (or an unterminated single-line test string) and rejects
/// bare `\r`, bare `\n`, or embedded line breaks to prevent command smuggling.
pub fn parse_cmd_line(line: &str) -> Option<(String, &str)> {
  let body = if let Some(stripped) = line.strip_suffix("\r\n") {
    stripped
  } else if line.ends_with('\n') || line.ends_with('\r') {
    return None;
  } else {
    line
  };
  if body.bytes().any(|b| b == b'\r' || b == b'\n') || body.is_empty() {
    return None;
  }
  let mut split_at = None;
  for (idx, b) in body.bytes().enumerate() {
    if b == b' ' || b == b'\t' {
      split_at = Some(idx);
      break;
    }
  }
  match split_at {
    Some(idx) => {
      let verb = body[..idx].trim_start();
      if verb.is_empty() {
        return None;
      }
      let arg = body[idx..].trim();
      Some((verb.to_ascii_uppercase(), arg))
    }
    None => {
      let verb = body.trim();
      if verb.is_empty() {
        None
      } else {
        Some((verb.to_ascii_uppercase(), ""))
      }
    }
  }
}

/// Finds the byte offset of the closing `>` for `<...>` while respecting quoted strings.
fn find_envelope_end(raw: &str) -> Option<(usize, usize)> {
  let open = raw.find('<')?;
  let bytes = raw.as_bytes();
  let mut idx = open + 1;
  let mut in_quotes = false;
  let mut escaped = false;
  while idx < bytes.len() {
    let b = bytes[idx];
    if escaped {
      escaped = false;
      idx += 1;
      continue;
    }
    if in_quotes {
      if b == b'\\' {
        escaped = true;
      } else if b == b'"' {
        in_quotes = false;
      }
      idx += 1;
      continue;
    }
    if b == b'"' {
      in_quotes = true;
    } else if b == b'>' {
      return Some((open, idx));
    } else if b == b'<' {
      return None;
    }
    idx += 1;
  }
  None
}

/// Parses an RFC 5321 envelope address from `MAIL FROM:<...>` or `RCPT TO:<...>`.
///
/// `keyword` must be `"FROM"` or `"TO"` (matched case-insensitively). When
/// `allow_empty` is `true`, the null reverse-path `<>` parses to `Some("")`.
/// Supports quoted local-parts, domainless `<postmaster>`, and `[IPv4]`/`[IPv6:...]` literals.
pub fn parse_envelope_addr(arg: &str, keyword: &str, allow_empty: bool) -> Option<String> {
  let trimmed = arg.trim();
  let kw_len = keyword.len();
  if trimmed.len() <= kw_len || !trimmed[..kw_len].eq_ignore_ascii_case(keyword) {
    return None;
  }
  let after_kw = trimmed[kw_len..].trim_start();
  let after_colon = after_kw.strip_prefix(':')?.trim_start();
  if !after_colon.starts_with('<') {
    return None;
  }
  let (open, close) = find_envelope_end(after_colon)?;
  if open != 0 {
    return None;
  }
  let addr = &after_colon[1..close];

  if addr.is_empty() {
    return allow_empty.then(String::new);
  }
  if addr.len() > MAX_ADDR_BYTE {
    return None;
  }
  if addr.eq_ignore_ascii_case("postmaster") && keyword.eq_ignore_ascii_case("TO") {
    return Some(addr.to_owned());
  }
  if !is_valid_addr(addr) {
    return None;
  }
  Some(addr.to_owned())
}

/// Strict `MAIL FROM` parameter validation errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MailParamErr {
  BadSyntax,
  MsgTooLarge,
  UnsupportedParam,
}

/// Parses and validates all ESMTP `MAIL FROM` parameters following `<...>`.
pub(crate) fn parse_mail_params(
  arg: &str,
  max_msg_byte: usize,
) -> CoreResult<Option<usize>, MailParamErr> {
  let Some((_open, close)) = find_envelope_end(arg) else {
    return Err(MailParamErr::BadSyntax);
  };
  let tail = arg[close + 1..].trim();
  if tail.is_empty() {
    return Ok(None);
  }
  let mut declared_size: Option<usize> = None;
  let mut seen_body = false;
  for token in tail.split_ascii_whitespace() {
    if token.len() >= 5 && token[..5].eq_ignore_ascii_case("SIZE=") {
      if declared_size.is_some() {
        return Err(MailParamErr::BadSyntax);
      }
      let digits = &token[5..];
      if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(MailParamErr::BadSyntax);
      }
      let Ok(parsed) = digits.parse::<u64>() else {
        return Err(MailParamErr::MsgTooLarge);
      };
      let Ok(size) = usize::try_from(parsed) else {
        return Err(MailParamErr::MsgTooLarge);
      };
      if size > max_msg_byte {
        return Err(MailParamErr::MsgTooLarge);
      }
      declared_size = Some(size);
    } else if token.len() >= 5 && token[..5].eq_ignore_ascii_case("BODY=") {
      if seen_body {
        return Err(MailParamErr::BadSyntax);
      }
      let body_val = &token[5..];
      if !body_val.eq_ignore_ascii_case("7BIT") && !body_val.eq_ignore_ascii_case("8BITMIME") {
        return Err(MailParamErr::BadSyntax);
      }
      seen_body = true;
    } else {
      return Err(MailParamErr::UnsupportedParam);
    }
  }
  Ok(declared_size)
}

/// Returns `true` when `RCPT TO` carries unsupported trailing parameters after `<...>`.
pub(crate) fn has_rcpt_params(arg: &str) -> bool {
  let Some((_open, close)) = find_envelope_end(arg) else {
    return false;
  };
  !arg[close + 1..].trim().is_empty()
}

/// Extracts an optional ESMTP `SIZE=<bytes>` parameter from a `MAIL FROM` argument.
pub fn extract_size_param(arg: &str) -> Option<usize> {
  let (_open, close) = find_envelope_end(arg)?;
  let tail = arg[close + 1..].trim();
  let mut found: Option<usize> = None;
  for token in tail.split_ascii_whitespace() {
    if token.len() >= 5 && token[..5].eq_ignore_ascii_case("SIZE=") {
      if found.is_some() {
        return None;
      }
      let digits = &token[5..];
      if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
      }
      found = Some(digits.parse::<usize>().ok()?);
    }
  }
  found
}

/// Validates RFC 5321 mailbox syntax (ASCII-only until IDNA/SMTPUTF8 support lands).
fn is_valid_addr(addr: &str) -> bool {
  let bytes = addr.as_bytes();
  let (local, domain) = if bytes.first() == Some(&b'"') {
    let mut idx = 1usize;
    let mut escaped = false;
    let mut at_after_quote = None;
    while idx < bytes.len() {
      let b = bytes[idx];
      if !(0x20..=0x7e).contains(&b) {
        return false;
      }
      if escaped {
        escaped = false;
        idx += 1;
        continue;
      }
      if b == b'\\' {
        escaped = true;
        idx += 1;
        continue;
      }
      if b == b'"' {
        if idx + 1 < bytes.len() && bytes[idx + 1] == b'@' {
          at_after_quote = Some(idx + 1);
          break;
        }
        return false;
      }
      idx += 1;
    }
    let Some(at) = at_after_quote else {
      return false;
    };
    (&addr[..at], &addr[at + 1..])
  } else {
    let Some((l, d)) = addr.split_once('@') else {
      return false;
    };
    if !is_valid_unquoted_local(l) {
      return false;
    }
    (l, d)
  };

  if local.is_empty()
    || local.len() > MAX_LOCAL_BYTE
    || domain.is_empty()
    || domain.len() > MAX_DOMAIN_BYTE
  {
    return false;
  }
  is_valid_domain_or_literal(domain)
}

fn is_valid_unquoted_local(local: &str) -> bool {
  if local.is_empty() || local.starts_with('.') || local.ends_with('.') || local.contains("..") {
    return false;
  }
  local.bytes().all(|b| {
    b.is_ascii_alphanumeric()
      || matches!(
        b,
        b'!'
          | b'#'
          | b'$'
          | b'%'
          | b'&'
          | b'\''
          | b'*'
          | b'+'
          | b'-'
          | b'/'
          | b'='
          | b'?'
          | b'^'
          | b'_'
          | b'`'
          | b'{'
          | b'|'
          | b'}'
          | b'~'
          | b'.'
      )
  })
}

fn is_valid_domain_or_literal(domain: &str) -> bool {
  if let Some(inner) = domain.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
    if inner.len() > 5 && inner[..5].eq_ignore_ascii_case("IPv6:") {
      return Ipv6Addr::from_str(&inner[5..]).is_ok();
    }
    return Ipv4Addr::from_str(inner).is_ok();
  }
  if domain.starts_with('.') || domain.ends_with('.') || domain.contains("..") {
    return false;
  }
  let mut label_cnt = 0usize;
  for label in domain.split('.') {
    if label.is_empty() || label.len() > 63 || label.starts_with('-') || label.ends_with('-') {
      return false;
    }
    if !label
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
      return false;
    }
    label_cnt += 1;
  }
  label_cnt >= 1
}

/// Extracts the domain portion of an email address, if present.
pub fn split_email_domain(addr: &str) -> Option<&str> {
  let (_local, domain) = addr.rsplit_once('@')?;
  (!domain.is_empty()).then_some(domain)
}

/// Decodes an RFC 4616 `AUTH PLAIN` payload (`base64(authzid\0authcid\0passwd)`).
///
/// Proxy login (`authzid` non-empty and different from `authcid`) is rejected.
#[cfg(feature = "send")]
pub fn decode_auth_plain(encoded: &str) -> Option<(String, Vec<u8>)> {
  let decoded = decode_b64_raw(encoded)?;
  let mut iter = decoded.splitn(3, |&b| b == 0);
  let authzid = iter.next()?;
  let authcid = iter.next()?;
  let passwd = iter.next()?;
  if authcid.is_empty() || (!authzid.is_empty() && authzid != authcid) {
    return None;
  }
  let user = str::from_utf8(authcid).ok()?.to_owned();
  Some((user, passwd.to_vec()))
}

/// Decodes a standard base64 token with surrounding ASCII whitespace stripped.
#[cfg(feature = "send")]
pub fn decode_b64_raw(encoded: &str) -> Option<Vec<u8>> {
  let trimmed = encoded.trim();
  if trimmed.is_empty() {
    return None;
  }
  STANDARD.decode(trimmed).ok()
}

/// Parses one SMTP reply line into `(code, has_more, text)`.
///
/// Continuation lines (`250-...`) return `has_more = true`; final lines
/// (`250 ...` or `250`) return `has_more = false`.
pub fn parse_reply_code(line: &str) -> Option<(u16, bool, &str)> {
  let trimmed = line.trim_end_matches(['\r', '\n']);
  let byte_li = trimmed.as_bytes();
  if byte_li.len() < 3 {
    return None;
  }
  if !byte_li[0].is_ascii_digit() || !byte_li[1].is_ascii_digit() || !byte_li[2].is_ascii_digit() {
    return None;
  }
  let code = u16::from(byte_li[0] - b'0') * 100
    + u16::from(byte_li[1] - b'0') * 10
    + u16::from(byte_li[2] - b'0');
  if byte_li.len() == 3 {
    return Some((code, false, ""));
  }
  match byte_li[3] {
    b'-' => Some((code, true, &trimmed[4..])),
    b' ' => Some((code, false, &trimmed[4..])),
    _ => None,
  }
}

/// Removes CR/LF control characters from dynamic reply text to prevent injection.
pub fn sanitize_reply_msg(msg: &str) -> String {
  let mut out = String::with_capacity(msg.len());
  for ch in msg.chars() {
    if ch == '\r' || ch == '\n' {
      out.push(' ');
    } else if !ch.is_control() {
      out.push(ch);
    }
  }
  out
}

/// Returns whether `STARTTLS` may be offered and accepted in the current state.
pub fn is_starttls_allowed(cfg: &SmtpServerCfg, tls_active: bool, has_tls_cfg: bool) -> bool {
  if !cfg.enable_starttls || tls_active || !has_tls_cfg {
    return false;
  }
  match cfg.role {
    #[cfg(feature = "recv")]
    ServerRole::Inbound25 => true,
    #[cfg(feature = "send")]
    ServerRole::Submit465 => false,
    #[cfg(feature = "send")]
    ServerRole::Submit587 => true,
  }
}

/// Returns whether `AUTH` may be advertised and accepted in the current state.
pub fn is_auth_allowed(role: ServerRole, tls_active: bool) -> bool {
  let _ = tls_active;
  match role {
    #[cfg(feature = "recv")]
    ServerRole::Inbound25 => false,
    #[cfg(feature = "send")]
    ServerRole::Submit465 => tls_active,
    #[cfg(feature = "send")]
    ServerRole::Submit587 => tls_active,
  }
}

/// Formats a multi-line `EHLO` capability reply matching the active role and TLS state.
pub fn format_ehlo_reply(cfg: &SmtpServerCfg, tls_active: bool, has_tls_cfg: bool) -> Vec<u8> {
  let mut cap_li: Vec<String> = Vec::with_capacity(6);
  cap_li.push("ENHANCEDSTATUSCODES".to_owned());
  cap_li.push("PIPELINING".to_owned());
  cap_li.push(format!("SIZE {}", cfg.max_msg_byte));
  cap_li.push("8BITMIME".to_owned());
  if is_starttls_allowed(cfg, tls_active, has_tls_cfg) {
    cap_li.push("STARTTLS".to_owned());
  }
  if is_auth_allowed(cfg.role, tls_active) {
    cap_li.push("AUTH PLAIN LOGIN".to_owned());
  }

  let host = sanitize_reply_msg(&cfg.hostname);
  let mut out = format!("250-{host}\r\n");
  let last_idx = cap_li.len() - 1;
  for (idx, cap) in cap_li.iter().enumerate() {
    let sep = if idx == last_idx { ' ' } else { '-' };
    out.push_str(&format!("250{sep}{cap}\r\n"));
  }
  out.into_bytes()
}

/// Capabilities parsed from a remote server's `EHLO` response.
#[cfg(feature = "send")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EhloCaps {
  /// Remote server advertised `STARTTLS`.
  pub starttls: bool,
  /// Remote server advertised `SIZE` (`Some(0)` if unparameterized, `Some(n)` if bounded).
  pub size_limit: Option<usize>,
  /// Remote server advertised `8BITMIME`.
  pub eight_bit_mime: bool,
}

/// Parses ESMTP capabilities from the joined lines of an `EHLO` reply body.
#[cfg(feature = "send")]
pub(crate) fn parse_ehlo_caps(reply_text: &str) -> EhloCaps {
  let mut caps = EhloCaps::default();
  for line in reply_text.lines().skip(1) {
    let trimmed = line.trim();
    if trimmed.eq_ignore_ascii_case("STARTTLS") {
      caps.starttls = true;
    } else if trimmed.eq_ignore_ascii_case("8BITMIME") {
      caps.eight_bit_mime = true;
    } else if trimmed.eq_ignore_ascii_case("SIZE") {
      caps.size_limit = Some(0);
    } else if trimmed.len() > 5
      && trimmed[..5].eq_ignore_ascii_case("SIZE ")
      && let Ok(limit) = trimmed[5..].trim().parse::<usize>()
    {
      caps.size_limit = Some(limit);
    }
  }
  caps
}

/// Returns whether an `EHLO` multi-line reply advertises `STARTTLS`.
#[cfg(feature = "send")]
pub fn ehlo_has_starttls(reply_text: &str) -> bool {
  parse_ehlo_caps(reply_text).starttls
}

/// Formats a single-line SMTP reply terminated by CRLF.
pub(crate) fn format_reply_line(code: u16, msg: &str) -> Vec<u8> {
  let clean = sanitize_reply_msg(msg);
  if clean.is_empty() {
    format!("{code}\r\n").into_bytes()
  } else {
    format!("{code} {clean}\r\n").into_bytes()
  }
}

/// Normalizes a callback-supplied 4xx status code into the valid temporary range.
#[cfg(any(feature = "recv", feature = "send"))]
pub(crate) const fn normalize_temp_code(code: u16) -> u16 {
  if code >= 400 && code < 500 { code } else { 450 }
}

/// Normalizes a callback-supplied 5xx status code into the valid permanent range.
#[cfg(any(feature = "recv", feature = "send"))]
pub(crate) const fn normalize_perm_code(code: u16) -> u16 {
  if code >= 500 && code < 600 { code } else { 550 }
}

/// Normalizes an SPI delivery failure status code into `[400, 600)`.
pub(crate) const fn normalize_deliver_err_code(code: u16) -> u16 {
  if code >= 400 && code < 600 { code } else { 451 }
}
