//! Zero-regex SMTP command, envelope, authentication, and reply codecs.

use core::time::Duration;

#[cfg(feature = "send")]
use base64::{Engine as _, engine::general_purpose::STANDARD};

/// Default maximum accepted message size (25 MiB).
pub const DEFAULT_MAX_MSG_BYTE: usize = 25 * 1024 * 1024;
/// Default maximum recipient count per envelope.
pub const DEFAULT_MAX_RCPT_CNT: usize = 100;
/// Default per-operation I/O timeout.
pub const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);
/// RFC 5321 maximum command line length including CRLF headroom.
pub(crate) const MAX_CMD_LINE_BYTE: usize = 4096;
/// RFC 5321 maximum reply line length.
#[cfg(feature = "send")]
pub(crate) const MAX_REPLY_LINE_BYTE: usize = 8192;
/// Maximum email address length accepted inside angle brackets.
const MAX_ADDR_BYTE: usize = 320;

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
/// Trailing `\r` and `\n` bytes are stripped before parsing. Returns `None` for
/// empty or whitespace-only lines.
pub fn parse_cmd_line(line: &str) -> Option<(String, &str)> {
  let trimmed = line.trim_end_matches(['\r', '\n']);
  if trimmed.is_empty() {
    return None;
  }
  let mut split_at = None;
  for (idx, b) in trimmed.bytes().enumerate() {
    if b == b' ' || b == b'\t' {
      split_at = Some(idx);
      break;
    }
  }
  match split_at {
    Some(idx) => {
      let verb = trimmed[..idx].trim_start();
      if verb.is_empty() {
        return None;
      }
      let arg = trimmed[idx..].trim();
      Some((verb.to_ascii_uppercase(), arg))
    }
    None => {
      let verb = trimmed.trim();
      if verb.is_empty() {
        None
      } else {
        Some((verb.to_ascii_uppercase(), ""))
      }
    }
  }
}

/// Parses an RFC 5321 envelope address from `MAIL FROM:<...>` or `RCPT TO:<...>`.
///
/// `keyword` must be `"FROM"` or `"TO"` (matched case-insensitively). When
/// `allow_empty` is `true`, the null reverse-path `<>` parses to `Some("")`.
pub fn parse_envelope_addr(arg: &str, keyword: &str, allow_empty: bool) -> Option<String> {
  let trimmed = arg.trim();
  let kw_len = keyword.len();
  if trimmed.len() <= kw_len || !trimmed[..kw_len].eq_ignore_ascii_case(keyword) {
    return None;
  }
  let after_kw = trimmed[kw_len..].trim_start();
  let after_colon = after_kw.strip_prefix(':')?.trim_start();
  let inner = after_colon.strip_prefix('<')?;
  let close = inner.find('>')?;
  let addr = &inner[..close];

  if addr.is_empty() {
    return allow_empty.then(String::new);
  }
  if addr.len() > MAX_ADDR_BYTE || !is_valid_addr(addr) {
    return None;
  }
  Some(addr.to_owned())
}

/// Extracts an optional ESMTP `SIZE=<bytes>` parameter from a `MAIL FROM` argument.
pub fn extract_size_param(arg: &str) -> Option<usize> {
  let close = arg.find('>')?;
  let tail = arg[close + 1..].trim();
  for token in tail.split_ascii_whitespace() {
    if token.len() > 5 && token[..5].eq_ignore_ascii_case("SIZE=") {
      return token[5..].parse::<usize>().ok();
    }
  }
  None
}

/// Validates basic single-pass RFC 5321 mailbox syntax without regular expressions.
fn is_valid_addr(addr: &str) -> bool {
  let mut at_pos = None;
  for (idx, b) in addr.bytes().enumerate() {
    if b <= 0x20 || b == 0x7f || b == b'<' || b == b'>' {
      return false;
    }
    if b == b'@' {
      if at_pos.is_some() {
        return false;
      }
      at_pos = Some(idx);
    }
  }
  let Some(at) = at_pos else {
    return false;
  };
  let local = &addr[..at];
  let domain = &addr[at + 1..];
  !local.is_empty()
    && !domain.is_empty()
    && !domain.starts_with('.')
    && !domain.ends_with('.')
    && !domain.contains("..")
}

/// Extracts the domain portion of an email address, if present.
pub fn split_email_domain(addr: &str) -> Option<&str> {
  let (_local, domain) = addr.rsplit_once('@')?;
  (!domain.is_empty()).then_some(domain)
}

/// Decodes an RFC 4616 `AUTH PLAIN` payload (`base64(authzid\0authcid\0passwd)`).
#[cfg(feature = "send")]
pub fn decode_auth_plain(encoded: &str) -> Option<(String, Vec<u8>)> {
  let decoded = decode_b64_raw(encoded)?;
  let mut iter = decoded.splitn(3, |&b| b == 0);
  let _authzid = iter.next()?;
  let authcid = iter.next()?;
  let passwd = iter.next()?;
  if authcid.is_empty() {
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
  cap_li.push("PIPELINING".to_owned());
  cap_li.push(format!("SIZE {}", cfg.max_msg_byte));
  cap_li.push("8BITMIME".to_owned());
  cap_li.push("SMTPUTF8".to_owned());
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

/// Returns whether an `EHLO` multi-line reply advertises `STARTTLS`.
#[cfg(feature = "send")]
pub fn ehlo_has_starttls(reply_text: &str) -> bool {
  reply_text
    .lines()
    .any(|line| line.trim().eq_ignore_ascii_case("STARTTLS"))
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
#[cfg(feature = "recv")]
pub(crate) const fn normalize_temp_code(code: u16) -> u16 {
  if code >= 400 && code < 500 { code } else { 450 }
}

/// Normalizes a callback-supplied 5xx status code into the valid permanent range.
#[cfg(feature = "recv")]
pub(crate) const fn normalize_perm_code(code: u16) -> u16 {
  if code >= 500 && code < 600 { code } else { 550 }
}
