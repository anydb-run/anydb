//! SMTP server configuration defaults and [`smtp_codec`] protocol re-exports.

use core::time::Duration;

#[cfg(feature = "send")]
pub use smtp_codec::{EhloCaps, decode_auth_plain};
pub(crate) use smtp_codec::{
  MailParamErr, format_reply_line, has_rcpt_params, normalize_deliver_err_code,
  parse_cmd_line_with_limit, parse_mail_params,
};
#[cfg(feature = "send")]
pub(crate) use smtp_codec::{decode_b64_raw, is_valid_mailbox, parse_ehlo_caps};
pub use smtp_codec::{
  extract_size_param, parse_cmd_line, parse_envelope_addr, parse_reply_code, sanitize_reply_msg,
  split_email_domain,
};
#[cfg(any(feature = "recv", feature = "send"))]
pub(crate) use smtp_codec::{normalize_perm_code, normalize_temp_code};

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
