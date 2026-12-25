//! Configuration, staged timeout, and outcome types for [`crate::SmtpClient`].

use core::time::Duration;
use std::net::{IpAddr, SocketAddr};

/// Default outbound SMTP destination port.
pub const DEFAULT_SMTP_PORT: u16 = 25;
/// Default TCP connect deadline for outbound delivery attempts.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default initial `220` greeting banner read timeout.
pub const DEFAULT_BANNER_TIMEOUT: Duration = Duration::from_secs(30);
/// Default `EHLO` / `HELO` command and reply timeout.
pub const DEFAULT_EHLO_TIMEOUT: Duration = Duration::from_secs(30);
/// Default `STARTTLS` command and TLS handshake timeout.
pub const DEFAULT_STARTTLS_TIMEOUT: Duration = Duration::from_secs(30);
/// Default per-command (`MAIL`, `RCPT`, `DATA`, `QUIT`) and body chunk timeout.
pub const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
/// Default `DATA` final dot terminator (`.\r\n`) write and reply timeout.
pub const DEFAULT_DATA_DOT_TIMEOUT: Duration = Duration::from_secs(120);
/// Default `RSET` timeout when reusing a pooled connection.
pub const DEFAULT_RSET_TIMEOUT: Duration = Duration::from_secs(10);
/// Default idle lifetime before an unused pooled connection is evicted.
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Default maximum idle connections kept in the per-core connection pool.
pub const DEFAULT_MAX_POOL_CONN: usize = 64;
/// Default maximum deliveries attempted over a single pooled connection.
pub const DEFAULT_MAX_DELIVERIES_PER_CONN: u16 = 20;
/// Default negative-cache TTL after an opportunistic TLS handshake failure.
pub const DEFAULT_TLS_NEG_TTL: Duration = Duration::from_secs(300);

/// Protocol stage at which an outbound temporary failure occurred.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FailStage {
  /// DNS `MX`, `AAAA`, `A`, or `TLSA` resolution failed.
  Dns,
  /// Outbound TCP dial or source bind failed or timed out.
  Connect,
  /// Remote `220` greeting banner failed or returned a transient 4xx code.
  Banner,
  /// `EHLO` / `HELO` negotiation failed or returned a transient 4xx code.
  Ehlo,
  /// `STARTTLS` command, TLS handshake, or post-TLS `EHLO` failed.
  StartTls,
  /// `MAIL FROM` command failed or returned a transient 4xx code.
  MailFrom,
  /// `RCPT TO` command failed or deferred all recipients with 4xx.
  RcptTo,
  /// `DATA` initiation (`354`) or body streaming failed before terminator.
  Data,
  /// `DATA` final `.\r\n` terminator or reply failed (outcome uncertain; do not failover).
  DataDot,
  /// `RSET` failed on pooled connection reuse.
  Rset,
  /// Unclassified or local delivery outcome failure.
  #[default]
  Other,
}

/// Terminal delivery result for one recipient.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendOutcome {
  /// Message was accepted with a 2xx response.
  Delivered {
    /// Target MX host that accepted the message.
    mx_host: String,
    /// Local source IP bound or selected by the OS, when known.
    src_ip: Option<IpAddr>,
    /// Final SMTP 2xx status code.
    code: u16,
    /// Sanitized SMTP status text.
    msg: String,
  },
  /// Delivery encountered a transient 4xx or transport failure and should retry later.
  TempFail {
    /// Target MX host or recipient domain at failure.
    mx_host: String,
    /// Local source IP bound or selected by the OS, when known.
    src_ip: Option<IpAddr>,
    /// Transient 4xx status code (defaults to `451` on transport/timeout errors).
    code: u16,
    /// Diagnostic failure text.
    msg: String,
    /// Protocol stage where the transient failure occurred.
    stage: FailStage,
  },
  /// Recipient or message was permanently rejected with a 5xx response.
  PermFail {
    /// Target MX host or recipient domain at rejection.
    mx_host: String,
    /// Local source IP bound or selected by the OS, when known.
    src_ip: Option<IpAddr>,
    /// Permanent SMTP 5xx status code.
    code: u16,
    /// Sanitized SMTP rejection text.
    msg: String,
  },
}

impl SendOutcome {
  /// Constructs a [`SendOutcome::TempFail`] for callers outside `hio_smtp`.
  #[must_use]
  pub fn temp_fail(
    mx_host: impl Into<String>,
    src_ip: Option<IpAddr>,
    code: u16,
    msg: impl Into<String>,
    stage: FailStage,
  ) -> Self {
    Self::TempFail {
      mx_host: mx_host.into(),
      src_ip,
      code,
      msg: msg.into(),
      stage,
    }
  }

  /// Returns the failure stage when this outcome is [`SendOutcome::TempFail`].
  #[must_use]
  pub const fn fail_stage(&self) -> Option<FailStage> {
    match self {
      Self::TempFail { stage, .. } => Some(*stage),
      _ => None,
    }
  }

  /// Returns `true` when failure occurred after sending `DATA` terminator (`.\r\n`).
  #[must_use]
  pub const fn is_ambiguous_data_dot(&self) -> bool {
    matches!(
      self,
      Self::TempFail {
        stage: FailStage::DataDot,
        ..
      }
    )
  }
}

/// Delivery outcome paired with its recipient email address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RcptSendResult {
  /// Recipient envelope address.
  pub rcpt: String,
  /// Terminal delivery outcome.
  pub outcome: SendOutcome,
}

/// Per-stage protocol and transport timeouts for [`crate::SmtpClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SmtpClientTimeouts {
  /// TCP connect timeout per MX address attempt.
  pub connect: Duration,
  /// Initial `220` greeting banner read timeout.
  pub banner: Duration,
  /// `EHLO` / `HELO` command and reply timeout.
  pub ehlo: Duration,
  /// `STARTTLS` command and TLS handshake timeout.
  pub starttls: Duration,
  /// `MAIL FROM`, `RCPT TO`, `DATA` initiation, body chunk, and `QUIT` timeout.
  pub command: Duration,
  /// Final `.\r\n` terminator write and acceptance reply timeout.
  pub data_dot: Duration,
  /// `RSET` command timeout when reusing a pooled connection.
  pub rset: Duration,
  /// Idle lifetime before an unused pooled connection is evicted.
  pub idle: Duration,
}

impl Default for SmtpClientTimeouts {
  fn default() -> Self {
    Self {
      connect: DEFAULT_CONNECT_TIMEOUT,
      banner: DEFAULT_BANNER_TIMEOUT,
      ehlo: DEFAULT_EHLO_TIMEOUT,
      starttls: DEFAULT_STARTTLS_TIMEOUT,
      command: DEFAULT_COMMAND_TIMEOUT,
      data_dot: DEFAULT_DATA_DOT_TIMEOUT,
      rset: DEFAULT_RSET_TIMEOUT,
      idle: DEFAULT_IDLE_TIMEOUT,
    }
  }
}

/// Configuration for [`crate::SmtpClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SmtpClientCfg {
  /// DNS resolver queried for `MX`, `AAAA`, `A`, and `TLSA` records.
  pub dns_server: SocketAddr,
  /// Per-stage protocol and transport timeouts.
  pub timeouts: SmtpClientTimeouts,
  /// Reject delivery if the peer does not support or fails `STARTTLS`.
  pub require_tls: bool,
  /// Attempt IPv6 addresses before IPv4 when both resolve.
  pub prefer_v6: bool,
  /// Destination SMTP port (defaults to `25`).
  pub default_port: u16,
  /// Maximum idle connections kept in the per-core pool (`0` disables pooling).
  pub max_pool_conn: usize,
  /// Maximum deliveries executed over one pooled connection (`<= 1` disables reuse).
  pub max_deliveries_per_conn: u16,
  /// Negative-cache TTL after opportunistic TLS handshake failure (`Duration::ZERO` disables).
  pub tls_neg_ttl: Duration,
  /// Reconnect once in plaintext after an opportunistic TLS handshake failure.
  pub opportunistic_tls_reconnect: bool,
}

impl SmtpClientCfg {
  /// Creates default client configuration querying `dns_server`.
  pub fn new(dns_server: SocketAddr) -> Self {
    Self {
      dns_server,
      timeouts: SmtpClientTimeouts::default(),
      require_tls: false,
      prefer_v6: true,
      default_port: DEFAULT_SMTP_PORT,
      max_pool_conn: DEFAULT_MAX_POOL_CONN,
      max_deliveries_per_conn: DEFAULT_MAX_DELIVERIES_PER_CONN,
      tls_neg_ttl: DEFAULT_TLS_NEG_TTL,
      opportunistic_tls_reconnect: true,
    }
  }
}

/// Explicit destination endpoint passed to [`crate::SmtpClient::send_direct`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectTarget<'a> {
  /// Target socket address to dial directly.
  pub addr: SocketAddr,
  /// Hostname used for TLS SNI verification and reporting.
  pub server_name: &'a str,
}

impl<'a> DirectTarget<'a> {
  /// Creates a direct delivery target.
  #[inline]
  pub const fn new(addr: SocketAddr, server_name: &'a str) -> Self {
    Self { addr, server_name }
  }
}
