//! Per-core `!Send` RPITIT service-provider interfaces for `hio_smtp`.

#[cfg(feature = "send")]
use core::net::IpAddr;
use core::{
  fmt::{self, Display},
  future::{Future, ready},
  result::Result as CoreResult,
};
use std::net::SocketAddr;

use hio_cert_trait::CertLoader;
#[cfg(feature = "send")]
use hio_conn::SourceIpPickerSpi;
#[cfg(feature = "send")]
use mail_auth_core::DkimKey;

use crate::proto::sanitize_reply_msg;

/// Per-core certificate loader contract reusing [`hio_cert_trait::CertLoader`].
pub trait SmtpCertSpi: CertLoader {}

impl<T: CertLoader> SmtpCertSpi for T {}

/// Per-core authentication hook for submission roles (`465` and `587`).
#[cfg(feature = "send")]
pub trait SmtpAuthSpi {
  /// Authenticated identity value threaded into [`SubmitMeta`].
  type Principal;
  /// Backend failure type formatted into a temporary `454` response.
  type Err: Display;

  /// Verifies a username and raw password bytes for `host`.
  ///
  /// Returning `Ok(None)` rejects the credentials with `535`.
  fn verify(
    &self,
    host: &str,
    user: &str,
    pass: &[u8],
  ) -> impl Future<Output = CoreResult<Option<Self::Principal>, Self::Err>>;
}

/// Verdict returned by [`SmtpRouteSpi::check_mail_from`] or [`SmtpDeliverSpi::check_submit_sender`].
#[cfg(any(feature = "recv", feature = "send"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnvelopeVerdict {
  /// Accept the envelope sender.
  Accept,
  /// Temporarily defer the command with a 4xx status code and message.
  TempFail { code: u16, msg: String },
  /// Permanently reject the command with a 5xx status code and message.
  PermFail { code: u16, msg: String },
}

/// Decision returned by [`SmtpRouteSpi::check_rcpt_to`].
#[cfg(feature = "recv")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteDecision<Ctx> {
  /// Accept the recipient and retain its routing context for delivery.
  Accept(Ctx),
  /// Temporarily defer the recipient with a 4xx status code and message.
  TempFail { code: u16, msg: String },
  /// Permanently reject the recipient with a 5xx status code and message.
  PermFail { code: u16, msg: String },
}

/// Per-core inbound MX policy hook invoked during `MAIL FROM` and `RCPT TO`.
#[cfg(feature = "recv")]
pub trait SmtpRouteSpi {
  /// Per-recipient routing context passed into [`InboundMeta`].
  type RouteCtx;
  /// Policy backend failure type formatted into a temporary `451` response.
  type Err: Display;

  /// Evaluates the `MAIL FROM` envelope sender before accepting it.
  fn check_mail_from(
    &self,
    peer: SocketAddr,
    ehlo: &str,
    sender: &str,
  ) -> impl Future<Output = CoreResult<EnvelopeVerdict, Self::Err>>;

  /// Evaluates one `RCPT TO` recipient and produces routing context on accept.
  fn check_rcpt_to(
    &self,
    peer: SocketAddr,
    ehlo: &str,
    sender: &str,
    rcpt: &str,
  ) -> impl Future<Output = CoreResult<RouteDecision<Self::RouteCtx>, Self::Err>>;
}

/// Envelope metadata supplied to [`SmtpDeliverSpi::begin_inbound`].
#[cfg(feature = "recv")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundMeta<Ctx> {
  /// Client peer socket address.
  pub peer: SocketAddr,
  /// Client `EHLO`/`HELO` domain greeting.
  pub ehlo: String,
  /// Envelope sender address (empty string for null bounce path `<>`).
  pub sender: String,
  /// Accepted recipients paired with their routing contexts.
  pub rcpt_li: Vec<(String, Ctx)>,
  /// Whether TLS was active when `DATA` began.
  pub tls_used: bool,
}

/// Envelope metadata supplied to [`SmtpDeliverSpi::begin_submit`].
#[cfg(feature = "send")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitMeta<P> {
  /// Client peer socket address.
  pub peer: SocketAddr,
  /// Client `EHLO`/`HELO` domain greeting.
  pub ehlo: String,
  /// Authenticated principal produced by [`SmtpAuthSpi::verify`].
  pub principal: P,
  /// Envelope sender address.
  pub sender: String,
  /// Accepted recipient addresses.
  pub rcpt_li: Vec<String>,
  /// Whether TLS was active when `DATA` began.
  pub tls_used: bool,
}

/// Queue acknowledgement returned by [`SmtpDeliverSpi::commit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliverReply {
  /// Server-assigned queue identifier echoed in the `250` reply.
  pub queue_id: String,
  /// Optional human-readable status text appended after the queue identifier.
  pub msg: String,
}

impl DeliverReply {
  /// Creates a reply carrying `queue_id` and an empty trailing message.
  #[inline]
  pub fn queued(queue_id: impl Into<String>) -> Self {
    Self {
      queue_id: queue_id.into(),
      msg: String::new(),
    }
  }
}

/// Structured RFC 3463 enhanced status code (`class.subject.detail`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnhancedCode {
  /// Class digit (`2`, `4`, or `5`).
  pub class: u8,
  /// Subject sub-code (`0..=999`).
  pub subject: u16,
  /// Detail sub-code (`0..=999`).
  pub detail: u16,
}

impl EnhancedCode {
  /// Policy or authorization failure (`5.7.1`).
  pub const POLICY_DENIED: Self = Self::new(5, 7, 1);
  /// Routing loop or hop limit exceeded (`5.4.6`).
  pub const LOOP_DEPTH: Self = Self::new(5, 4, 6);
  /// Invalid or suppressed recipient (`5.1.1`).
  pub const RECIPIENT_INVALID: Self = Self::new(5, 1, 1);
  /// Message exceeds size limit (`5.3.4`).
  pub const MESSAGE_TOO_LARGE: Self = Self::new(5, 3, 4);
  /// Temporary quota exceeded (`4.2.2`).
  pub const QUOTA_TEMP: Self = Self::new(4, 2, 2);
  /// Transient security/policy check failure (`4.7.1`).
  pub const TEMP_AUTH: Self = Self::new(4, 7, 1);
  /// Generic temporary system/storage failure (`4.3.0`).
  pub const TEMP_INTERNAL: Self = Self::new(4, 3, 0);

  /// Constructs a structured RFC 3463 enhanced status code.
  #[inline]
  #[must_use]
  pub const fn new(class: u8, subject: u16, detail: u16) -> Self {
    Self {
      class,
      subject,
      detail,
    }
  }
}

impl Display for EnhancedCode {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}.{}.{}", self.class, self.subject, self.detail)
  }
}

/// Strongly-typed SMTP delivery error classification replacing error-text substring sniffing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SmtpErrClass {
  /// Routing loop or hop depth exceeded (`550 5.4.6`).
  LoopDepth,
  /// Policy, DMARC, permission, or sender authorization failure (`550 5.7.1`).
  PolicyDenied,
  /// Suppressed or unknown recipient (`550 5.1.1`).
  RecipientInvalid,
  /// Message size or buffer limit exceeded (`552 5.3.4`).
  MessageTooLarge,
  /// Transient quota limit (`452 4.2.2`).
  QuotaTemp,
  /// Permanent quota/account restriction (`550 5.7.1`).
  QuotaPerm,
  /// Transient authentication/DNS/policy error (`451 4.7.1`).
  TempAuth,
  /// Generic transient storage/internal failure (`451 4.3.0`).
  TempInternal,
  /// Explicit custom SMTP code, RFC 3463 enhanced status code, and optional reason override.
  Custom {
    /// SMTP 3-digit reply code (`400..600`).
    code: u16,
    /// Structured RFC 3463 enhanced status code.
    enhanced: EnhancedCode,
    /// Optional reason text; `None` falls back to `err.to_string()`.
    detail: Option<String>,
  },
}

/// Per-core streaming message sink invoked during SMTP `DATA`.
pub trait SmtpDeliverSpi {
  /// Active streaming transaction handle.
  type Tx;
  /// Storage or queue failure type formatted into a temporary `451` response.
  type Err: Display;
  /// Routing context carried by inbound recipients.
  #[cfg(feature = "recv")]
  type RouteCtx;
  /// Authenticated principal carried by submission sessions.
  #[cfg(feature = "send")]
  type Principal;

  /// Begins an inbound MX delivery transaction (port `25`).
  #[cfg(feature = "recv")]
  fn begin_inbound(
    &self,
    meta: &InboundMeta<Self::RouteCtx>,
  ) -> impl Future<Output = CoreResult<Self::Tx, Self::Err>>;

  /// Begins an authenticated submission transaction (ports `465`/`587`).
  #[cfg(feature = "send")]
  fn begin_submit(
    &self,
    meta: &SubmitMeta<Self::Principal>,
  ) -> impl Future<Output = CoreResult<Self::Tx, Self::Err>>;

  /// Evaluates submission `MAIL FROM` sender ownership/policy before accepting `RCPT TO`/`DATA`.
  #[cfg(feature = "send")]
  fn check_submit_sender(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _principal: &Self::Principal,
    _sender: &str,
  ) -> impl Future<Output = CoreResult<EnvelopeVerdict, Self::Err>> {
    ready(Ok(EnvelopeVerdict::Accept))
  }

  /// Consumes one dot-unstuffed body chunk.
  fn write_chunk(
    &self,
    tx: &mut Self::Tx,
    chunk: &[u8],
  ) -> impl Future<Output = CoreResult<(), Self::Err>>;

  /// Finalizes delivery and returns the queue identifier for the `250` reply.
  fn commit(&self, tx: Self::Tx) -> impl Future<Output = CoreResult<DeliverReply, Self::Err>>;

  /// Discards an in-flight transaction after an abort, overflow, or transport error.
  fn abort(&self, tx: Self::Tx) -> impl Future<Output = ()>;

  /// Classifies an SPI delivery error into a strongly-typed SMTP reply class.
  fn deliver_err_class(&self, _err: &Self::Err) -> SmtpErrClass {
    SmtpErrClass::TempInternal
  }

  /// Maps an SPI delivery error to an SMTP status code and enhanced-status-prefixed message.
  fn map_deliver_err(&self, err: &Self::Err) -> (u16, String) {
    format_deliver_err_class(self.deliver_err_class(err), &err.to_string())
  }
}

/// Formats a strongly-typed [`SmtpErrClass`] into `(smtp_code, enhanced_prefixed_msg)`.
#[must_use]
pub fn format_deliver_err_class(class: SmtpErrClass, fallback_detail: &str) -> (u16, String) {
  let (code, enhanced, detail) = match class {
    SmtpErrClass::LoopDepth => (550, EnhancedCode::LOOP_DEPTH, None),
    SmtpErrClass::PolicyDenied => (550, EnhancedCode::POLICY_DENIED, None),
    SmtpErrClass::RecipientInvalid => (550, EnhancedCode::RECIPIENT_INVALID, None),
    SmtpErrClass::MessageTooLarge => (552, EnhancedCode::MESSAGE_TOO_LARGE, None),
    SmtpErrClass::QuotaTemp => (452, EnhancedCode::QUOTA_TEMP, None),
    SmtpErrClass::QuotaPerm => (550, EnhancedCode::POLICY_DENIED, None),
    SmtpErrClass::TempAuth => (451, EnhancedCode::TEMP_AUTH, None),
    SmtpErrClass::TempInternal => (451, EnhancedCode::TEMP_INTERNAL, None),
    SmtpErrClass::Custom {
      code,
      enhanced,
      detail,
    } => (code, enhanced, detail),
  };
  let raw_msg = match detail {
    Some(ref text) => text.as_str(),
    None => fallback_detail,
  };
  let clean = sanitize_reply_msg(raw_msg);
  let trimmed = clean.trim();
  if trimmed.is_empty() {
    (code, enhanced.to_string())
  } else {
    (code, format!("{enhanced} {trimmed}"))
  }
}

/// DKIM signing material returned by [`SmtpOutboundSpi::dkim_key`].
#[cfg(feature = "send")]
#[derive(Debug, Clone)]
pub struct DkimSignMaterial {
  /// Signing domain (`d=` tag).
  pub domain: String,
  /// DNS selector (`s=` tag).
  pub selector: String,
  /// RSA-2048 or Ed25519 private key.
  pub key: DkimKey,
  /// Header names to include in the signature (`h=` tag); empty keeps defaults.
  pub header_li: Vec<String>,
}

/// Per-core outbound delivery hook supplying source IP selection, `EHLO` name, and DKIM key.
#[cfg(feature = "send")]
pub trait SmtpOutboundSpi {
  /// Source IP selector passed into [`hio_conn::connect_tcp_with_picker`].
  type Picker: SourceIpPickerSpi;
  /// Failure type returned by outbound policy callbacks.
  type Err: Display;

  /// Borrows the source IP picker used for outbound TCP connects.
  fn picker(&self) -> &Self::Picker;

  /// Returns the `EHLO` hostname matching the chosen source address and sender domain.
  fn helo_host(
    &self,
    src_ip: IpAddr,
    sender_domain: &str,
  ) -> impl Future<Output = CoreResult<String, Self::Err>>;

  /// Returns all active DKIM signing keys (`RSA-2048`, `Ed25519`, or both) for `sender_domain`.
  fn dkim_key(
    &self,
    sender_domain: &str,
  ) -> impl Future<Output = CoreResult<Vec<DkimSignMaterial>, Self::Err>>;
}
