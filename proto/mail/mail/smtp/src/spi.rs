//! Per-core `!Send` RPITIT service-provider interfaces for `hio_smtp`.

#[cfg(feature = "send")]
use core::net::IpAddr;
use core::{
  fmt::Display,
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

  /// Maps an SPI delivery error to an SMTP status code and enhanced-status-prefixed message.
  ///
  /// The default mapper preserves explicit leading 4xx/5xx status prefixes, maps canonical
  /// policy/loop/size/suppression/quota failures to RFC 3463 enhanced status codes, and
  /// falls back to `451 4.3.0 <msg>`.
  fn map_deliver_err(&self, err: &Self::Err) -> (u16, String) {
    classify_deliver_err_text(&err.to_string())
  }
}

/// Maps an SPI error message into `(smtp_code, enhanced_prefixed_msg)`.
#[must_use]
pub fn classify_deliver_err_text(raw: &str) -> (u16, String) {
  let clean = sanitize_reply_msg(raw);
  let trimmed = clean.trim();
  if trimmed.len() >= 4 {
    let bytes = trimmed.as_bytes();
    if bytes[0].is_ascii_digit()
      && bytes[1].is_ascii_digit()
      && bytes[2].is_ascii_digit()
      && bytes[3] == b' '
      && let Ok(code) = trimmed[..3].parse::<u16>()
      && (400..600).contains(&code)
    {
      return (code, trimmed[4..].trim_start().to_owned());
    }
  }
  let lower = trimmed.to_ascii_lowercase();
  if lower.contains("hop limit exceeded") || lower.contains("loop depth exceeded") {
    (550, format!("5.4.6 {trimmed}"))
  } else if lower.contains("rejected by dmarc policy")
    || lower.contains("permission denied")
    || lower.contains("not authorized")
  {
    (550, format!("5.7.1 {trimmed}"))
  } else if lower.contains("recipient address is suppressed") || lower.contains("user unknown") {
    (550, format!("5.1.1 {trimmed}"))
  } else if lower.contains("exceeds configured size limit") || lower.contains("message too large") {
    (552, format!("5.3.4 {trimmed}"))
  } else if lower.contains("quota exceeded") {
    (452, format!("4.2.2 {trimmed}"))
  } else if lower.starts_with("temporary mail error:") {
    (451, format!("4.7.1 {trimmed}"))
  } else {
    (451, format!("4.3.0 {trimmed}"))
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
