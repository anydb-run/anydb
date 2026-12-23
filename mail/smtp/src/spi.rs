//! Per-core `!Send` RPITIT service-provider interfaces for `hio_smtp`.

#[cfg(feature = "send")]
use core::net::IpAddr;
use core::{fmt::Display, future::Future, result::Result as CoreResult};
use std::net::SocketAddr;

use hio_cert_trait::CertLoader;
#[cfg(feature = "send")]
use hio_conn::SourceIpPickerSpi;
#[cfg(feature = "send")]
use mail_auth_core::DkimKey;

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

/// Verdict returned by [`SmtpRouteSpi::check_mail_from`].
#[cfg(feature = "recv")]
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

  /// Returns optional DKIM signing material for `sender_domain`.
  fn dkim_key(
    &self,
    sender_domain: &str,
  ) -> impl Future<Output = CoreResult<Option<DkimSignMaterial>, Self::Err>>;
}
