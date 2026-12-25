//! Per-core `!Send` SMTP server (`25`/`465`/`587`) and outbound client for `hio`.

#![forbid(unsafe_code)]

#[cfg(feature = "send")]
mod client;
#[cfg(feature = "send")]
mod dane;
mod error;
mod io;
mod proto;
mod server;
mod session;
mod spi;

#[cfg(feature = "send")]
pub use self::client::{
  DEFAULT_CONNECT_TIMEOUT, DEFAULT_SMTP_PORT, DirectTarget, RcptSendResult, SendOutcome,
  SmtpClient, SmtpClientCfg,
};
#[cfg(feature = "send")]
pub use self::dane::{DaneCertVerifier, DanePolicy, matches_tlsa_record, resolve_dane_policy};
#[cfg(feature = "send")]
pub use self::proto::{decode_auth_plain, decode_b64_raw, ehlo_has_starttls};
#[cfg(feature = "send")]
pub use self::spi::{DkimSignMaterial, SmtpAuthSpi, SmtpOutboundSpi, SubmitMeta};
#[cfg(feature = "recv")]
pub use self::spi::{EnvelopeVerdict, InboundMeta, RouteDecision, SmtpRouteSpi};
pub use self::{
  error::{Result, SmtpError},
  proto::{
    DEFAULT_IO_TIMEOUT, DEFAULT_MAX_MSG_BYTE, DEFAULT_MAX_RCPT_CNT, ServerRole, SmtpServerCfg,
    extract_size_param, format_ehlo_reply, is_auth_allowed, is_starttls_allowed, parse_cmd_line,
    parse_envelope_addr, parse_reply_code, sanitize_reply_msg, split_email_domain,
  },
  server::{ServerTlsCfg, SmtpServer},
  spi::{DeliverReply, SmtpCertSpi, SmtpDeliverSpi},
};
