//! Per-core `!Send` SMTP server (`25`/`465`/`587`) and outbound client for `hio`.

#![forbid(unsafe_code)]

#[cfg(feature = "send")]
mod client;
#[cfg(feature = "send")]
mod client_cfg;
#[cfg(feature = "send")]
mod client_tx;
#[cfg(feature = "send")]
mod dane;
mod error;
mod io;
#[cfg(feature = "send")]
mod pool;
mod proto;
mod server;
mod session;
mod spi;

#[cfg(feature = "send")]
pub use dane_tlsa::{DaneCertVerifier, TlsaEntry, matches_tlsa};

#[cfg(feature = "send")]
pub use self::client::SmtpClient;
#[cfg(feature = "send")]
pub use self::client_cfg::{
  DEFAULT_BANNER_TIMEOUT, DEFAULT_COMMAND_TIMEOUT, DEFAULT_CONNECT_TIMEOUT,
  DEFAULT_DATA_DOT_TIMEOUT, DEFAULT_EHLO_TIMEOUT, DEFAULT_IDLE_TIMEOUT,
  DEFAULT_MAX_DELIVERIES_PER_CONN, DEFAULT_MAX_POOL_CONN, DEFAULT_RSET_TIMEOUT, DEFAULT_SMTP_PORT,
  DEFAULT_STARTTLS_TIMEOUT, DEFAULT_TLS_NEG_TTL, DirectTarget, FailStage, RcptSendResult,
  SendOutcome, SmtpClientCfg, SmtpClientTimeouts,
};
#[cfg(feature = "send")]
pub use self::dane::{DanePolicy, resolve_dane_policy};
#[cfg(feature = "send")]
pub use self::proto::{EhloCaps, decode_auth_plain, decode_b64_raw, ehlo_has_starttls};
#[cfg(any(feature = "recv", feature = "send"))]
pub use self::spi::EnvelopeVerdict;
#[cfg(feature = "send")]
pub use self::spi::{DkimSignMaterial, SmtpAuthSpi, SmtpOutboundSpi, SubmitMeta};
#[cfg(feature = "recv")]
pub use self::spi::{InboundMeta, RouteDecision, SmtpRouteSpi};
pub use self::{
  error::{Result, SmtpError},
  proto::{
    DEFAULT_AUTH_FAIL_DELAY, DEFAULT_IO_TIMEOUT, DEFAULT_MAX_MSG_BYTE, DEFAULT_MAX_RCPT_CNT,
    ServerRole, SmtpServerCfg, extract_size_param, format_ehlo_reply, is_auth_allowed,
    is_starttls_allowed, parse_cmd_line, parse_envelope_addr, parse_reply_code, sanitize_reply_msg,
    split_email_domain,
  },
  server::{ServerTlsCfg, SmtpServer},
  spi::{DeliverReply, SmtpCertSpi, SmtpDeliverSpi, classify_deliver_err_text},
};
