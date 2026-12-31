//! Error vocabulary for the SMTP server and outbound client.

use core::result::Result as CoreResult;

use hio_conn::Error as ConnError;
#[cfg(feature = "send")]
use hio_dns::DnsError;
use hio_tls::TlsError;
use hio_trait::IoError;
use mail_auth_core::Error as MailAuthError;
use mime_stream::Error as MimeError;
use thiserror::Error as ThisError;

/// Failure returned by SMTP protocol, transport, authentication, or SPI operations.
#[derive(Debug, ThisError)]
pub enum SmtpError {
  /// Underlying socket or driver I/O failure.
  #[error(transparent)]
  Io(#[from] IoError),
  /// TLS handshake or record-layer failure.
  #[error(transparent)]
  Tls(#[from] TlsError),
  /// Connection dialer or source-IP picker failure.
  #[error(transparent)]
  Conn(#[from] ConnError),
  /// Malformed SMTP command, reply, or unexpected state transition.
  #[error("SMTP protocol error: {0}")]
  Protocol(String),
  /// SMTP authentication failed.
  #[error("SMTP authentication failed")]
  AuthFailed,
  /// Permanent 5xx rejection returned by the remote peer.
  #[error("SMTP rejected ({code}): {msg}")]
  Rejected { code: u16, msg: String },
  /// Temporary 4xx failure returned by the remote peer.
  #[error("SMTP temporary failure ({code}): {msg}")]
  TempFail { code: u16, msg: String },
  /// Message body exceeded the configured size limit.
  #[error("message exceeds maximum allowed size")]
  MessageTooLarge,
  /// Invalid envelope sender or recipient address syntax.
  #[error("invalid SMTP address: {0}")]
  InvalidAddr(String),
  /// Network read, write, or connect deadline elapsed.
  #[error("SMTP operation timed out")]
  Timeout,
  /// Executor monotonic clock is unavailable, so time-based bounds cannot be evaluated.
  #[error("SMTP clock unavailable: {0}")]
  Clock(#[from] hio_exec::ExecError),
  /// Dot-stuffing or MIME streaming error.
  #[error(transparent)]
  Mime(#[from] MimeError),
  /// DKIM signing or verification failure.
  #[error(transparent)]
  Dkim(#[from] MailAuthError),
  /// DNS lookup error during outbound routing.
  #[cfg(feature = "send")]
  #[error(transparent)]
  Dns(#[from] DnsError),
  /// Application-supplied SPI callback failure.
  #[error("SMTP SPI error: {0}")]
  Spi(String),
  /// Peer closed the connection before the exchange completed.
  #[error("SMTP connection closed unexpectedly")]
  Closed,
}

/// Convenience result alias for `hio_smtp`.
pub type Result<T> = CoreResult<T, SmtpError>;
