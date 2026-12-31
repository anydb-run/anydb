//! Pure Rust `SCRAM-SHA-256` and `SCRAM-SHA-256-PLUS` authentication (RFC 5802 and RFC 7677).
//!
//! The crate is pure computation over byte slices and strings: it holds no IO
//! and no async runtime state, so the same code serves servers, clients, and
//! protocol codecs.

#![cfg_attr(docsrs, feature(doc_cfg))]

use core::result::Result as StdResult;

mod client;
mod crypto;
mod exchange;
mod message;
mod secret;

pub use client::ClientExchange;
pub use crypto::{random_nonce, random_salt};
pub use exchange::ServerExchange;
pub use message::{ClientFinalMessage, ClientFirstMessage, Gs2CbindFlag, ServerFirstMessage};
pub use secret::ServerSecret;

/// Mechanism name advertised during SASL negotiation without channel binding.
pub const SCRAM_SHA_256: &str = "SCRAM-SHA-256";
/// Mechanism name advertised during SASL negotiation with channel binding.
pub const SCRAM_SHA_256_PLUS: &str = "SCRAM-SHA-256-PLUS";
/// Mechanisms supported by default when channel binding is not configured.
pub const SCRAM_METHOD_LI: &[&str] = &[SCRAM_SHA_256];
/// Mechanisms supported when channel binding is available.
pub const SCRAM_PLUS_METHOD_LI: &[&str] = &[SCRAM_SHA_256_PLUS, SCRAM_SHA_256];
/// Raw server nonce length used by PostgreSQL.
pub const SCRAM_RAW_NONCE_LEN: usize = 18;
/// Length of `ClientKey`, `StoredKey` and `ServerKey`.
pub const SCRAM_KEY_LEN: usize = 32;
/// Default PBKDF2 iteration count.
pub const SCRAM_DEFAULT_ITERATION: u32 = 4_096;
/// Minimum PBKDF2 iteration count accepted by parsers and key derivation (RFC 7677).
pub const SCRAM_MIN_ITERATION: u32 = SCRAM_DEFAULT_ITERATION;
/// Default salt length in bytes.
pub const SCRAM_SALT_LEN: usize = 16;
/// Upper bound accepted from a `server-first-message` or verifier.
///
/// Note: PBKDF2-HMAC-SHA256 at `SCRAM_MAX_ITERATION` (`1_000_000`) takes
/// significant CPU time (hundreds of milliseconds to seconds on a single core);
/// run derivation on a blocking worker pool rather than an async event loop.
pub const SCRAM_MAX_ITERATION: u32 = 1_000_000;
/// Upper bound on a SCRAM salt in bytes.
pub const SCRAM_MAX_SALT_LEN: usize = 1_024;
/// Upper bound on a combined SCRAM nonce in bytes.
pub const SCRAM_MAX_NONCE_LEN: usize = 4_096;
/// Upper bound on a single-side (client or server) SCRAM nonce in bytes.
pub const SCRAM_MAX_SIDE_NONCE_LEN: usize = SCRAM_MAX_NONCE_LEN / 2;
/// Upper bound on the SASL-escaped `n=` username in bytes.
pub const SCRAM_MAX_USERNAME_LEN: usize = 1_024;
/// Upper bound on `client-first-message-bare` in bytes.
pub const SCRAM_MAX_CLIENT_FIRST_BARE_LEN: usize = 4_096;

/// Channel binding configuration for `SCRAM-SHA-256` and `SCRAM-SHA-256-PLUS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChannelBinding<'a> {
  /// Channel binding is not supported (`n,,` on the client).
  #[default]
  None,
  /// Client supports channel binding (`y,,`), used when the server did not advertise `-PLUS`.
  Available,
  /// Channel binding is active (`p=<name>,,` with raw binding bytes).
  Required {
    /// RFC 5056 channel binding type name, e.g. `"tls-server-end-point"`.
    name: &'a str,
    /// Raw channel binding payload bytes.
    data: &'a [u8],
  },
}

impl<'a> ChannelBinding<'a> {
  /// Creates `tls-server-end-point` channel binding (RFC 5929).
  #[inline]
  #[must_use]
  pub const fn tls_server_end_point(data: &'a [u8]) -> Self {
    Self::Required {
      name: "tls-server-end-point",
      data,
    }
  }

  /// Creates `tls-exporter` channel binding (RFC 9266).
  #[inline]
  #[must_use]
  pub const fn tls_exporter(data: &'a [u8]) -> Self {
    Self::Required {
      name: "tls-exporter",
      data,
    }
  }

  /// Creates `tls-unique` channel binding (RFC 5929).
  #[inline]
  #[must_use]
  pub const fn tls_unique(data: &'a [u8]) -> Self {
    Self::Required {
      name: "tls-unique",
      data,
    }
  }
}

/// SCRAM handshake and verifier failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScramError {
  /// Message does not follow the SCRAM attribute grammar.
  #[error("invalid SCRAM message")]
  BadMessage,
  /// Base64 payload is malformed.
  #[error("invalid SCRAM base64")]
  Base64,
  /// Channel binding failed, mismatched, or was downgraded.
  #[error("unsupported or mismatched SCRAM channel binding")]
  ChannelBinding,
  /// Combined nonce does not match the value the peer sent.
  #[error("SCRAM nonce mismatch")]
  NonceMismatch,
  /// Proof or server signature does not match.
  #[error("SCRAM authentication failed")]
  AuthFailed,
  /// The peer reported an authentication error.
  #[error("SCRAM server error: {0}")]
  ServerError(String),
  /// Iteration count must be positive and below the accepted maximum.
  #[error("invalid SCRAM iteration count")]
  BadIterationCount,
  /// Stored secret is malformed.
  #[error("invalid SCRAM server secret")]
  BadSecret,
  /// Random nonce or salt generation failed.
  #[error("SCRAM random generation failed")]
  Random,
  /// The handshake steps were called out of order or after completion.
  #[error("SCRAM handshake out of order")]
  BadState,
}

/// Result type of the SCRAM crate.
pub type ScramResult<T> = StdResult<T, ScramError>;
