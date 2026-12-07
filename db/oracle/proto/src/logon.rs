//! `O5LOGON` and `O7LOGON` challenge and response framing.
//!
//! The protocol layer owns the salt, session key and opaque verifier exchange.
//! Password proof verification stays in the session executor, which owns the
//! stored [`anydb_base::AuthCredential`]; this module never derives a password
//! hash and therefore never needs a blocking key-derivation dependency.

use core::str::from_utf8;
use std::{fs::File, io::Read};

use anydb_base::AuthCredential;

use crate::{
  Error, Reader, Result,
  connect::{UserAtTenant, parse_user_at_tenant},
  ttc::{TtcFunction, TtcMsgKind, TtcRequest, TtcWriter},
};

/// Salt bytes exchanged by an `O5LOGON` challenge.
pub const LOGON_SALT_LEN: usize = 16;
/// Session key bytes exchanged by an `O5LOGON` challenge.
pub const LOGON_SESSION_KEY_LEN: usize = 32;

/// Authentication dialect of one client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogonMode {
  /// Pre-12c `O5LOGON` verifier exchange.
  O5,
  /// 12c-and-later `O7LOGON` verifier exchange.
  O7,
}

impl LogonMode {
  /// TTC opcode that carries this dialect.
  #[inline]
  #[must_use]
  pub const fn function(self) -> TtcFunction {
    match self {
      Self::O5 => TtcFunction::O5Logon,
      Self::O7 => TtcFunction::O7Logon,
    }
  }

  /// Decodes a dialect from its TTC opcode.
  #[inline]
  #[must_use]
  pub const fn from_function(function: TtcFunction) -> Option<Self> {
    match function {
      TtcFunction::O5Logon => Some(Self::O5),
      TtcFunction::O7Logon => Some(Self::O7),
      _ => None,
    }
  }
}

/// Server-side verifier state of one authentication attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OracleVerifier {
  /// Authentication dialect.
  pub mode: LogonMode,
  /// Random salt sent to the client.
  pub salt: Vec<u8>,
  /// Random session key sent to the client.
  pub session_key: Vec<u8>,
  /// Stored `AuthCredential::OracleVerifier` payload.
  pub secret: Vec<u8>,
}

impl OracleVerifier {
  /// Builds verifier state from a stored Oracle credential using OS entropy.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadLogin`] when `credential` is not an Oracle verifier,
  /// or [`Error::Entropy`] when the OS source is unavailable.
  pub fn new(mode: LogonMode, credential: &AuthCredential) -> Result<Self> {
    let AuthCredential::OracleVerifier(secret) = credential else {
      return Err(Error::BadLogin("credential is not an Oracle verifier"));
    };
    Self::with_secret(mode, secret)
  }

  /// Builds verifier state around explicit secret bytes.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Entropy`] when the OS source is unavailable.
  pub fn with_secret(mode: LogonMode, secret: &[u8]) -> Result<Self> {
    Ok(Self {
      mode,
      salt: entropy_vec(LOGON_SALT_LEN)?,
      session_key: entropy_vec(LOGON_SESSION_KEY_LEN)?,
      secret: secret.to_vec(),
    })
  }

  /// Challenge this verifier sends to the client.
  #[must_use]
  pub fn challenge(&self) -> AuthChallenge<'_> {
    AuthChallenge {
      mode: self.mode,
      verifier: &self.secret,
      salt: &self.salt,
      session_key: &self.session_key,
    }
  }

  /// Whether `response` belongs to this challenge session.
  ///
  /// This binds the exchange to the random session key; proving the password
  /// is the executor's job, because only it owns the verifier semantics.
  #[must_use]
  pub fn matches_session(&self, response: &AuthResponse<'_>) -> bool {
    response.mode == self.mode && ct_eq(response.session_key, &self.session_key)
  }
}

/// Compares two byte strings without short-circuiting on the first mismatch.
fn ct_eq(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut diff = 0_u8;
  for (a, b) in left.iter().zip(right) {
    diff |= a ^ b;
  }
  diff == 0
}

/// Challenge frame sent by the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthChallenge<'a> {
  /// Authentication dialect.
  pub mode: LogonMode,
  /// Opaque stored verifier.
  pub verifier: &'a [u8],
  /// Random salt.
  pub salt: &'a [u8],
  /// Random session key.
  pub session_key: &'a [u8],
}

impl<'a> AuthChallenge<'a> {
  /// Appends the challenge frame to `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when a field does not fit its length
  /// prefix, or the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let mut writer = TtcWriter::begin(TtcMsgKind::Function, out);
    writer.put_u8(self.mode.function().as_u8());
    writer.put_sized(self.verifier)?;
    writer.put_sized(self.salt)?;
    writer.put_sized(self.session_key)?;
    writer.finish()
  }

  /// Decodes one challenge frame.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadFunction`] for a non-authentication opcode or a field
  /// truncation and trailing-length failure.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let (request, consumed) = TtcRequest::decode(buf)?;
    let mode = LogonMode::from_function(request.function)
      .ok_or(Error::BadFunction(request.function.as_u8()))?;
    let mut reader = Reader::new(request.body);
    let verifier = reader.get_sized()?;
    let salt = reader.get_sized()?;
    let session_key = reader.get_sized()?;
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok((
      Self {
        mode,
        verifier,
        salt,
        session_key,
      },
      consumed,
    ))
  }
}

/// Response frame sent by the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthResponse<'a> {
  /// Authentication dialect.
  pub mode: LogonMode,
  /// Login name, optionally in `user@tenant` form.
  pub user: &'a str,
  /// Opaque password proof.
  pub proof: &'a [u8],
  /// Session key echoed from the challenge.
  pub session_key: &'a [u8],
}

impl<'a> AuthResponse<'a> {
  /// Splits the login name into its user and tenant.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadLogin`] for an empty user or tenant component.
  pub fn user_at_tenant(&self) -> Result<UserAtTenant<'a>> {
    parse_user_at_tenant(self.user)
  }

  /// Appends the response frame to `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when a field does not fit its length
  /// prefix, or the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let mut writer = TtcWriter::begin(TtcMsgKind::Function, out);
    writer.put_u8(self.mode.function().as_u8());
    writer.put_sized(self.user.as_bytes())?;
    writer.put_sized(self.proof)?;
    writer.put_sized(self.session_key)?;
    writer.finish()
  }

  /// Decodes one response frame.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadFunction`] for a non-authentication opcode,
  /// [`Error::BadUtf8`] for a non-UTF-8 login name, or a field truncation and
  /// trailing-length failure.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let (request, consumed) = TtcRequest::decode(buf)?;
    let mode = LogonMode::from_function(request.function)
      .ok_or(Error::BadFunction(request.function.as_u8()))?;
    let mut reader = Reader::new(request.body);
    let raw_user = reader.get_sized()?;
    let user = from_utf8(raw_user).map_err(|_| Error::BadUtf8)?;
    let proof = reader.get_sized()?;
    let session_key = reader.get_sized()?;
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok((
      Self {
        mode,
        user,
        proof,
        session_key,
      },
      consumed,
    ))
  }
}

/// Fills `buf` from the operating system entropy source.
///
/// # Errors
///
/// Returns [`Error::Entropy`] when `/dev/urandom` cannot be read.
pub fn entropy_fill(buf: &mut [u8]) -> Result<()> {
  let mut file = File::open("/dev/urandom").map_err(|_| Error::Entropy)?;
  file.read_exact(buf).map_err(|_| Error::Entropy)
}

/// Allocates `len` bytes filled from the operating system entropy source.
///
/// # Errors
///
/// Returns [`Error::Entropy`] when `/dev/urandom` cannot be read.
pub fn entropy_vec(len: usize) -> Result<Vec<u8>> {
  let mut buf = vec![0_u8; len];
  entropy_fill(&mut buf)?;
  Ok(buf)
}
