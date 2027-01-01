//! SCRAM-SHA-256 login exchange.
//!
//! The verifier comes from the org-scoped `OrgRole` row resolved through
//! `SYS_META_ROLE`; the server never sees a clear-text password. Every
//! comparison inside `pg/proto` is constant time, and the SCRAM nonce is drawn
//! from the operating system CSPRNG.

use core::{result::Result as StdResult, str::from_utf8};
use std::borrow::Cow;

use anydb_base::PgDiag;
use anydb_pg_err::{
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PASSWORD, SQLSTATE_PROTOCOL_VIOLATION,
};
use anydb_pg_net::{Conn, Error as NetError};
use anydb_pg_proto::{
  AuthKind, BeMessage, FeMessage, ProtoError, SCRAM_METHOD_LI, SCRAM_SHA_256, ScramError,
  ServerExchange, ServerSecret,
};

use crate::{
  encode,
  error::{Error, Result},
  guc,
};

/// Failure during the server-side SCRAM-SHA-256 handshake.
#[derive(Debug)]
pub(crate) enum HandshakeErr {
  /// Client proof failed verification (`28P01`).
  AuthFailed,
  /// Client violated the SASL or wire framing contract (`08P01`).
  Protocol(&'static str),
  /// Stored verifier is corrupt or OS CSPRNG / state machine failed (`XX000`).
  Internal(&'static str),
  /// Network I/O disconnect or transport error (do not write to socket).
  Io(Error),
}

impl HandshakeErr {
  /// Converts protocol, authentication and internal failures to a wire
  /// diagnostic; propagates transport errors unchanged so a broken socket is
  /// never written to.
  pub(crate) fn into_diag(self, user: &str) -> Result<PgDiag> {
    match self {
      Self::AuthFailed => Ok(auth_failure(user)),
      Self::Protocol(msg) => Ok(PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, msg)),
      Self::Internal(msg) => Ok(PgDiag::new(SQLSTATE_INTERNAL_ERROR, msg)),
      Self::Io(err) => Err(err),
    }
  }
}

/// Runs the server side of a SCRAM-SHA-256 handshake.
///
/// # Errors
///
/// Distinguishes authentication failure (`28P01`), SASL/UTF-8 protocol
/// violations (`08P01`), corrupt stored verifier or CSPRNG failures (`XX000`),
/// and transport I/O errors.
pub(crate) async fn scram_handshake(
  conn: &mut Conn,
  verifier: &[u8],
) -> StdResult<(), HandshakeErr> {
  let text =
    guc::verifier_text(verifier).ok_or(HandshakeErr::Internal("invalid stored SCRAM verifier"))?;
  let secret = ServerSecret::parse(text)
    .map_err(|_| HandshakeErr::Internal("invalid stored SCRAM verifier"))?;
  let mut exchange = ServerExchange::random(&secret)
    .map_err(|_| HandshakeErr::Internal("SCRAM nonce generation failed"))?;

  send(
    conn,
    &BeMessage::AuthenticationSasl {
      method_li: Cow::Borrowed(SCRAM_METHOD_LI),
    },
  )
  .await?;
  let first_msg = read_text(conn, AuthKind::SaslInitial).await?;
  let first = exchange
    .client_first(&first_msg)
    .map_err(classify_scram_err)?;
  send(
    conn,
    &BeMessage::AuthenticationSaslContinue {
      data: first.as_bytes(),
    },
  )
  .await?;
  let final_input = read_text(conn, AuthKind::SaslResponse).await?;
  let final_msg = exchange
    .client_final(&final_input)
    .map_err(classify_scram_err)?;
  // The final proof and the success notice travel in one flush.
  encode::send_be(
    conn,
    &BeMessage::AuthenticationSaslFinal {
      data: final_msg.as_bytes(),
    },
  )
  .map_err(HandshakeErr::Io)?;
  encode::send_be(conn, &BeMessage::AuthenticationOk).map_err(HandshakeErr::Io)?;
  conn
    .flush()
    .await
    .map_err(|err| HandshakeErr::Io(err.into()))?;
  Ok(())
}

/// Maps a SCRAM state-machine error to authentication, protocol, or internal failure.
fn classify_scram_err(err: ScramError) -> HandshakeErr {
  match err {
    ScramError::AuthFailed => HandshakeErr::AuthFailed,
    ScramError::BadMessage | ScramError::Base64 => {
      HandshakeErr::Protocol("malformed SCRAM message")
    }
    ScramError::NonceMismatch => HandshakeErr::Protocol("SCRAM nonce mismatch"),
    ScramError::ChannelBinding => {
      HandshakeErr::Protocol("unsupported or mismatched SCRAM channel binding")
    }
    ScramError::BadSecret
    | ScramError::BadIterationCount
    | ScramError::Random
    | ScramError::BadState
    | ScramError::ServerError(_) => HandshakeErr::Internal("SCRAM handshake internal error"),
  }
}

/// Queues one authentication message and flushes it immediately.
async fn send(conn: &mut Conn, message: &BeMessage<'_>) -> StdResult<(), HandshakeErr> {
  encode::send_be(conn, message).map_err(HandshakeErr::Io)?;
  conn
    .flush()
    .await
    .map_err(|err| HandshakeErr::Io(err.into()))?;
  Ok(())
}

/// Reads one `p` frame and returns its authentication payload as text.
async fn read_text(conn: &mut Conn, auth: AuthKind) -> StdResult<String, HandshakeErr> {
  let Some(frame) = conn
    .stream
    .read_frame()
    .await
    .map_err(|err| HandshakeErr::Io(err.into()))?
  else {
    return Err(HandshakeErr::Io(Error::Net(Box::new(
      NetError::UnexpectedEof,
    ))));
  };
  if frame.tag != b'p' {
    return Err(HandshakeErr::Protocol(
      "expected an authentication response",
    ));
  }
  let message = encode::parse_fe_body(frame.tag, frame.body, auth).map_err(|err| match err {
    Error::Proto(ProtoError::Utf8(_)) => HandshakeErr::Protocol("SASL response is not UTF-8"),
    Error::Proto(_) => HandshakeErr::Protocol("malformed SASL response"),
    other => HandshakeErr::Io(other),
  })?;
  let text = match message {
    FeMessage::SaslInitialResponse(init) => {
      if init.mechanism != SCRAM_SHA_256 {
        return Err(HandshakeErr::Protocol("unsupported SASL mechanism"));
      }
      init
        .data
        .ok_or(HandshakeErr::Protocol("missing SASL initial response"))?
    }
    FeMessage::SaslResponse(response) => response.data,
    _ => return Err(HandshakeErr::Protocol("unexpected authentication message")),
  };
  from_utf8(text)
    .map(str::to_owned)
    .map_err(|_| HandshakeErr::Protocol("SASL response is not UTF-8"))
}

/// Maps a SCRAM failure to the generic password diagnostic.
#[must_use]
pub fn auth_failure(user: &str) -> PgDiag {
  PgDiag::new(
    SQLSTATE_INVALID_PASSWORD,
    format!("password authentication failed for user \"{user}\""),
  )
}
