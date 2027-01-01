//! Outbound PostgreSQL logical replication client on the current hio core.
//!
//! The client dials a publisher with Happy Eyeballs, optionally upgrades the
//! connection to user-space TLS, authenticates with `SCRAM-SHA-256`, requests
//! `replication=database`, and then exchanges `CopyBoth` frames. Everything
//! stays on the calling core: the stream is `!Send` and the connector is only
//! used from the task that dials.
//!
//! The TLS upgrade deliberately keeps `enable_secret_extraction` off. An
//! offloaded kTLS socket cannot drive the post-handshake records of a long
//! lived replication stream and fails with `EIO` once the kernel owns the
//! socket, so this client stays on the userspace record path.

use core::{fmt, str::from_utf8};
use std::rc::Rc;

use anydb_pg_net::{Error, FRAME_HEADER_LEN, PgIo, PgStream, Result, StreamCfg};
use anydb_pg_proto::{
  BeMessage, ClientExchange, FeMessage, FeStartupPacket, ProtoError, ProtocolVersion, ReplMsg,
  SCRAM_SHA_256, SaslInitialResponse, SaslResponse, StartupParamBuilder,
};
use hio_conn::Endpoint;
use hio_tls::TlsConnector;
use hipstr::LocalHipStr;

/// Connection and authentication settings of one replication client.
#[derive(Clone)]
pub struct ReplCfg {
  /// Publisher host name or numeric address.
  pub host: LocalHipStr<'static>,
  /// Publisher port.
  pub port: u16,
  /// Replication user.
  pub user: LocalHipStr<'static>,
  /// Database to replicate.
  pub database: LocalHipStr<'static>,
  /// Cleartext password used for `SCRAM-SHA-256`.
  pub password: LocalHipStr<'static>,
  /// Optional `application_name`.
  pub application_name: Option<LocalHipStr<'static>>,
  /// TLS connector; `None` connects in plaintext.
  pub tls: Option<TlsConnector>,
  /// DNS name the certificate must cover; defaults to `host`.
  pub server_name: Option<LocalHipStr<'static>>,
  /// Require SCRAM-SHA-256 authentication instead of accepting `AuthenticationOk` in `Init`.
  pub require_scram: bool,
  /// Frame channel tuning.
  pub stream: StreamCfg,
}

impl ReplCfg {
  /// Builds a plaintext configuration.
  pub fn new(
    host: impl Into<LocalHipStr<'static>>,
    port: u16,
    user: impl Into<LocalHipStr<'static>>,
    database: impl Into<LocalHipStr<'static>>,
    password: impl Into<LocalHipStr<'static>>,
  ) -> Self {
    Self {
      host: host.into(),
      port,
      user: user.into(),
      database: database.into(),
      password: password.into(),
      application_name: None,
      tls: None,
      server_name: None,
      require_scram: false,
      stream: StreamCfg::default(),
    }
  }

  /// Requires `SCRAM-SHA-256` authentication instead of trusting `AuthenticationOk` in `Init`.
  #[must_use]
  pub const fn with_require_scram(mut self, require: bool) -> Self {
    self.require_scram = require;
    self
  }

  /// Requires TLS with `connector`.
  #[must_use]
  pub fn with_tls(mut self, connector: TlsConnector) -> Self {
    self.tls = Some(connector);
    self
  }

  /// Sets the certificate DNS name checked during the TLS handshake.
  #[must_use]
  pub fn with_server_name(mut self, name: impl Into<LocalHipStr<'static>>) -> Self {
    self.server_name = Some(name.into());
    self
  }

  /// Sets the reported `application_name`.
  #[must_use]
  pub fn with_application_name(mut self, name: impl Into<LocalHipStr<'static>>) -> Self {
    self.application_name = Some(name.into());
    self
  }
}

/// Authenticated logical replication connection.
pub struct PgReplClient {
  /// Framed transport after startup and authentication.
  stream: PgStream<PgIo>,
  /// Backend pid issued by `BackendKeyData`.
  process_id: i32,
  /// Reusable scratch buffer for outbound replication frames.
  draft: Vec<u8>,
}

impl PgReplClient {
  /// Dials, authenticates and waits for `ReadyForQuery`.
  ///
  /// # Errors
  ///
  /// Returns the dial or TLS failure, a protocol or SCRAM failure, or the
  /// server's rejection message.
  pub async fn connect(cfg: ReplCfg) -> Result<Self> {
    let mut stream = anydb_pg_net::dial(
      Endpoint::Tcp {
        host: cfg.host.as_str(),
        port: cfg.port,
      },
      cfg.stream,
    )
    .await?;

    if let Some(connector) = cfg.tls.as_ref() {
      if !stream.request_ssl().await? {
        return Err(Error::TlsDeclined);
      }
      let pool = Rc::clone(stream.pool());
      let PgIo::Tcp(tcp) = stream.into_inner() else {
        return Err(Error::NotTcp);
      };
      let name = cfg.server_name.as_deref().unwrap_or(cfg.host.as_str());
      let tls = connector.connect(name, tcp).await?;
      stream = PgStream::with_pool(PgIo::Tls(tls), cfg.stream, pool);
    }

    send_startup(&mut stream, &cfg).await?;
    let process_id = authenticate(&mut stream, &cfg).await?;
    Ok(Self {
      stream,
      process_id,
      draft: Vec::new(),
    })
  }

  /// Queues one `CopyBoth` frame and flushes at the channel threshold.
  ///
  /// # Errors
  ///
  /// Returns an encoding or transport failure.
  pub async fn send(&mut self, msg: &ReplMsg<'_>) -> Result<()> {
    self.draft.clear();
    msg.encode(&mut self.draft).map_err(ProtoError::from)?;
    self.stream.write_frame(b'd', &self.draft).await?;
    Ok(())
  }

  /// Writes every queued replication frame.
  ///
  /// # Errors
  ///
  /// Returns the transport failure.
  pub async fn flush(&mut self) -> Result<()> {
    self.stream.flush().await
  }

  /// Sends `query` and consumes everything until `CopyBothResponse`.
  ///
  /// The caller passes a `START_REPLICATION ... LOGICAL ...` statement; after
  /// this returns, [`Self::recv`] / [`Self::send`] operate on the `CopyBoth`
  /// stream. `NoticeResponse`, `ParameterStatus` and `NotificationResponse`
  /// are skipped.
  ///
  /// # Errors
  ///
  /// Returns the send failure, the server's `ErrorResponse`, or any message
  /// other than a `CopyBothResponse`.
  pub async fn start_replication(&mut self, query: &str) -> Result<()> {
    let mut out = Vec::with_capacity(64);
    send_fe(&mut self.stream, &mut out, &FeMessage::Query { query }).await?;
    loop {
      let Some(frame) = self.stream.read_frame().await? else {
        return Err(Error::UnexpectedEof);
      };
      match frame.tag {
        // These carry no state we need, so they are skipped without copying.
        b'N' | b'S' | b'A' => {}
        b'W' => {
          let BeMessage::CopyBothResponse(_) =
            BeMessage::parse_body(b'W', frame.body).map_err(ProtoError::from)?
          else {
            return Err(Error::ReplUnexpectedTag(b'W'));
          };
          return Ok(());
        }
        b'E' => {
          let message = error_message(frame.body)?;
          return Err(Error::ReplRejected(message.to_owned()));
        }
        tag => return Err(Error::ReplUnexpectedTag(tag)),
      }
    }
  }

  /// Borrows the framed transport.
  ///
  /// The caller must already be in the `CopyBoth` phase; use it for commands
  /// such as `IDENTIFY_SYSTEM` or a `CREATE_REPLICATION_SLOT` round trip.
  #[inline]
  pub fn stream_mut(&mut self) -> &mut PgStream<PgIo> {
    &mut self.stream
  }

  /// Receives the next replication frame, or `None` on `CopyDone`.
  ///
  /// Parameter status and notice messages are skipped, so a caller only sees
  /// payloads produced after `START_REPLICATION`.
  ///
  /// # Errors
  ///
  /// Returns a protocol or transport failure, or the server's error response.
  pub async fn recv(&mut self) -> Result<Option<ReplMsg<'_>>> {
    loop {
      let Some(frame) = self.stream.read_frame().await? else {
        return Err(Error::UnexpectedEof);
      };
      match frame.tag {
        b'd' => {
          return Ok(
            ReplMsg::parse(frame.body)
              .map(Some)
              .map_err(ProtoError::from)?,
          );
        }
        b'c' => {
          BeMessage::parse_body(b'c', frame.body).map_err(ProtoError::from)?;
          return Ok(None);
        }
        b'E' => {
          let message = error_message(frame.body)?;
          return Err(Error::ReplRejected(message.to_owned()));
        }
        b'N' | b'S' | b'A' => {}
        tag => return Err(Error::ReplUnexpectedTag(tag)),
      }
    }
  }

  /// Half-closes the replication stream.
  ///
  /// # Errors
  ///
  /// Returns the flush or shutdown failure.
  pub async fn close(mut self) -> Result<()> {
    self.stream.shutdown().await
  }
}

impl fmt::Debug for PgReplClient {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PgReplClient")
      .field("process_id", &self.process_id)
      .field("stream", &self.stream)
      .finish_non_exhaustive()
  }
}

/// Writes the `replication=database` startup message.
async fn send_startup(stream: &mut PgStream<PgIo>, cfg: &ReplCfg) -> Result<()> {
  let mut param = StartupParamBuilder::new();
  param.insert("user", cfg.user.as_str())?;
  param.insert("database", cfg.database.as_str())?;
  param.insert("replication", "database")?;
  param.insert("client_encoding", "UTF8")?;
  if let Some(name) = cfg.application_name.as_deref() {
    param.insert("application_name", name)?;
  }
  let packet = FeStartupPacket::StartupMessage {
    version: ProtocolVersion::new(3, 0),
    param: param.as_param(),
  };
  let mut out = Vec::with_capacity(128);
  packet.encode(&mut out)?;
  stream.write_raw(&out).await
}

/// Closed authentication state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthState {
  /// Waiting for the first authentication request.
  Init,
  /// `SASLInitialResponse` sent.
  SaslInitialSent,
  /// `SASLResponse` sent, waiting for the server proof.
  SaslFinalSent,
  /// Server proof verified.
  SaslVerified,
  /// `AuthenticationOk` received.
  AuthOk,
}

/// Runs `SCRAM-SHA-256` until `ReadyForQuery`.
async fn authenticate(stream: &mut PgStream<PgIo>, cfg: &ReplCfg) -> Result<i32> {
  let mut exchange: Option<ClientExchange> = None;
  let mut process_id = 0i32;
  let mut out = Vec::with_capacity(128);
  let mut state = AuthState::Init;

  loop {
    let Some(frame) = stream.read_frame().await? else {
      return Err(Error::UnexpectedEof);
    };
    if matches!(frame.tag, b'S' | b'N' | b'A') {
      continue;
    }
    // Only messages that produce a response are copied; the skips above keep
    // their borrowed payload.
    let tag = frame.tag;
    let body = frame.body.to_vec();
    match tag {
      b'R' => {
        if body.len() < 4 {
          return Err(Error::UnexpectedEof);
        }
        match BeMessage::parse_body(b'R', &body).map_err(ProtoError::from)? {
          BeMessage::AuthenticationOk => {
            // A SASL exchange that never reached the server-final proof must
            // not be accepted: `AuthenticationOk` alone would let a malicious
            // publisher skip mutual authentication.
            match state {
              AuthState::Init if !cfg.require_scram => state = AuthState::AuthOk,
              AuthState::Init => {
                return Err(Error::ReplRejected(
                  "server sent AuthenticationOk without SCRAM authentication".to_owned(),
                ));
              }
              AuthState::SaslVerified => state = AuthState::AuthOk,
              _ => {
                return Err(Error::ReplRejected(
                  "server sent AuthenticationOk before SCRAM verification".to_owned(),
                ));
              }
            }
          }
          BeMessage::AuthenticationSasl { method_li } => {
            if state != AuthState::Init {
              return Err(Error::ReplRejected(
                "server repeated the SASL mechanism list".to_owned(),
              ));
            }
            if !method_li.iter().any(|&method| method == SCRAM_SHA_256) {
              return Err(Error::ReplRejected(
                "server does not offer SCRAM-SHA-256".to_owned(),
              ));
            }
            let client = ClientExchange::new(cfg.user.as_str(), cfg.password.as_str())?;
            let first = client.first();
            send_fe(
              stream,
              &mut out,
              &FeMessage::SaslInitialResponse(SaslInitialResponse {
                mechanism: SCRAM_SHA_256,
                data: Some(first.as_bytes()),
              }),
            )
            .await?;
            exchange = Some(client);
            state = AuthState::SaslInitialSent;
          }
          BeMessage::AuthenticationSaslContinue { data } => {
            if state != AuthState::SaslInitialSent {
              return Err(Error::ReplRejected(
                "server sent an unexpected SASL challenge".to_owned(),
              ));
            }
            let server_first = decode_utf8(data)?;
            let client = exchange.as_mut().ok_or(Error::ReplUnexpectedTag(b'R'))?;
            let final_msg = client.final_message(server_first)?;
            send_fe(
              stream,
              &mut out,
              &FeMessage::SaslResponse(SaslResponse {
                data: final_msg.as_bytes(),
              }),
            )
            .await?;
            state = AuthState::SaslFinalSent;
          }
          BeMessage::AuthenticationSaslFinal { data } => {
            if state != AuthState::SaslFinalSent {
              return Err(Error::ReplRejected(
                "server sent an unexpected SASL verifier".to_owned(),
              ));
            }
            let server_final = decode_utf8(data)?;
            let client = exchange.as_mut().ok_or(Error::ReplUnexpectedTag(b'R'))?;
            client.verify_server_final(server_final)?;
            state = AuthState::SaslVerified;
          }
          _ => {
            return Err(Error::ReplRejected(
              "unsupported authentication request".to_owned(),
            ));
          }
        }
      }
      b'E' => {
        let message = error_message(&body)?;
        return Err(Error::ReplRejected(message.to_owned()));
      }
      b'K' => {
        if state != AuthState::AuthOk {
          return Err(Error::ReplRejected(
            "server sent BackendKeyData before AuthenticationOk".to_owned(),
          ));
        }
        let BeMessage::BackendKeyData {
          process_id: pid, ..
        } = BeMessage::parse_body(b'K', &body).map_err(ProtoError::from)?
        else {
          return Err(Error::ReplUnexpectedTag(b'K'));
        };
        process_id = pid;
      }
      b'Z' => {
        if state != AuthState::AuthOk {
          return Err(Error::ReplRejected(
            "server sent ReadyForQuery before AuthenticationOk".to_owned(),
          ));
        }
        let BeMessage::ReadyForQuery { .. } =
          BeMessage::parse_body(b'Z', &body).map_err(ProtoError::from)?
        else {
          return Err(Error::ReplUnexpectedTag(b'Z'));
        };
        break;
      }
      tag => return Err(Error::ReplUnexpectedTag(tag)),
    }
  }
  Ok(process_id)
}

/// Encodes and writes one frontend message through the frame channel.
async fn send_fe(
  stream: &mut PgStream<PgIo>,
  out: &mut Vec<u8>,
  msg: &FeMessage<'_>,
) -> Result<()> {
  out.clear();
  msg.encode(out)?;
  // `FeMessage::encode` writes the tag, the length field and the body.
  stream.write_frame(out[0], &out[FRAME_HEADER_LEN..]).await?;
  stream.flush().await
}

/// Extracts the primary `M` field of an `ErrorResponse` body.
fn error_message(body: &[u8]) -> Result<&str> {
  let BeMessage::ErrorResponse(err) =
    BeMessage::parse_body(b'E', body).map_err(ProtoError::from)?
  else {
    return Err(Error::ReplUnexpectedTag(b'E'));
  };
  if err.message.is_empty() {
    return Err(Error::Proto(ProtoError::BadValue("error message")));
  }
  Ok(err.message)
}

/// Decodes a UTF-8 frame field into a protocol error.
fn decode_utf8(bytes: &[u8]) -> Result<&str> {
  from_utf8(bytes).map_err(|err| Error::Proto(ProtoError::Utf8(err)))
}
