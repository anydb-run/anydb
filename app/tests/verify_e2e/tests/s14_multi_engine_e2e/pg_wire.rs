//! Synchronous PostgreSQL v3 wire client for the `S14` live multi-engine E2E suite.

use core::fmt::Display;
use std::{
  io::{Read, Write},
  net::{SocketAddr, TcpStream},
  str::from_utf8,
  time::Duration,
};

use anydb_pg_proto::{
  BeMessage, ClientExchange, ErrorResponse, FeMessage, FeStartupPacket, ProtocolVersion,
  SCRAM_SHA_256, SaslInitialResponse, SaslResponse, ScramError, ServerExchange, ServerSecret,
  StartupParamBuilder,
};

/// Budget for dialing a freshly booted node listener.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Budget for one startup, query or termination round trip.
const IO_TIMEOUT: Duration = Duration::from_secs(20);

fn err_str(err: impl Display) -> String {
  err.to_string()
}

fn error_text(err: &ErrorResponse<'_>) -> String {
  format!("{}: {}", err.sqlstate.as_str(), err.message)
}

fn fe_frame(message: &FeMessage<'_>) -> Result<Vec<u8>, String> {
  let mut out = Vec::new();
  message.encode(&mut out).map_err(err_str)?;
  Ok(out)
}

/// Reads one backend frame as `(tag, body)`.
fn read_frame(stream: &mut TcpStream) -> Result<(u8, Vec<u8>), String> {
  let mut head = [0_u8; 5];
  stream.read_exact(&mut head).map_err(err_str)?;
  let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]);
  let body_len = len
    .checked_sub(4)
    .ok_or_else(|| format!("pg wire frame length {len} is shorter than its header"))?;
  let mut body = vec![0_u8; usize::try_from(body_len).map_err(err_str)?];
  stream.read_exact(&mut body).map_err(err_str)?;
  Ok((head[0], body))
}

/// One authenticated simple-query connection to a live node PostgreSQL listener.
pub(crate) struct PgConn {
  stream: TcpStream,
  closed: bool,
}

impl PgConn {
  /// Dials `addr` and authenticates with SCRAM-SHA-256 up to the first `ReadyForQuery`.
  pub(crate) fn connect(
    addr: SocketAddr,
    user: &str,
    password: &str,
    database: &str,
  ) -> Result<Self, String> {
    let mut stream = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
      .map_err(|err| format!("dial {addr}: {err}"))?;
    stream.set_read_timeout(Some(IO_TIMEOUT)).map_err(err_str)?;
    stream
      .set_write_timeout(Some(IO_TIMEOUT))
      .map_err(err_str)?;
    stream.set_nodelay(true).map_err(err_str)?;
    let mut builder = StartupParamBuilder::new();
    builder.insert("user", user).map_err(err_str)?;
    builder.insert("database", database).map_err(err_str)?;
    builder
      .insert("application_name", "s14_e2e")
      .map_err(err_str)?;
    let mut out = Vec::new();
    FeStartupPacket::StartupMessage {
      version: ProtocolVersion::new(3, 0),
      param: builder.as_param(),
    }
    .encode(&mut out)
    .map_err(err_str)?;
    stream.write_all(&out).map_err(err_str)?;

    let mut exchange: Option<ClientExchange> = None;
    let mut authenticated = false;
    loop {
      let (tag, body) = read_frame(&mut stream)?;
      let mut outgoing: Option<Vec<u8>> = None;
      match BeMessage::parse_body(tag, &body).map_err(err_str)? {
        BeMessage::AuthenticationOk => authenticated = true,
        BeMessage::AuthenticationSasl { method_li } => {
          if !method_li.contains(&SCRAM_SHA_256) {
            return Err(String::from("server offered no SCRAM-SHA-256"));
          }
          let client = ClientExchange::new(user, password).map_err(err_str)?;
          let first = client.first();
          outgoing = Some(fe_frame(&FeMessage::SaslInitialResponse(
            SaslInitialResponse {
              mechanism: SCRAM_SHA_256,
              data: Some(first.as_bytes()),
            },
          ))?);
          exchange = Some(client);
        }
        BeMessage::AuthenticationSaslContinue { data } => {
          let challenge = from_utf8(data).map_err(err_str)?;
          let client = exchange
            .as_mut()
            .ok_or_else(|| String::from("unexpected SASL continuation"))?;
          let final_message = client.final_message(challenge).map_err(err_str)?;
          outgoing = Some(fe_frame(&FeMessage::SaslResponse(SaslResponse {
            data: final_message.as_bytes(),
          }))?);
        }
        BeMessage::AuthenticationSaslFinal { data } => {
          let verifier = from_utf8(data).map_err(err_str)?;
          exchange
            .as_mut()
            .ok_or_else(|| String::from("unexpected SASL completion"))?
            .verify_server_final(verifier)
            .map_err(err_str)?;
        }
        BeMessage::ErrorResponse(err) => return Err(error_text(&err)),
        BeMessage::ReadyForQuery { .. } => break,
        _ => {}
      }
      if let Some(payload) = outgoing {
        stream.write_all(&payload).map_err(err_str)?;
        stream.flush().map_err(err_str)?;
      }
    }
    if !authenticated {
      return Err(String::from("authentication did not complete"));
    }
    Ok(Self {
      stream,
      closed: false,
    })
  }

  /// Runs one simple query and returns every data row as text cells.
  pub(crate) fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
    let payload = fe_frame(&FeMessage::Query { query: sql })?;
    self.stream.write_all(&payload).map_err(err_str)?;
    self.stream.flush().map_err(err_str)?;
    let mut rows = Vec::new();
    let mut failure: Option<String> = None;
    loop {
      let (tag, body) = read_frame(&mut self.stream)?;
      match BeMessage::parse_body(tag, &body).map_err(err_str)? {
        BeMessage::DataRow(field_li) => rows.push(
          field_li
            .iter()
            .map(|cell| cell.map(|raw| String::from_utf8_lossy(raw).into_owned()))
            .collect(),
        ),
        BeMessage::ErrorResponse(err) => failure = Some(error_text(&err)),
        BeMessage::ReadyForQuery { .. } => break,
        _ => {}
      }
    }
    match failure {
      Some(err) => Err(err),
      None => Ok(rows),
    }
  }

  /// Runs one scalar query and returns the first cell of the first row.
  pub(crate) fn scalar(&mut self, sql: &str) -> Result<Option<String>, String> {
    let rows = self.query(sql)?;
    Ok(
      rows
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .flatten(),
    )
  }

  /// Sends `Terminate` and closes the connection.
  pub(crate) fn close(mut self) -> Result<(), String> {
    self.send_terminate()
  }

  fn send_terminate(&mut self) -> Result<(), String> {
    if self.closed {
      return Ok(());
    }
    self.closed = true;
    let payload = fe_frame(&FeMessage::Terminate)?;
    self.stream.write_all(&payload).map_err(err_str)?;
    self.stream.flush().map_err(err_str)
  }
}

impl Drop for PgConn {
  fn drop(&mut self) {
    let _ = self.send_terminate();
  }
}

fn scram_roundtrip(parsed: &ServerSecret, user: &str, pass: &str) -> Result<(), ScramError> {
  let mut srv = ServerExchange::random(parsed)?;
  let mut cli = ClientExchange::new(user, pass)?;
  let s1 = srv.client_first(&cli.first())?;
  let c2 = cli.final_message(&s1)?;
  let s2 = srv.client_final(&c2)?;
  cli.verify_server_final(&s2)
}

/// Validates a stored `SCRAM-SHA-256` verifier against `good_pass` and rejected candidates.
pub(crate) fn assert_scram_verifier(
  secret: &[u8],
  user: &str,
  good_pass: &str,
  bad_passes: &[&str],
) -> Result<(), String> {
  if secret == good_pass.as_bytes() {
    return Err(String::from(
      "SCRAM verifier must not store plaintext password",
    ));
  }
  let verifier = from_utf8(secret).map_err(|err| format!("PG verifier utf8: {err}"))?;
  if !verifier.starts_with("SCRAM-SHA-256$") {
    return Err(format!("expected SCRAM-SHA-256$ verifier, got {verifier}"));
  }
  let parsed = ServerSecret::parse(verifier).map_err(err_str)?;
  if parsed.encode() != verifier {
    return Err(format!("non-canonical SCRAM-SHA-256 verifier: {verifier}"));
  }
  scram_roundtrip(&parsed, user, good_pass).map_err(err_str)?;
  for bad in bad_passes {
    match scram_roundtrip(&parsed, user, bad) {
      Err(ScramError::AuthFailed) => {}
      other => {
        return Err(format!(
          "expected AuthFailed for rejected password, got {other:?}"
        ));
      }
    }
  }
  Ok(())
}
