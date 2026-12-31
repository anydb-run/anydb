//! Synchronous PostgreSQL v3 wire client for the `UL1_35` cross-node drain E2E suite.

use core::fmt::Display;
use std::{
  io::{Read, Write},
  net::{SocketAddr, TcpStream},
  str::from_utf8,
  time::Duration,
};

use anydb_pg_proto::{
  BeMessage, ClientExchange, ErrorResponse, FeMessage, FeStartupPacket, ProtocolVersion,
  SCRAM_SHA_256, SaslInitialResponse, SaslResponse, StartupParamBuilder,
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

/// One authenticated simple-query connection to a cluster node.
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
      .insert("application_name", "ul1_35_e2e")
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

  /// Creates `table` with `row_cnt` durable rows and proves they are readable.
  pub(crate) fn seed_rows(&mut self, table: &str, row_cnt: usize) {
    self
      .query(&format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY, note TEXT)"
      ))
      .expect("create seeded table");
    for id in 1..=row_cnt {
      self
        .query(&format!("INSERT INTO {table} VALUES ({id}, 'note-{id}')"))
        .expect("insert seeded row");
    }
    self.assert_rows(table, row_cnt);
  }

  /// Asserts every seeded row survived a coordinated stop and full cluster reboot.
  pub(crate) fn assert_rows(&mut self, table: &str, row_cnt: usize) {
    let rows = self
      .query(&format!("SELECT id, note FROM {table} ORDER BY id"))
      .unwrap_or_else(|err| panic!("read {table}: {err}"));
    let first = rows
      .first()
      .map(|row| (row[0].as_deref(), row[1].as_deref()));
    let last = rows
      .last()
      .map(|row| (row[0].as_deref(), row[1].as_deref()));
    let last_id = row_cnt.to_string();
    let last_note = format!("note-{row_cnt}");
    assert_eq!(
      rows.len(),
      row_cnt,
      "{table} lost rows across the coordinated stop: {rows:?}"
    );
    assert_eq!(
      first,
      Some((Some("1"), Some("note-1"))),
      "{table} lost its first row"
    );
    assert_eq!(
      last,
      Some((Some(last_id.as_str()), Some(last_note.as_str()))),
      "{table} lost its last row"
    );
  }

  /// Asserts usage deltas buffered by the flush window persisted at shutdown.
  pub(crate) fn assert_usage_persisted(&mut self, min_write_cnt: i64) {
    let sum = |pg: &mut Self, sql: &str| -> i64 {
      pg.scalar(sql)
        .unwrap_or_else(|err| panic!("query {sql}: {err}"))
        .and_then(|raw| raw.parse::<i64>().ok())
        .unwrap_or_else(|| panic!("numeric value from {sql}"))
    };
    let total_bytes = sum(
      self,
      "SELECT CAST(COALESCE(SUM(total_bytes), 0) AS BIGINT) FROM pg_stat_database_usage",
    );
    assert!(
      total_bytes > 0,
      "persisted usage total_bytes must stay positive: {total_bytes}"
    );
    let write_cnt = sum(
      self,
      "SELECT CAST(COALESCE(SUM(write_row_cnt), 0) AS BIGINT) FROM pg_billing_usage_hourly",
    );
    assert!(
      write_cnt >= min_write_cnt,
      "persisted hourly write_row_cnt lost writes: {write_cnt} < {min_write_cnt}"
    );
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
