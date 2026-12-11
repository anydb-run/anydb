//! Mock PostgreSQL responder and argument helpers shared by the wire suites.

use std::{borrow::Cow, io, net::Ipv4Addr, str::from_utf8};

use anydb_base::SqlType;
use anydb_cli::{cli::configure_cmd, error::Error as CliError};
use anydb_net::{TlsAcceptorSlot, TlsMode, TlsSource};
use anydb_pg_net::{Conn, Incoming, Listener, NetCfg};
use anydb_pg_proto::{
  BeMessage, ErrorResponse, FieldDescription, FormatCode, SCRAM_SHA_256, ServerExchange,
  ServerSecret, SqlState, TransactionStatus, md5_password,
};
use clap_args::clap::{ArgMatches, Command};
use hio::net::current_net_core;

/// Authentication policy of the mock responder.
#[derive(Clone, Copy)]
pub(crate) enum Auth {
  /// Cleartext password.
  Cleartext,
  /// MD5 password challenge.
  Md5,
  /// SCRAM-SHA-256.
  Scram,
}

/// Startup parameters a test expects the client to send.
pub(crate) struct StartupExpect {
  /// Login role.
  pub(crate) user: &'static str,
  /// Tenant hint.
  pub(crate) tenant: Option<&'static str>,
  /// Keyspace hint.
  pub(crate) keyspace: Option<&'static str>,
}

pub(crate) fn to_io(error: CliError) -> io::Error {
  io::Error::other(error.to_string())
}

pub(crate) fn parse(arg_li: Vec<String>) -> ArgMatches {
  let mut full = vec![String::from("anydb")];
  full.extend(arg_li);
  configure_cmd(Command::new("anydb"))
    .try_get_matches_from(full)
    .expect("arguments parse")
}

pub(crate) fn base_arg_li(port: u16, tail: &[&str]) -> Vec<String> {
  let mut out = vec![
    String::from("--host"),
    String::from("127.0.0.1"),
    String::from("--port"),
    port.to_string(),
    String::from("--user"),
    String::from("alice"),
    String::from("--password"),
    String::from("secret"),
    String::from("--sslmode"),
    String::from("disable"),
  ];
  out.extend(tail.iter().map(|value| String::from(*value)));
  out
}

pub(crate) async fn send_be(conn: &mut Conn, message: BeMessage<'_>) -> io::Result<()> {
  let mut buffer = Vec::new();
  message
    .encode(&mut buffer)
    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  conn.write_frame(buffer[0], &buffer[5..]).await?;
  conn.flush().await?;
  Ok(())
}

pub(crate) async fn next_frame(conn: &mut Conn) -> io::Result<(u8, Vec<u8>)> {
  match conn.read_frame().await? {
    Some(frame) => Ok((frame.tag, frame.body.to_vec())),
    None => Err(io::Error::new(
      io::ErrorKind::UnexpectedEof,
      "client closed early",
    )),
  }
}

async fn authenticate(conn: &mut Conn, auth: Auth) -> io::Result<()> {
  match auth {
    Auth::Cleartext => {
      send_be(conn, BeMessage::AuthenticationCleartextPassword).await?;
      let (tag, body) = next_frame(conn).await?;
      if tag != b'p' || body != b"secret\0" {
        return Err(io::Error::new(
          io::ErrorKind::PermissionDenied,
          "bad cleartext password",
        ));
      }
      send_be(conn, BeMessage::AuthenticationOk).await?;
    }
    Auth::Md5 => {
      let salt = [7_u8, 8, 9, 10];
      send_be(conn, BeMessage::AuthenticationMd5Password { salt }).await?;
      let (tag, body) = next_frame(conn).await?;
      let expected = md5_password(b"secret", "alice", salt);
      let mut want = expected.as_bytes().to_vec();
      want.push(0);
      if tag != b'p' || body != want {
        return Err(io::Error::new(
          io::ErrorKind::PermissionDenied,
          "bad MD5 password response",
        ));
      }
      send_be(conn, BeMessage::AuthenticationOk).await?;
    }
    Auth::Scram => {
      let secret =
        ServerSecret::from_password(b"secret", b"0123456789abcdef", 4_096).expect("SCRAM verifier");
      send_be(
        conn,
        BeMessage::AuthenticationSasl {
          method_li: Cow::Borrowed(&[SCRAM_SHA_256][..]),
        },
      )
      .await?;
      let (tag, body) = next_frame(conn).await?;
      if tag != b'p' {
        return Err(io::Error::new(
          io::ErrorKind::InvalidData,
          "expected SASL initial response",
        ));
      }
      let data = sasl_initial(&body)?;
      let client_first =
        from_utf8(data).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
      let mut exchange = ServerExchange::new(&secret, [9_u8; 18]);
      let server_first = exchange
        .client_first(client_first)
        .map_err(|error| io::Error::new(io::ErrorKind::PermissionDenied, error))?;
      send_be(
        conn,
        BeMessage::AuthenticationSaslContinue {
          data: server_first.as_bytes(),
        },
      )
      .await?;
      let (tag, body) = next_frame(conn).await?;
      if tag != b'p' {
        return Err(io::Error::new(
          io::ErrorKind::InvalidData,
          "expected SASL response",
        ));
      }
      let client_final =
        from_utf8(&body).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
      let server_final = exchange
        .client_final(client_final)
        .map_err(|error| io::Error::new(io::ErrorKind::PermissionDenied, error))?;
      send_be(
        conn,
        BeMessage::AuthenticationSaslFinal {
          data: server_final.as_bytes(),
        },
      )
      .await?;
      send_be(conn, BeMessage::AuthenticationOk).await?;
    }
  }
  Ok(())
}

pub(crate) fn sasl_initial(body: &[u8]) -> io::Result<&[u8]> {
  let nul = body
    .iter()
    .position(|byte| *byte == 0)
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing mechanism"))?;
  let rest = &body[nul + 1..];
  if rest.len() < 4 {
    return Err(io::Error::new(
      io::ErrorKind::InvalidData,
      "missing SASL length",
    ));
  }
  let len = i32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
  let len = usize::try_from(len)
    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad SASL length"))?;
  rest
    .get(4..4 + len)
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated SASL payload"))
}

fn check_startup(body: &[u8], expect: &StartupExpect) -> io::Result<()> {
  let text = from_utf8(body).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  let mut user = None;
  let mut tenant = None;
  let mut keyspace = None;
  let mut part_iter = text.split_terminator('\0');
  while let (Some(key), Some(value)) = (part_iter.next(), part_iter.next()) {
    match key {
      "user" => user = Some(value),
      "tenant" => tenant = Some(value),
      "keyspace" => keyspace = Some(value),
      _ => {}
    }
  }
  if user != Some(expect.user) {
    return Err(io::Error::new(
      io::ErrorKind::InvalidData,
      format!("unexpected startup user {user:?}"),
    ));
  }
  if tenant != expect.tenant {
    return Err(io::Error::new(
      io::ErrorKind::InvalidData,
      format!("unexpected startup tenant {tenant:?}"),
    ));
  }
  if keyspace != expect.keyspace {
    return Err(io::Error::new(
      io::ErrorKind::InvalidData,
      format!("unexpected startup keyspace {keyspace:?}"),
    ));
  }
  Ok(())
}

pub(crate) async fn serve(
  mut conn: Conn,
  auth: Auth,
  expect_sql: Option<&'static str>,
  error_state: Option<SqlState>,
  startup_expect: Option<StartupExpect>,
) -> io::Result<()> {
  let startup = conn.read_startup().await?;
  if let Some(expect) = startup_expect {
    check_startup(startup.body, &expect)?;
  }
  authenticate(&mut conn, auth).await?;
  send_be(
    &mut conn,
    BeMessage::ParameterStatus {
      name: "server_version",
      value: "19.0",
    },
  )
  .await?;
  send_be(
    &mut conn,
    BeMessage::BackendKeyData {
      process_id: 42,
      secret: vec![1_u8, 2, 3, 4].into(),
    },
  )
  .await?;
  send_be(
    &mut conn,
    BeMessage::ReadyForQuery {
      status: TransactionStatus::Idle,
    },
  )
  .await?;
  loop {
    let Some(frame) = conn.read_frame().await? else {
      break;
    };
    let (tag, body) = (frame.tag, frame.body.to_vec());
    match tag {
      b'Q' => {
        let raw = body.strip_suffix(&[0]).unwrap_or(&body);
        let sql =
          from_utf8(raw).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if let Some(expected) = expect_sql
          && sql != expected
        {
          return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected SQL `{sql}`"),
          ));
        }
        if sql.contains("FAIL") {
          send_be(
            &mut conn,
            BeMessage::ErrorResponse(Box::new(ErrorResponse::error(
              SqlState::UNDEFINED_TABLE,
              "mock failure",
            ))),
          )
          .await?;
          send_be(
            &mut conn,
            BeMessage::ReadyForQuery {
              status: TransactionStatus::Idle,
            },
          )
          .await?;
          continue;
        }
        if let Some(state) = error_state {
          send_be(
            &mut conn,
            BeMessage::ErrorResponse(Box::new(ErrorResponse::error(
              state,
              "requested cap exceeds the tenant ceiling",
            ))),
          )
          .await?;
          send_be(
            &mut conn,
            BeMessage::ReadyForQuery {
              status: TransactionStatus::Idle,
            },
          )
          .await?;
          continue;
        }
        respond(&mut conn, sql).await?;
      }
      b'X' => break,
      _ => {}
    }
  }
  Ok(())
}

/// Whether `sql` is empty or contains only line comments.
fn is_empty_query(sql: &str) -> bool {
  sql
    .lines()
    .all(|line| line.trim().is_empty() || line.trim().starts_with("--"))
}

/// Sends one single-column text result set.
async fn select_reply(conn: &mut Conn, tag: &str, value: &[u8]) -> io::Result<()> {
  let field_li = Cow::Owned(vec![FieldDescription::new(
    "?column?",
    SqlType::Text,
    FormatCode::Text,
  )]);
  send_be(conn, BeMessage::RowDescription(field_li)).await?;
  send_be(conn, BeMessage::DataRow(Cow::Owned(vec![Some(value)]))).await?;
  send_be(conn, BeMessage::CommandComplete { tag }).await
}

async fn respond(conn: &mut Conn, sql: &str) -> io::Result<()> {
  let sql = match sql.trim_start().strip_prefix(';') {
    Some(rest) => {
      // A leading empty statement still emits `EmptyQueryResponse` before the
      // following statement completes.
      send_be(conn, BeMessage::EmptyQueryResponse).await?;
      rest.trim_start()
    }
    None => sql,
  };
  respond_statement(conn, sql).await?;
  send_be(
    conn,
    BeMessage::ReadyForQuery {
      status: TransactionStatus::Idle,
    },
  )
  .await
}

async fn respond_statement(conn: &mut Conn, sql: &str) -> io::Result<()> {
  if is_empty_query(sql) {
    send_be(conn, BeMessage::EmptyQueryResponse).await
  } else if sql.contains("NO_TAG") {
    // Deliberately omit `CommandComplete` to exercise the incomplete reply path.
    Ok(())
  } else if sql.contains("SELECT 1; SELECT 2") {
    select_reply(conn, "SELECT 1", b"1").await?;
    select_reply(conn, "SELECT 1", b"2").await
  } else if sql.starts_with("SELECT") {
    if sql.contains("FROM \"public\".\"t\"") {
      let field_li = Cow::Owned(vec![
        FieldDescription::new("id", SqlType::Int4, FormatCode::Text),
        FieldDescription::new("val", SqlType::Text, FormatCode::Text),
      ]);
      send_be(conn, BeMessage::RowDescription(field_li)).await?;
      send_be(
        conn,
        BeMessage::DataRow(Cow::Owned(vec![
          Some(b"1".as_slice()),
          Some(b"a".as_slice()),
        ])),
      )
      .await?;
      send_be(conn, BeMessage::CommandComplete { tag: "SELECT 1" }).await
    } else if sql.contains("pg_billing_current") {
      let field_li = Cow::Owned(vec![
        FieldDescription::new("tenant_id", SqlType::Int8, FormatCode::Text),
        FieldDescription::new("db_id", SqlType::Int8, FormatCode::Text),
        FieldDescription::new("storage_gb_month", SqlType::Float8, FormatCode::Text),
      ]);
      send_be(conn, BeMessage::RowDescription(field_li)).await?;
      send_be(
        conn,
        BeMessage::DataRow(Cow::Owned(vec![
          Some(b"1".as_slice()),
          Some(b"2".as_slice()),
          Some(b"0.5".as_slice()),
        ])),
      )
      .await?;
      send_be(conn, BeMessage::CommandComplete { tag: "SELECT 1" }).await
    } else {
      let field_li = Cow::Owned(vec![FieldDescription::new(
        "?column?",
        SqlType::Int4,
        FormatCode::Text,
      )]);
      send_be(conn, BeMessage::RowDescription(field_li)).await?;
      send_be(
        conn,
        BeMessage::DataRow(Cow::Owned(vec![Some(b"1".as_slice())])),
      )
      .await?;
      send_be(conn, BeMessage::CommandComplete { tag: "SELECT 1" }).await
    }
  } else if sql.starts_with("CREATE TENANT") {
    send_be(
      conn,
      BeMessage::CommandComplete {
        tag: "CREATE TENANT",
      },
    )
    .await
  } else {
    send_be(conn, BeMessage::CommandComplete { tag: "OK" }).await
  }
}

pub(crate) fn listener() -> io::Result<(Listener, u16)> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let port = listener.tcp_addr()?.port();
  Ok((listener, port))
}

/// Binds a loopback listener that rejects every plaintext startup with `28000`.
pub(crate) fn tls_listener() -> io::Result<(Listener, u16)> {
  tls_listener_with(
    concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/tls_cert.pem"),
    concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/tls_key.pem"),
  )
}

/// Binds a loopback listener serving the given certificate and key.
pub(crate) fn tls_listener_with(cert: &str, key: &str) -> io::Result<(Listener, u16)> {
  let slot = TlsAcceptorSlot::with_pool(
    TlsSource::pem(cert.to_owned(), key.to_owned()),
    current_net_core().shared_pool(),
  )
  .map_err(|error| io::Error::other(error.to_string()))?;
  let cfg = NetCfg {
    tls: Some(slot),
    tls_mode: TlsMode::Require,
    ..NetCfg::default()
  };
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let port = listener.tcp_addr()?.port();
  Ok((listener, port))
}

pub(crate) async fn accept_one(
  listener: Listener,
  auth: Auth,
  expect_sql: Option<&'static str>,
  state: Option<SqlState>,
  startup_expect: Option<StartupExpect>,
) -> io::Result<()> {
  let Incoming::Conn(conn) = listener.accept().await? else {
    return Err(io::Error::new(
      io::ErrorKind::InvalidData,
      "cancel request instead of a connection",
    ));
  };
  serve(*conn, auth, expect_sql, state, startup_expect).await
}
