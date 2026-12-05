//! End-to-end PostgreSQL wire tests against a lightweight mock responder.

use std::{borrow::Cow, io, net::Ipv4Addr, str::from_utf8};

use anydb_base::SqlType;
use anydb_cli::{
  cfg::SslMode,
  cli::configure_cmd,
  error::Error as CliError,
  wire::{ClientCfg, PgClient},
};
use anydb_net::{TlsAcceptorSlot, TlsMode, TlsSource};
use anydb_pg_net::{Conn, Error as NetError, Incoming, Listener, NetCfg};
use anydb_pg_proto::{
  BeMessage, ErrorResponse, FieldDescription, FormatCode, SCRAM_SHA_256, ServerExchange,
  ServerSecret, SqlState, TransactionStatus, md5_password,
};
use clap_args::clap::{ArgMatches, Command};
use hio::net::current_net_core;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value};

/// Authentication policy of the mock responder.
#[derive(Clone, Copy)]
enum Auth {
  /// Cleartext password.
  Cleartext,
  /// Legacy MD5 password.
  Md5,
  /// SCRAM-SHA-256.
  Scram,
}

/// Startup parameters a test expects the client to send.
struct StartupExpect {
  /// Login role.
  user: &'static str,
  /// Tenant hint.
  tenant: Option<&'static str>,
  /// Keyspace hint.
  keyspace: Option<&'static str>,
}

fn to_io(error: CliError) -> io::Error {
  io::Error::other(error.to_string())
}

fn parse(arg_li: Vec<String>) -> ArgMatches {
  let mut full = vec![String::from("anydb")];
  full.extend(arg_li);
  configure_cmd(Command::new("anydb"))
    .try_get_matches_from(full)
    .expect("arguments parse")
}

fn base_arg_li(port: u16, tail: &[&str]) -> Vec<String> {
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

async fn send_be(conn: &mut Conn, message: BeMessage<'_>) -> io::Result<()> {
  let mut buffer = Vec::new();
  message
    .encode(&mut buffer)
    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  conn.write_frame(buffer[0], &buffer[5..]).await?;
  conn.flush().await?;
  Ok(())
}

async fn next_frame(conn: &mut Conn) -> io::Result<(u8, Vec<u8>)> {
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

fn sasl_initial(body: &[u8]) -> io::Result<&[u8]> {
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

async fn serve(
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

async fn respond(conn: &mut Conn, sql: &str) -> io::Result<()> {
  if sql.starts_with("SELECT") {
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
      send_be(conn, BeMessage::CommandComplete { tag: "SELECT 1" }).await?;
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
      send_be(conn, BeMessage::CommandComplete { tag: "SELECT 1" }).await?;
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
      send_be(conn, BeMessage::CommandComplete { tag: "SELECT 1" }).await?;
    }
  } else if sql.starts_with("CREATE TENANT") {
    send_be(
      conn,
      BeMessage::CommandComplete {
        tag: "CREATE TENANT",
      },
    )
    .await?;
  } else {
    send_be(conn, BeMessage::CommandComplete { tag: "OK" }).await?;
  }
  send_be(
    conn,
    BeMessage::ReadyForQuery {
      status: TransactionStatus::Idle,
    },
  )
  .await
}

fn listener() -> io::Result<(Listener, u16)> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let port = listener.tcp_addr()?.port();
  Ok((listener, port))
}

/// Binds a loopback listener that rejects every plaintext startup with `28000`.
fn tls_listener() -> io::Result<(Listener, u16)> {
  let cert = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/tls_cert.pem");
  let key = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/tls_key.pem");
  let slot =
    TlsAcceptorSlot::with_pool(TlsSource::pem(cert, key), current_net_core().shared_pool())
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

async fn accept_one(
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

#[hio::test]
async fn shell_select_round_trip_over_cleartext() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(listener, Auth::Cleartext, None, None, None);
  let client = async move {
    let arg_li = base_arg_li(port, &["--format", "json", "shell", "-c", "SELECT 1"]);
    let matches = parse(arg_li);
    let mut out = Vec::new();
    anydb_cli::run(&matches, &mut out).await.map_err(to_io)?;
    Ok::<_, io::Error>(out)
  };
  let (_, out) = hio::try_join(server, client).await?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  let value: Value =
    sonic_rs::from_str(&text).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  let array = value.as_array().expect("JSON array");
  assert_eq!(array.len(), 1);
  let row = array.iter().next().expect("one row");
  assert_eq!(row.get("?column?").and_then(|item| item.as_u64()), Some(1));
  Ok(())
}

#[hio::test]
async fn billing_current_round_trip_over_scram() -> io::Result<()> {
  let (listener, port) = listener()?;
  let expected = "SELECT * FROM pg_billing_current ORDER BY tenant_id, db_id LIMIT 100";
  let server = accept_one(listener, Auth::Scram, Some(expected), None, None);
  let client = async move {
    let arg_li = base_arg_li(port, &["--format", "json", "billing", "current"]);
    let matches = parse(arg_li);
    let mut out = Vec::new();
    anydb_cli::run(&matches, &mut out).await.map_err(to_io)?;
    Ok::<_, io::Error>(out)
  };
  let (_, out) = hio::try_join(server, client).await?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  assert!(
    text.contains("\"tenant_id\":1"),
    "unexpected output: {text}"
  );
  assert!(
    text.contains("\"storage_gb_month\":0.5"),
    "unexpected output: {text}"
  );
  Ok(())
}

#[hio::test]
async fn tenant_create_generates_expected_ddl() -> io::Result<()> {
  let (listener, port) = listener()?;
  let expected = "CREATE TENANT \"acme\" WITH (statement_timeout = 5000)";
  let server = accept_one(listener, Auth::Cleartext, Some(expected), None, None);
  let client = async move {
    let arg_li = base_arg_li(
      port,
      &[
        "--format",
        "table",
        "tenant",
        "create",
        "acme",
        "--statement-timeout",
        "5s",
      ],
    );
    let matches = parse(arg_li);
    let mut out = Vec::new();
    anydb_cli::run(&matches, &mut out).await.map_err(to_io)?;
    Ok::<_, io::Error>(out)
  };
  let (_, out) = hio::try_join(server, client).await?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  assert!(text.contains("CREATE TENANT"), "unexpected output: {text}");
  Ok(())
}

#[hio::test]
async fn privilege_denied_is_surfaced() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(
    listener,
    Auth::Cleartext,
    None,
    Some(SqlState::INSUFFICIENT_PRIVILEGE),
    None,
  );
  let client = async move {
    let arg_li = base_arg_li(
      port,
      &["database", "alter", "app", "--statement-timeout", "10m"],
    );
    let matches = parse(arg_li);
    let mut out = Vec::new();
    let result = anydb_cli::run(&matches, &mut out).await;
    let error = result.expect_err("statement must fail");
    assert!(error.is_privilege_denied(), "unexpected error: {error}");
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn shell_select_round_trip_over_md5() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(listener, Auth::Md5, None, None, None);
  let client = async move {
    let arg_li = base_arg_li(port, &["--format", "json", "shell", "-c", "SELECT 1"]);
    let matches = parse(arg_li);
    let mut out = Vec::new();
    anydb_cli::run(&matches, &mut out).await.map_err(to_io)?;
    Ok::<_, io::Error>(out)
  };
  let (_, out) = hio::try_join(server, client).await?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  assert!(text.contains("\"?column?\""), "unexpected output: {text}");
  Ok(())
}

#[hio::test]
async fn tenant_and_keyspace_reach_the_startup_packet() -> io::Result<()> {
  let (listener, port) = listener()?;
  let expect = StartupExpect {
    user: "alice",
    tenant: Some("acme"),
    keyspace: Some("ks_one"),
  };
  let server = accept_one(
    listener,
    Auth::Cleartext,
    Some("SELECT 1"),
    None,
    Some(expect),
  );
  let client = async move {
    let arg_li = base_arg_li(
      port,
      &[
        "--tenant",
        "acme",
        "--keyspace",
        "ks_one",
        "shell",
        "-c",
        "SELECT 1",
      ],
    );
    let matches = parse(arg_li);
    let mut out = Vec::new();
    anydb_cli::run(&matches, &mut out).await.map_err(to_io)?;
    Ok::<_, io::Error>(out)
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn connection_stays_usable_after_an_error_response() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(listener, Auth::Cleartext, None, None, None);
  let client = async move {
    let cfg = ClientCfg {
      host: String::from("127.0.0.1"),
      port,
      user: String::from("alice"),
      password: String::from("secret"),
      database: None,
      tenant: None,
      keyspace: None,
      application_name: String::from("anydb_test"),
      ssl: SslMode::Disable,
    };
    let mut client = PgClient::connect(&cfg).await.map_err(to_io)?;
    let first = client.query("SELECT 1").await.map_err(to_io)?;
    assert_eq!(first.row_cnt(), 1);
    assert!(client.query("FAIL").await.is_err());
    let third = client.query("SELECT 1").await.map_err(to_io)?;
    assert_eq!(third.row_cnt(), 1);
    client.close().await;
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn hash_page_error_drains_to_ready_for_query() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(listener, Auth::Cleartext, None, None, None);
  let client = async move {
    let cfg = ClientCfg {
      host: String::from("127.0.0.1"),
      port,
      user: String::from("alice"),
      password: String::from("secret"),
      database: None,
      tenant: None,
      keyspace: None,
      application_name: String::from("anydb_test"),
      ssl: SslMode::Disable,
    };
    let mut client = PgClient::connect(&cfg).await.map_err(to_io)?;
    let pk_name_li = [String::from("id")];
    let error = client
      .hash_page("SELECT 1", &pk_name_li)
      .await
      .expect_err("missing primary key must fail");
    assert!(error.to_string().contains("not selected"), "{error}");
    // The error path must leave the stream synchronized.
    let set = client.query("SELECT 1").await.map_err(to_io)?;
    assert_eq!(set.row_cnt(), 1);
    client.close().await;
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn allow_mode_retries_plaintext_rejection_over_tls() -> io::Result<()> {
  let (listener, port) = tls_listener()?;
  let server = async move {
    match listener.accept().await {
      Err(error @ NetError::TlsRequired) => {
        assert_eq!(error.sqlstate(), Some("28000"));
      }
      _ => {
        return Err(io::Error::other(
          "the first attempt must be a rejected plaintext startup",
        ));
      }
    }
    let Incoming::Conn(conn) = listener.accept().await? else {
      return Err(io::Error::other("cancel request instead of the TLS retry"));
    };
    serve(*conn, Auth::Cleartext, None, None, None).await
  };
  let client = async move {
    let cfg = ClientCfg {
      host: String::from("127.0.0.1"),
      port,
      user: String::from("alice"),
      password: String::from("secret"),
      database: None,
      tenant: None,
      keyspace: None,
      application_name: String::from("anydb_test"),
      ssl: SslMode::Allow,
    };
    let mut client = PgClient::connect(&cfg).await.map_err(to_io)?;
    let set = client.query("SELECT 1").await.map_err(to_io)?;
    assert_eq!(set.row_cnt(), 1);
    client.close().await;
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn scram_without_sasl_final_is_rejected() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(mut conn) = listener.accept().await? else {
      return Err(io::Error::other("cancel request instead of a connection"));
    };
    let _ = conn.read_startup().await?;
    let secret = ServerSecret::from_password(b"secret", b"0123456789abcdef", 4_096)
      .map_err(|error| io::Error::other(error.to_string()))?;
    send_be(
      &mut conn,
      BeMessage::AuthenticationSasl {
        method_li: Cow::Borrowed(&[SCRAM_SHA_256][..]),
      },
    )
    .await?;
    let (tag, body) = next_frame(&mut conn).await?;
    if tag != b'p' {
      return Err(io::Error::other("expected SASL initial response"));
    }
    let data = sasl_initial(&body)?;
    let client_first =
      from_utf8(data).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let mut exchange = ServerExchange::new(&secret, [9_u8; 18]);
    let server_first = exchange
      .client_first(client_first)
      .map_err(|error| io::Error::other(error.to_string()))?;
    send_be(
      &mut conn,
      BeMessage::AuthenticationSaslContinue {
        data: server_first.as_bytes(),
      },
    )
    .await?;
    let (tag, body) = next_frame(&mut conn).await?;
    if tag != b'p' {
      return Err(io::Error::other("expected SASL response"));
    }
    let client_final =
      from_utf8(&body).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let _ = exchange
      .client_final(client_final)
      .map_err(|error| io::Error::other(error.to_string()))?;
    // Skip AuthenticationSaslFinal to simulate a peer that never proved it
    // knows the server key.
    send_be(&mut conn, BeMessage::AuthenticationOk).await
  };
  let client = async move {
    let cfg = ClientCfg {
      host: String::from("127.0.0.1"),
      port,
      user: String::from("alice"),
      password: String::from("secret"),
      database: None,
      tenant: None,
      keyspace: None,
      application_name: String::from("anydb_test"),
      ssl: SslMode::Disable,
    };
    let error = PgClient::connect(&cfg)
      .await
      .expect_err("a skipped SASL final must be rejected");
    assert!(error.to_string().contains("SASL"), "{error}");
    Ok::<(), io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn short_backend_key_secret_is_rejected() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(mut conn) = listener.accept().await? else {
      return Err(io::Error::other("cancel request instead of a connection"));
    };
    let _ = conn.read_startup().await?;
    send_be(&mut conn, BeMessage::AuthenticationOk).await?;
    // Encode the invalid one-byte secret by hand: the shared encoder rejects it.
    let mut body = Vec::with_capacity(5);
    body.extend_from_slice(&7_i32.to_be_bytes());
    body.push(1);
    conn.write_frame(b'K', &body).await?;
    send_be(
      &mut conn,
      BeMessage::ReadyForQuery {
        status: TransactionStatus::Idle,
      },
    )
    .await
  };
  let client = async move {
    let cfg = ClientCfg {
      host: String::from("127.0.0.1"),
      port,
      user: String::from("alice"),
      password: String::from("secret"),
      database: None,
      tenant: None,
      keyspace: None,
      application_name: String::from("anydb_test"),
      ssl: SslMode::Disable,
    };
    let error = PgClient::connect(&cfg)
      .await
      .expect_err("a one-byte cancel secret must be rejected");
    assert!(error.to_string().contains("backend key secret"), "{error}");
    Ok::<(), io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn target_compound_user_drops_the_inherited_tenant() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(source) = listener.accept().await? else {
      return Err(io::Error::other("cancel request instead of a connection"));
    };
    let source_expect = StartupExpect {
      user: "alice@acme",
      tenant: Some("acme"),
      keyspace: None,
    };
    let source_task = hio::spawn_local(serve(
      *source,
      Auth::Cleartext,
      None,
      None,
      Some(source_expect),
    ));
    let Incoming::Conn(target) = listener.accept().await? else {
      return Err(io::Error::other("cancel request instead of a connection"));
    };
    let target_expect = StartupExpect {
      user: "bob@other",
      tenant: None,
      keyspace: None,
    };
    serve(*target, Auth::Cleartext, None, None, Some(target_expect)).await?;
    source_task.await.expect("join source")?;
    Ok(())
  };
  let client = async move {
    let arg_li = vec![
      String::from("--host"),
      String::from("127.0.0.1"),
      String::from("--port"),
      port.to_string(),
      String::from("--user"),
      String::from("alice@acme"),
      String::from("--tenant"),
      String::from("acme"),
      String::from("--password"),
      String::from("secret"),
      String::from("--sslmode"),
      String::from("disable"),
      String::from("--format"),
      String::from("json"),
      String::from("repl"),
      String::from("verify-sync"),
      String::from("--table"),
      String::from("public.t"),
      String::from("--pk"),
      String::from("id"),
      String::from("--target-host"),
      String::from("127.0.0.1"),
      String::from("--target-user"),
      String::from("bob@other"),
      String::from("--target-port"),
      port.to_string(),
    ];
    let matches = parse(arg_li);
    let mut out = Vec::new();
    anydb_cli::run(&matches, &mut out).await.map_err(to_io)?;
    Ok::<_, io::Error>(out)
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn verify_sync_matches_two_connections() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(source) = listener.accept().await? else {
      return Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "cancel request instead of a connection",
      ));
    };
    let source_task = hio::spawn_local(serve(*source, Auth::Cleartext, None, None, None));
    let Incoming::Conn(target) = listener.accept().await? else {
      return Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "cancel request instead of a connection",
      ));
    };
    serve(*target, Auth::Cleartext, None, None, None).await?;
    source_task.await.expect("join source")?;
    Ok(())
  };
  let client = async move {
    let port_text = port.to_string();
    let mut arg_li = base_arg_li(
      port,
      &[
        "--format",
        "json",
        "repl",
        "verify-sync",
        "--table",
        "public.t",
        "--pk",
        "id",
        "--chunk",
        "10",
        "--target-host",
        "127.0.0.1",
      ],
    );
    arg_li.push(String::from("--target-port"));
    arg_li.push(port_text);
    let matches = parse(arg_li);
    let mut out = Vec::new();
    anydb_cli::run(&matches, &mut out).await.map_err(to_io)?;
    Ok::<_, io::Error>(out)
  };
  let (_, out) = hio::try_join(server, client).await?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  assert!(text.contains("\"match\""), "unexpected output: {text}");
  Ok(())
}
