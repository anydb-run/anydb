//! Loopback logical replication client test.
//!
//! A listener plays the publisher: it accepts the `replication=database`
//! startup, runs `SCRAM-SHA-256`, sends `ReadyForQuery`, and then exchanges
//! `CopyBoth` keepalive and `XLogData` frames.

use std::{io, net::Ipv4Addr, str::from_utf8, time::Duration};

use anydb_pg_net::{Error, NetCfg};
use anydb_pg_proto::{
  PgOutputMsg, PgOutputVersion, ProtoError, ReplMsg, SCRAM_SHA_256, ServerExchange, ServerSecret,
};
use anydb_pg_repl::{PgReplClient, ReplCfg};
use anydb_pg_server::{Incoming, Listener};
use hio::current_net_core;
use hio_exec::timeout;

/// User the client authenticates as.
const USER: &str = "replicator";
/// Database requested by the client.
const DATABASE: &str = "app";
/// Password the publisher verifies.
const PASSWORD: &str = "s3cret";
/// PostgreSQL startup protocol version.
const STARTUP_CODE: u32 = 0x0003_0000;

/// Builds an authentication request body with `data` appended.
fn auth_body(code: i32, data: &[u8]) -> Vec<u8> {
  let mut body = Vec::with_capacity(4 + data.len());
  body.extend_from_slice(&code.to_be_bytes());
  body.extend_from_slice(data);
  body
}

/// Parses `SASLInitialResponse` and returns the mechanism and initial response.
fn parse_initial(body: &[u8]) -> io::Result<(&str, &str)> {
  let end = body
    .iter()
    .position(|byte| *byte == 0)
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "mechanism"))?;
  let mechanism =
    from_utf8(&body[..end]).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
  let tail = body
    .get(end + 1..)
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "mechanism"))?;
  let len_raw: [u8; 4] = tail
    .get(..4)
    .and_then(|head| head.try_into().ok())
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "initial length"))?;
  let len = usize::try_from(i32::from_be_bytes(len_raw))
    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "initial length"))?;
  let data = tail
    .get(4..4 + len)
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "initial data"))?;
  let data = from_utf8(data).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
  Ok((mechanism, data))
}

/// Converts a SCRAM failure into an IO error.
fn scram_err(err: anydb_pg_proto::ScramError) -> io::Error {
  io::Error::new(io::ErrorKind::InvalidData, err)
}

/// Converts a wire protocol failure into an IO error.
fn proto_err(err: anydb_pg_proto::PgOutputError) -> io::Error {
  io::Error::new(io::ErrorKind::InvalidData, err)
}

/// Runs the publisher side of the handshake and one replication exchange.
async fn publisher(mut conn: anydb_pg_net::Conn) -> io::Result<()> {
  let startup = conn.read_startup().await?;
  assert_eq!(startup.code, STARTUP_CODE);
  let has_replication = startup
    .body
    .windows(b"replication\0database\0".len())
    .any(|window| window == b"replication\0database\0");
  assert!(has_replication, "startup must request database replication");

  conn
    .write_frame(b'R', &auth_body(10, b"SCRAM-SHA-256\0\0"))
    .await?;
  conn.flush().await?;

  let initial = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing SASL initial response"))?;
  assert_eq!(initial.tag, b'p');
  let (mechanism, client_first) = parse_initial(initial.body)?;
  assert_eq!(mechanism, SCRAM_SHA_256);

  let secret = ServerSecret::from_password(PASSWORD.as_bytes(), b"0123456789abcdef", 4096)
    .map_err(scram_err)?;
  let mut exchange = ServerExchange::random(&secret).map_err(scram_err)?;
  let server_first = exchange.client_first(client_first).map_err(scram_err)?;
  conn
    .write_frame(b'R', &auth_body(11, server_first.as_bytes()))
    .await?;
  conn.flush().await?;

  let final_frame = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing SASL final response"))?;
  assert_eq!(final_frame.tag, b'p');
  let client_final =
    from_utf8(final_frame.body).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
  let server_final = exchange.client_final(client_final).map_err(scram_err)?;
  conn
    .write_frame(b'R', &auth_body(12, server_final.as_bytes()))
    .await?;
  conn.write_frame(b'R', &auth_body(0, &[])).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;

  let query = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing START_REPLICATION"))?;
  assert_eq!(query.tag, b'Q');
  let is_start = query
    .body
    .windows(b"START_REPLICATION".len())
    .any(|window| window == b"START_REPLICATION");
  assert!(is_start, "client must send START_REPLICATION");

  // CopyBothResponse: text format and no column formats.
  conn.write_frame(b'W', &[0, 0, 0]).await?;
  conn.flush().await?;

  let standby = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing standby status"))?;
  assert_eq!(standby.tag, b'd');
  match ReplMsg::parse(standby.body).map_err(proto_err)? {
    ReplMsg::StandbyStatusUpdate {
      write_lsn,
      flush_lsn,
      apply_lsn,
      reply_requested,
      ..
    } => {
      assert_eq!((write_lsn, flush_lsn, apply_lsn), (10, 9, 9));
      assert!(reply_requested);
    }
    _ => return Err(io::Error::other("unexpected standby frame")),
  }

  let keepalive = ReplMsg::PrimaryKeepalive {
    wal_end: 0x1_0000_0000,
    send_time: 800_000_000_000_000,
    reply_requested: false,
  };
  let mut keepalive_body = Vec::new();
  keepalive.encode(&mut keepalive_body).map_err(proto_err)?;
  conn.write_frame(b'd', &keepalive_body).await?;

  let begin = PgOutputMsg::Begin {
    final_lsn: 0x1_0000_0010,
    commit_time: 800_000_000_000_001,
    xid: 77,
  };
  let mut payload = Vec::new();
  begin
    .encode(PgOutputVersion::V1, &mut payload)
    .map_err(proto_err)?;
  let xlog = ReplMsg::XLogData {
    wal_start: 0x1_0000_0000,
    wal_end: 0x1_0000_0010,
    send_time: 800_000_000_000_002,
    data: &payload,
  };
  let mut xlog_body = Vec::new();
  xlog.encode(&mut xlog_body).map_err(proto_err)?;
  conn.write_frame(b'd', &xlog_body).await?;
  conn.flush().await?;
  Ok(())
}

#[hio::test]
async fn scram_then_copy_both_round_trip() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    match listener.accept().await {
      Ok(Incoming::Conn(conn)) => publisher(*conn).await,
      _ => Err(io::Error::other("expected a replication session")),
    }
  };

  let client = async move {
    let cfg = ReplCfg::new("127.0.0.1", addr.port(), USER, DATABASE, PASSWORD);
    let mut client = PgReplClient::connect(cfg).await?;
    client
      .start_replication("START_REPLICATION SLOT slot LOGICAL 0/0")
      .await?;

    client
      .send(&ReplMsg::StandbyStatusUpdate {
        write_lsn: 10,
        flush_lsn: 9,
        apply_lsn: 9,
        reply_time: 800_000_000_000_000,
        reply_requested: true,
      })
      .await?;
    client.flush().await?;

    match client.recv().await? {
      Some(ReplMsg::PrimaryKeepalive {
        wal_end,
        reply_requested,
        ..
      }) => {
        assert_eq!(wal_end, 0x1_0000_0000);
        assert!(!reply_requested);
      }
      _ => return Err(io::Error::other("expected keepalive")),
    }

    match client.recv().await? {
      Some(ReplMsg::XLogData { data, wal_end, .. }) => {
        assert_eq!(wal_end, 0x1_0000_0010);
        match PgOutputMsg::parse(PgOutputVersion::V1, data).map_err(proto_err)? {
          PgOutputMsg::Begin { xid, .. } => assert_eq!(xid, 77),
          _ => return Err(io::Error::other("expected Begin")),
        }
      }
      _ => return Err(io::Error::other("expected XLogData")),
    }

    client.close().await?;
    Ok(())
  };

  timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("replication exchange timed out"))??;
  Ok(())
}

/// Builds a replication error from a static test message.
fn fail(message: &str) -> Error {
  io::Error::other(message).into()
}

/// Sends `AuthenticationSASL`, reads the initial response, and returns the
/// server-first message.
async fn begin_scram(conn: &mut anydb_pg_net::Conn) -> anydb_pg_net::Result<String> {
  conn
    .write_frame(b'R', &auth_body(10, b"SCRAM-SHA-256\0\0"))
    .await?;
  conn.flush().await?;
  let initial = conn
    .read_frame()
    .await?
    .ok_or_else(|| fail("missing SASL initial response"))?;
  let (_, client_first) = parse_initial(initial.body).map_err(Error::from)?;
  let secret = ServerSecret::from_password(PASSWORD.as_bytes(), b"0123456789abcdef", 4096)
    .map_err(|err| Error::from(io::Error::new(io::ErrorKind::InvalidData, err)))?;
  let mut exchange = ServerExchange::random(&secret)
    .map_err(|err| Error::from(io::Error::new(io::ErrorKind::InvalidData, err)))?;
  exchange
    .client_first(client_first)
    .map_err(|err| Error::from(io::Error::new(io::ErrorKind::InvalidData, err)))
}

#[hio::test]
async fn authentication_ok_before_scram_final_is_rejected() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(fail("expected a replication session")),
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    let server_first = begin_scram(&mut conn).await?;
    conn
      .write_frame(b'R', &auth_body(11, server_first.as_bytes()))
      .await?;
    conn.flush().await?;
    // Drain the client-final response, then skip the server-final proof.
    let _ = conn
      .read_frame()
      .await?
      .ok_or_else(|| fail("missing SASL final response"))?;
    conn.write_frame(b'R', &auth_body(0, &[])).await?;
    conn.write_frame(b'Z', b"I").await?;
    conn.flush().await?;
    Ok::<(), Error>(())
  };

  let client = async move {
    let cfg = ReplCfg::new("127.0.0.1", addr.port(), USER, DATABASE, PASSWORD);
    match PgReplClient::connect(cfg).await {
      Err(err) => Ok(err),
      Ok(_) => Err(fail("SCRAM bypass was accepted")),
    }
  };

  let ((), client_err) = timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("SCRAM bypass test timed out"))?
  .map_err(|err| io::Error::other(err.to_string()))?;
  assert!(
    matches!(
      &client_err,
      Error::ReplRejected(msg) if msg == "server sent AuthenticationOk before SCRAM verification"
    ),
    "expected SCRAM rejection, got {client_err:?}"
  );
  Ok(())
}

#[hio::test]
async fn invalid_backend_key_secret_length_is_rejected() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(fail("expected a replication session")),
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    conn.write_frame(b'R', &auth_body(0, &[])).await?;
    // A three-byte secret is below the four-byte protocol minimum.
    let mut key = 7i32.to_be_bytes().to_vec();
    key.extend_from_slice(&[1, 2, 3]);
    conn.write_frame(b'K', &key).await?;
    conn.write_frame(b'Z', b"I").await?;
    conn.flush().await?;
    Ok::<(), Error>(())
  };

  let client = async move {
    let cfg = ReplCfg::new("127.0.0.1", addr.port(), USER, DATABASE, PASSWORD);
    match PgReplClient::connect(cfg).await {
      Err(err) => Ok(err),
      Ok(_) => Err(fail("short BackendKeyData secret was accepted")),
    }
  };

  let ((), client_err) = timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("BackendKeyData test timed out"))?
  .map_err(|err| io::Error::other(err.to_string()))?;
  assert!(
    matches!(
      client_err,
      Error::Proto(ProtoError::BadValue("backend key secret"))
    ),
    "expected short BackendKeyData secret rejection, got {client_err:?}"
  );
  Ok(())
}

async fn run_wire_rejection<F, Fut>(server_fn: F, require_scram: bool) -> io::Result<Error>
where
  F: FnOnce(anydb_pg_net::Conn) -> Fut,
  Fut: core::future::Future<Output = anydb_pg_net::Result<()>>,
{
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(fail("expected a replication session")),
    };
    server_fn(*conn).await
  };

  let client = async move {
    let cfg = ReplCfg::new("127.0.0.1", addr.port(), USER, DATABASE, PASSWORD)
      .with_require_scram(require_scram);
    match PgReplClient::connect(cfg).await {
      Err(err) => Ok(err),
      Ok(_) => Err(fail("malformed server response was accepted")),
    }
  };

  let ((), client_err) = timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("wire rejection test timed out"))?
  .map_err(|err| io::Error::other(err.to_string()))?;
  Ok(client_err)
}

#[hio::test]
async fn require_scram_rejects_authentication_ok_in_init() -> io::Result<()> {
  let err = run_wire_rejection(
    |mut conn| async move {
      conn.read_startup().await?;
      conn.write_frame(b'R', &auth_body(0, &[])).await?;
      conn.write_frame(b'Z', b"I").await?;
      conn.flush().await?;
      Ok(())
    },
    true,
  )
  .await?;
  assert!(
    matches!(
      err,
      Error::ReplRejected(ref msg) if msg == "server sent AuthenticationOk without SCRAM authentication"
    ),
    "expected SCRAM requirement rejection, got {err:?}"
  );
  Ok(())
}

#[hio::test]
async fn ready_for_query_rejects_invalid_body() -> io::Result<()> {
  for bad_ready in [b"".as_slice(), b"II".as_slice(), b"X".as_slice()] {
    let err = run_wire_rejection(
      |mut conn| async move {
        conn.read_startup().await?;
        conn.write_frame(b'R', &auth_body(0, &[])).await?;
        conn.write_frame(b'Z', bad_ready).await?;
        conn.flush().await?;
        Ok(())
      },
      false,
    )
    .await?;
    assert!(
      matches!(err, Error::Proto(_)),
      "expected ReadyForQuery proto error for {bad_ready:?}, got {err:?}"
    );
  }
  Ok(())
}

#[hio::test]
async fn sasl_method_list_rejects_malformed_frames() -> io::Result<()> {
  for bad_methods in [
    b"\xff\0\0".as_slice(),
    b"SCRAM-SHA-256\0".as_slice(),
    b"SCRAM-SHA-256\0\0trailing".as_slice(),
  ] {
    let err = run_wire_rejection(
      |mut conn| async move {
        conn.read_startup().await?;
        conn.write_frame(b'R', &auth_body(10, bad_methods)).await?;
        conn.flush().await?;
        Ok(())
      },
      true,
    )
    .await?;
    assert!(
      matches!(err, Error::Proto(_)),
      "expected SASL method proto error for {bad_methods:?}, got {err:?}"
    );
  }
  Ok(())
}

#[hio::test]
async fn error_response_rejects_truncated_non_utf8_and_missing_m() -> io::Result<()> {
  for bad_err in [
    b"".as_slice(),
    b"SERROR\0M\xff\0\0".as_slice(),
    b"SERROR\0C42000\0\0".as_slice(),
  ] {
    let err = run_wire_rejection(
      |mut conn| async move {
        conn.read_startup().await?;
        conn.write_frame(b'E', bad_err).await?;
        conn.flush().await?;
        Ok(())
      },
      false,
    )
    .await?;
    assert!(
      matches!(err, Error::Proto(_)),
      "expected ErrorResponse proto error for {bad_err:?}, got {err:?}"
    );
  }
  Ok(())
}

#[hio::test]
async fn start_replication_and_recv_reject_corrupt_wire_and_eof() -> io::Result<()> {
  for bad_copy_both in [b"".as_slice(), &[2, 0, 0], &[0, 0, 1], &[0, 0, 0, 99]] {
    let listener = Listener::bind_tcp(
      current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      NetCfg::default(),
    )?;
    let addr = listener.tcp_addr()?;
    let server = async move {
      let Incoming::Conn(mut conn) = listener.accept().await? else {
        return Err(fail("expected connection"));
      };
      conn.read_startup().await?;
      conn.write_frame(b'R', &auth_body(0, &[])).await?;
      conn.write_frame(b'Z', b"I").await?;
      conn.flush().await?;
      let _ = conn.read_frame().await?;
      conn.write_frame(b'W', bad_copy_both).await?;
      conn.flush().await?;
      Ok::<(), Error>(())
    };
    let client = async move {
      let cfg = ReplCfg::new("127.0.0.1", addr.port(), USER, DATABASE, PASSWORD);
      let mut client = PgReplClient::connect(cfg).await?;
      Ok::<Error, Error>(
        client
          .start_replication("START_REPLICATION SLOT slot LOGICAL 0/0")
          .await
          .expect_err("corrupt CopyBothResponse must fail"),
      )
    };
    let ((), err) = timeout(Duration::from_secs(15), async {
      hio::try_join(server, client).await
    })
    .await
    .map_err(|_| io::Error::other("CopyBothResponse test timed out"))?
    .map_err(|err| io::Error::other(err.to_string()))?;
    assert!(
      matches!(err, Error::Proto(_)),
      "expected CopyBothResponse proto error for {bad_copy_both:?}, got {err:?}"
    );
  }

  // Verify `recv` distinguishes clean `CopyDone` from unexpected EOF and corrupt `CopyDone`.
  for (send_frame, expect_eof) in [
    (None, true),
    (Some(b"junk".as_slice()), false),
    (Some(b"".as_slice()), false),
  ] {
    let listener = Listener::bind_tcp(
      current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      NetCfg::default(),
    )?;
    let addr = listener.tcp_addr()?;
    let server = async move {
      let Incoming::Conn(mut conn) = listener.accept().await? else {
        return Err(fail("expected connection"));
      };
      conn.read_startup().await?;
      conn.write_frame(b'R', &auth_body(0, &[])).await?;
      conn.write_frame(b'Z', b"I").await?;
      conn.flush().await?;
      let _ = conn.read_frame().await?;
      conn.write_frame(b'W', &[0, 0, 0]).await?;
      if let Some(body) = send_frame {
        conn.write_frame(b'c', body).await?;
      }
      conn.flush().await?;
      Ok::<(), Error>(())
    };
    let client = async move {
      let cfg = ReplCfg::new("127.0.0.1", addr.port(), USER, DATABASE, PASSWORD);
      let mut client = PgReplClient::connect(cfg).await?;
      client
        .start_replication("START_REPLICATION SLOT slot LOGICAL 0/0")
        .await?;
      let res = client.recv().await.map(|opt| opt.is_none());
      Ok::<anydb_pg_net::Result<bool>, Error>(res)
    };
    let ((), res) = timeout(Duration::from_secs(15), async {
      hio::try_join(server, client).await
    })
    .await
    .map_err(|_| io::Error::other("recv EOF vs CopyDone test timed out"))?
    .map_err(|err| io::Error::other(err.to_string()))?;
    match (send_frame, expect_eof) {
      (None, true) => assert!(matches!(res, Err(Error::UnexpectedEof)), "got {res:?}"),
      (Some(b""), false) => assert!(matches!(res, Ok(true)), "got {res:?}"),
      (Some(_), false) => assert!(matches!(res, Err(Error::Proto(_))), "got {res:?}"),
      _ => {}
    }
  }
  Ok(())
}
