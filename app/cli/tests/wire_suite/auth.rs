//! Authentication negotiation and startup packet contents.

use std::{borrow::Cow, env, ffi::OsString, io, str::from_utf8};

use anydb_cli::{
  cfg::SslMode,
  error::Error as CliError,
  wire::{ClientCfg, PgClient},
};
use anydb_pg_net::Error as NetError;
use anydb_pg_proto::{BeMessage, TransactionStatus};
use anydb_pg_server::Incoming;
use scram_sha256::{SCRAM_SHA_256, ScramError, ServerExchange, ServerSecret};

use super::mock::{
  Auth, StartupExpect, accept_one, base_arg_li, listener, next_frame, parse, sasl_initial, send_be,
  serve, tls_listener, tls_listener_with, to_io,
};

#[hio::test]
async fn org_and_keyspace_reach_the_startup_packet() -> io::Result<()> {
  let (listener, port) = listener()?;
  let expect = StartupExpect {
    user: "alice",
    org: Some("acme"),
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
        "--org",
        "acme",
        "--keyspace-prefix",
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
  let ((), out) = hio::try_join(server, client).await?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  assert!(
    text.contains("?column?") && text.contains('1'),
    "unexpected output: {text}"
  );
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
      org: None,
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
      org: None,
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
async fn scram_rejects_tampered_server_signature() -> io::Result<()> {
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
    // Send a well-formed verifier with an unrelated signature.
    send_be(
      &mut conn,
      BeMessage::AuthenticationSaslFinal {
        data: b"v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
      },
    )
    .await
  };
  let client = async move {
    let error = PgClient::connect(&client_cfg(port, SslMode::Disable))
      .await
      .expect_err("a tampered server signature must be rejected");
    assert!(
      matches!(&error, CliError::Scram(ScramError::AuthFailed)),
      "{error}"
    );
    Ok::<(), io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn scram_requires_offered_mechanism() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(mut conn) = listener.accept().await? else {
      return Err(io::Error::other("cancel request instead of a connection"));
    };
    let _ = conn.read_startup().await?;
    send_be(
      &mut conn,
      BeMessage::AuthenticationSasl {
        method_li: Cow::Borrowed(&["SCRAM-SHA-256-PLUS"][..]),
      },
    )
    .await
  };
  let client = async move {
    let error = PgClient::connect(&client_cfg(port, SslMode::Disable))
      .await
      .expect_err("an offer without SCRAM-SHA-256 must be rejected");
    assert!(
      matches!(&error, CliError::Wire(message) if message.contains("no SCRAM-SHA-256")),
      "{error}"
    );
    Ok::<(), io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn sasl_continue_before_request_is_rejected() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(mut conn) = listener.accept().await? else {
      return Err(io::Error::other("cancel request instead of a connection"));
    };
    let _ = conn.read_startup().await?;
    send_be(
      &mut conn,
      BeMessage::AuthenticationSaslContinue {
        data: b"r=nonce,s=c2FsdA==,i=4096",
      },
    )
    .await
  };
  let client = async move {
    let error = PgClient::connect(&client_cfg(port, SslMode::Disable))
      .await
      .expect_err("an unsolicited SASL continuation must be rejected");
    assert!(
      matches!(&error, CliError::Wire(message) if message.contains("unexpected SASL continuation")),
      "{error}"
    );
    Ok::<(), io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn duplicate_sasl_request_is_rejected() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(mut conn) = listener.accept().await? else {
      return Err(io::Error::other("cancel request instead of a connection"));
    };
    let _ = conn.read_startup().await?;
    send_be(
      &mut conn,
      BeMessage::AuthenticationSasl {
        method_li: Cow::Borrowed(&[SCRAM_SHA_256][..]),
      },
    )
    .await?;
    let (tag, _) = next_frame(&mut conn).await?;
    if tag != b'p' {
      return Err(io::Error::other("expected SASL initial response"));
    }
    send_be(
      &mut conn,
      BeMessage::AuthenticationSasl {
        method_li: Cow::Borrowed(&[SCRAM_SHA_256][..]),
      },
    )
    .await
  };
  let client = async move {
    let error = PgClient::connect(&client_cfg(port, SslMode::Disable))
      .await
      .expect_err("a repeated SASL request must be rejected");
    assert!(
      matches!(&error, CliError::Wire(message) if message.contains("duplicate AuthenticationSASL")),
      "{error}"
    );
    Ok::<(), io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

/// Restores the trust-store environment variables when the TLS suite finishes.
struct EnvGuard {
  /// Previous `SSL_CERT_FILE`.
  file: Option<OsString>,
  /// Previous `SSL_CERT_DIR`.
  dir: Option<OsString>,
}

impl EnvGuard {
  fn new() -> Self {
    Self {
      file: env::var_os("SSL_CERT_FILE"),
      dir: env::var_os("SSL_CERT_DIR"),
    }
  }

  fn set_file(&self, path: &str) {
    // SAFETY: this is the only test in the binary that touches the trust-store
    // variables, and it runs its cases in order on one thread.
    unsafe {
      env::set_var("SSL_CERT_FILE", path);
      env::remove_var("SSL_CERT_DIR");
    }
  }
}

impl Drop for EnvGuard {
  fn drop(&mut self) {
    // SAFETY: no other test reads these variables; the guard runs while the
    // test thread is still unwinding alone.
    unsafe {
      match &self.file {
        Some(value) => env::set_var("SSL_CERT_FILE", value),
        None => env::remove_var("SSL_CERT_FILE"),
      }
      match &self.dir {
        Some(value) => env::set_var("SSL_CERT_DIR", value),
        None => env::remove_var("SSL_CERT_DIR"),
      }
    }
  }
}

fn client_cfg(port: u16, ssl: SslMode) -> ClientCfg {
  ClientCfg {
    host: String::from("127.0.0.1"),
    port,
    user: String::from("alice"),
    password: String::from("secret"),
    database: None,
    org: None,
    keyspace: None,
    application_name: String::from("anydb_test"),
    ssl,
  }
}

/// Asserts one verifying mode connects and runs a statement end to end.
async fn connect_verified(ssl: SslMode, cert: &'static str, key: &'static str) -> io::Result<()> {
  let (listener, port) = tls_listener_with(cert, key)?;
  let server = accept_one(listener, Auth::Cleartext, Some("SELECT 1"), None, None);
  let client = async move {
    let mut client = PgClient::connect(&client_cfg(port, ssl))
      .await
      .map_err(to_io)?;
    let set = client.query("SELECT 1").await.map_err(to_io)?;
    assert_eq!(set.row_cnt(), 1);
    client.close().await;
    Ok::<(), io::Error>(())
  };
  hio::try_join(server, client).await.map(|_| ())
}

/// Asserts one verifying mode rejects the presented certificate.
async fn connect_rejected(ssl: SslMode, cert: &'static str, key: &'static str) -> CliError {
  let (listener, port) = tls_listener_with(cert, key).expect("tls listener");
  let server = async move {
    // The client aborts the handshake, so the accept failure is expected.
    let _ = accept_one(listener, Auth::Cleartext, None, None, None).await;
  };
  let client = async move { PgClient::connect(&client_cfg(port, ssl)).await.err() };
  let ((), error) = hio::join(server, client).await;
  error.expect("the client must reject the server certificate")
}

#[hio::test]
async fn verifying_ssl_modes_enforce_certificates() -> io::Result<()> {
  let guard = EnvGuard::new();
  let ca_cert = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/tls_ca_cert.pem");
  let other_ca = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/data/tls_other_ca_cert.pem"
  );
  let server_cert = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/data/tls_server_cert.pem"
  );
  let server_key = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/tls_server_key.pem");
  let mismatch_cert = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/data/tls_mismatch_cert.pem"
  );
  let mismatch_key = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/data/tls_mismatch_key.pem"
  );

  guard.set_file(ca_cert);
  for ssl in [SslMode::VerifyCa, SslMode::VerifyFull] {
    connect_verified(ssl, server_cert, server_key).await?;
  }

  guard.set_file(other_ca);
  for ssl in [SslMode::VerifyCa, SslMode::VerifyFull] {
    let error = connect_rejected(ssl, server_cert, server_key).await;
    assert!(matches!(error, CliError::Tls(_)), "{ssl}: {error}");
  }

  guard.set_file(ca_cert);
  // The chain is trusted in both modes; only `VerifyFull` enforces the name.
  connect_verified(SslMode::VerifyCa, mismatch_cert, mismatch_key).await?;
  let error = connect_rejected(SslMode::VerifyFull, mismatch_cert, mismatch_key).await;
  assert!(matches!(error, CliError::Tls(_)), "host mismatch: {error}");

  // `Require` never downgrades to plaintext when the server declines TLS.
  let (listener, port) = listener()?;
  let server = async move {
    let _ = accept_one(listener, Auth::Cleartext, None, None, None).await;
  };
  let client = async move {
    PgClient::connect(&client_cfg(port, SslMode::Require))
      .await
      .err()
  };
  let ((), error) = hio::join(server, client).await;
  let error = error.expect("Require must not fall back to plaintext");
  assert!(matches!(error, CliError::TlsDeclined), "{error}");

  // A missing trust bundle is reported before the handshake starts.
  guard.set_file(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/data/absent_ca.pem"
  ));
  for ssl in [SslMode::VerifyCa, SslMode::VerifyFull] {
    let error = connect_rejected(ssl, server_cert, server_key).await;
    assert!(matches!(error, CliError::Cert(_)), "{ssl}: {error}");
  }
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
      org: None,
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
