//! Authentication negotiation and startup packet contents.

use std::{borrow::Cow, io, str::from_utf8};

use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_pg_net::{Error as NetError, Incoming};
use anydb_pg_proto::{BeMessage, SCRAM_SHA_256, ServerExchange, ServerSecret, TransactionStatus};

use super::mock::{
  Auth, StartupExpect, accept_one, base_arg_li, listener, next_frame, parse, sasl_initial, send_be,
  serve, tls_listener, to_io,
};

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
