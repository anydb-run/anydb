//! Logical replication verification flow.

use std::{borrow::Cow, io, str::from_utf8};

use anydb_cli::error::Error as CliError;
use anydb_pg_net::Conn;
use anydb_pg_proto::{
  BeMessage, ErrorResponse, FieldDescription, FormatCode, SqlState, TransactionStatus,
};
use anydb_pg_server::Incoming;
use anydb_spi_type::SqlType;
use hio::{spawn_local, try_join};

use super::mock::{
  Auth, StartupExpect, base_arg_li, listener, next_frame, parse, send_be, serve, to_io,
};

#[hio::test]
async fn target_compound_user_drops_the_inherited_org() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(source) = listener.accept().await? else {
      return Err(io::Error::other("cancel request instead of a connection"));
    };
    let source_expect = StartupExpect {
      user: "alice@acme",
      org: Some("acme"),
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
      org: None,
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
      String::from("--org"),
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
  try_join(server, client).await?;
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

async fn serve_repl_case(
  mut conn: Conn,
  fail_begin: bool,
  fail_select: bool,
  fail_rollback: bool,
) -> io::Result<()> {
  let _ = conn.read_startup().await?;
  send_be(&mut conn, BeMessage::AuthenticationCleartextPassword).await?;
  let _ = next_frame(&mut conn).await?;
  send_be(&mut conn, BeMessage::AuthenticationOk).await?;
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
    if frame.tag == b'X' {
      break;
    }
    if frame.tag != b'Q' {
      continue;
    }
    let raw = frame.body.strip_suffix(&[0]).unwrap_or(&frame.body);
    let sql = from_utf8(raw).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    if sql.starts_with("BEGIN") && fail_begin {
      send_be(
        &mut conn,
        BeMessage::ErrorResponse(Box::new(ErrorResponse::error(
          SqlState::INTERNAL_ERROR,
          "target begin failed",
        ))),
      )
      .await?;
    } else if sql.starts_with("ROLLBACK") && fail_rollback {
      send_be(
        &mut conn,
        BeMessage::ErrorResponse(Box::new(ErrorResponse::error(
          SqlState::INTERNAL_ERROR,
          "rollback boom",
        ))),
      )
      .await?;
    } else if sql.starts_with("SELECT") && fail_select {
      send_be(
        &mut conn,
        BeMessage::ErrorResponse(Box::new(ErrorResponse::error(
          SqlState::UNDEFINED_TABLE,
          "table missing",
        ))),
      )
      .await?;
    } else if sql.starts_with("SELECT") {
      let field_li = Cow::Owned(vec![
        FieldDescription::new("id", SqlType::Int4, FormatCode::Text),
        FieldDescription::new("val", SqlType::Text, FormatCode::Text),
      ]);
      send_be(&mut conn, BeMessage::RowDescription(field_li)).await?;
      send_be(
        &mut conn,
        BeMessage::DataRow(Cow::Owned(vec![
          Some(b"1".as_slice()),
          Some(b"a".as_slice()),
        ])),
      )
      .await?;
      send_be(&mut conn, BeMessage::CommandComplete { tag: "SELECT 1" }).await?;
    } else {
      send_be(&mut conn, BeMessage::CommandComplete { tag: "OK" }).await?;
    }
    send_be(
      &mut conn,
      BeMessage::ReadyForQuery {
        status: TransactionStatus::Idle,
      },
    )
    .await?;
  }
  Ok(())
}

async fn run_verify_sync(port: u16) -> Result<(), CliError> {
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
  anydb_cli::run(&matches, &mut out).await
}

#[hio::test]
async fn verify_sync_propagates_rollback_error_when_compare_succeeds() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(source) = listener.accept().await? else {
      return Err(io::Error::other("unexpected cancel"));
    };
    let source_task = spawn_local(serve_repl_case(*source, false, false, false));
    let Incoming::Conn(target) = listener.accept().await? else {
      return Err(io::Error::other("unexpected cancel"));
    };
    serve_repl_case(*target, false, false, true).await?;
    source_task.await.expect("join source")?;
    Ok(())
  };
  let client = async move {
    let err = run_verify_sync(port)
      .await
      .expect_err("rollback failure on ok outcome must propagate");
    assert!(err.to_string().contains("rollback boom"), "{err}");
    Ok::<_, io::Error>(())
  };
  try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn verify_sync_preserves_primary_error_and_attaches_rollback_error() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(source) = listener.accept().await? else {
      return Err(io::Error::other("unexpected cancel"));
    };
    let source_task = spawn_local(serve_repl_case(*source, false, true, true));
    let Incoming::Conn(target) = listener.accept().await? else {
      return Err(io::Error::other("unexpected cancel"));
    };
    serve_repl_case(*target, false, false, false).await?;
    source_task.await.expect("join source")?;
    Ok(())
  };
  let client = async move {
    let err = run_verify_sync(port)
      .await
      .expect_err("compare failure must fail");
    let text = err.to_string();
    assert!(text.contains("table missing"), "{text}");
    assert!(text.contains("source rollback failed"), "{text}");
    assert!(text.contains("rollback boom"), "{text}");
    Ok::<_, io::Error>(())
  };
  try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn verify_sync_preserves_target_begin_error_and_attaches_source_rollback_error()
-> io::Result<()> {
  let (listener, port) = listener()?;
  let server = async move {
    let Incoming::Conn(source) = listener.accept().await? else {
      return Err(io::Error::other("unexpected cancel"));
    };
    let source_task = spawn_local(serve_repl_case(*source, false, false, true));
    let Incoming::Conn(target) = listener.accept().await? else {
      return Err(io::Error::other("unexpected cancel"));
    };
    serve_repl_case(*target, true, false, false).await?;
    source_task.await.expect("join source")?;
    Ok(())
  };
  let client = async move {
    let err = run_verify_sync(port)
      .await
      .expect_err("target begin failure must fail");
    let text = err.to_string();
    assert!(text.contains("target begin failed"), "{text}");
    assert!(text.contains("source rollback failed"), "{text}");
    assert!(text.contains("rollback boom"), "{text}");
    Ok::<_, io::Error>(())
  };
  try_join(server, client).await?;
  Ok(())
}
