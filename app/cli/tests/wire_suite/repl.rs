//! Logical replication verification flow.

use std::io;

use anydb_pg_net::Incoming;

use super::mock::{Auth, StartupExpect, base_arg_li, listener, parse, serve, to_io};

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
