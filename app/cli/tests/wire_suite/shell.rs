//! Shell round trips and connection reuse.

use std::io;

use anydb_cli::{
  cfg::SslMode,
  error::Error,
  wire::{ClientCfg, PgClient},
};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value};

use super::mock::{Auth, accept_one, base_arg_li, listener, parse, to_io};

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
      org: None,
      keyspace: None,
      application_name: String::from("anydb_test"),
      ssl: SslMode::Disable,
    };
    let mut client = PgClient::connect(&cfg).await.map_err(to_io)?;
    let first = client.query("SELECT 1").await.map_err(to_io)?;
    assert_eq!(first.row_cnt(), 1);
    let err = client
      .query("FAIL")
      .await
      .expect_err("FAIL query must return mock server error");
    assert!(
      matches!(
        err,
        Error::Server(ref srv) if srv.sqlstate == "42P01" && srv.message == "mock failure"
      ),
      "unexpected error from FAIL query: {err:?}"
    );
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
      org: None,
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
