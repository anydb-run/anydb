//! Empty-query, incomplete and multi-statement wire exchanges.

use std::io;

use anydb_cli::{
  cfg::SslMode,
  error::Error as CliError,
  wire::{ClientCfg, PgClient},
};

use super::mock::{Auth, accept_one, listener, to_io};

fn client_cfg(port: u16) -> ClientCfg {
  ClientCfg {
    host: String::from("127.0.0.1"),
    port,
    user: String::from("alice"),
    password: String::from("secret"),
    database: None,
    tenant: None,
    keyspace: None,
    application_name: String::from("anydb_test"),
    ssl: SslMode::Disable,
  }
}

#[hio::test]
async fn empty_and_comment_only_query_completes_without_a_tag() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(listener, Auth::Cleartext, None, None, None);
  let client = async move {
    let mut client = PgClient::connect(&client_cfg(port)).await.map_err(to_io)?;
    for sql in ["", "   ", "-- only a comment"] {
      let set = client.query(sql).await.map_err(to_io)?;
      assert!(set.empty_query, "`{sql}` must be an empty query");
      assert!(set.tag.is_none(), "`{sql}` must not fabricate a tag");
      assert_eq!(set.row_cnt(), 0);
    }
    let set = client.query("SELECT 1").await.map_err(to_io)?;
    assert!(!set.empty_query);
    assert_eq!(set.row_cnt(), 1);
    client.close().await;
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn leading_empty_statement_keeps_the_following_tag() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(listener, Auth::Cleartext, None, None, None);
  let client = async move {
    let mut client = PgClient::connect(&client_cfg(port)).await.map_err(to_io)?;
    // The server answers the empty statement first, then tags `SELECT 1`.
    let tag = client.execute("; SELECT 1").await.map_err(to_io)?;
    assert_eq!(tag.as_deref(), Some("SELECT 1"));
    let set = client.query("; SELECT 1").await.map_err(to_io)?;
    assert!(!set.empty_query, "a following statement clears empty_query");
    assert_eq!(set.tag.as_deref(), Some("SELECT 1"));
    client.close().await;
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn missing_command_complete_is_a_wire_error() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(listener, Auth::Cleartext, None, None, None);
  let client = async move {
    let mut client = PgClient::connect(&client_cfg(port)).await.map_err(to_io)?;
    let error = client
      .query("SELECT 1 NO_TAG")
      .await
      .expect_err("an incomplete reply must fail");
    assert!(
      matches!(error, CliError::Wire(_)),
      "unexpected error: {error}"
    );
    // The error path must leave the stream synchronized for the next query.
    let set = client.query("SELECT 1").await.map_err(to_io)?;
    assert_eq!(set.row_cnt(), 1);
    client.close().await;
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn multi_statement_keeps_the_last_result() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(listener, Auth::Cleartext, None, None, None);
  let client = async move {
    let mut client = PgClient::connect(&client_cfg(port)).await.map_err(to_io)?;
    let set = client.query("SELECT 1; SELECT 2").await.map_err(to_io)?;
    assert_eq!(set.column_li.len(), 1);
    assert_eq!(
      set.row_cnt(),
      1,
      "the second schema replaces the first rows"
    );
    assert_eq!(set.row_li[0][0].as_deref(), Some(b"2".as_slice()));
    assert_eq!(set.tag.as_deref(), Some("SELECT 1"));
    client.close().await;
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn execute_many_without_a_statement_is_rejected() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(listener, Auth::Cleartext, None, None, None);
  let client = async move {
    let mut client = PgClient::connect(&client_cfg(port)).await.map_err(to_io)?;
    let error = client
      .execute_many(&[])
      .await
      .expect_err("an empty statement list has no tag");
    assert!(
      matches!(error, CliError::Invalid(_)),
      "unexpected error: {error}"
    );
    client.close().await;
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}
