//! PD keyspace wire mapping and path escaping.

use std::{io, net::Ipv4Addr};

use anydb_cli::{
  error::Error as CliError,
  keyspace::{KeyspaceInfo, encode_segment, load, state_of},
};
use hio::{
  buf::{AsyncReadRent, WriteRentExt},
  tcp::{TcpListener, TcpStream, listen},
};
use sonic_rs::json;

/// Header terminator of one fake HTTP request.
const HEAD_END: &[u8] = b"\r\n\r\n";

/// Clears the CLI's thread-local HTTP client before the test thread exits.
///
/// The pooled client owns the runtime driver, so letting it drop after the
/// runtime thread locals are destroyed aborts the process at thread exit.
struct ClearClient;

impl Drop for ClearClient {
  fn drop(&mut self) {
    hio_req::clear_default_client();
  }
}

async fn serve_once(listener: TcpListener, body: &'static str) -> io::Result<()> {
  let (mut stream, _peer) = listener.accept().await?;
  let mut buf = vec![0_u8; 4 * 1024];
  let mut acc = Vec::new();
  loop {
    let (read, rented) = stream.read(buf).await;
    buf = rented;
    let cnt = read?;
    if cnt == 0 {
      break;
    }
    acc.extend_from_slice(&buf[..cnt]);
    if acc.windows(HEAD_END.len()).any(|window| window == HEAD_END) {
      break;
    }
  }
  reply(&mut stream, body).await
}

async fn reply(stream: &mut TcpStream, body: &str) -> io::Result<()> {
  let head = format!(
    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut raw = head.into_bytes();
  raw.extend_from_slice(body.as_bytes());
  let (written, _) = stream.write_all(raw).await;
  written?;
  Ok(())
}

async fn load_body(body: &'static str) -> io::Result<KeyspaceInfo> {
  let _clear = ClearClient;
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let port = listener.local_addr()?.port();
  let server = hio::spawn_local(serve_once(listener, body));
  let base = format!("http://127.0.0.1:{port}");
  let info = load(&base, "anydb_pg")
    .await
    .map_err(|error| io::Error::other(error.to_string()))?
    .ok_or_else(|| io::Error::other("keyspace must exist"))?;
  server.await.expect("join server")?;
  Ok(info)
}

async fn load_error(body: &'static str) -> CliError {
  let _clear = ClearClient;
  let listener = listen((Ipv4Addr::LOCALHOST, 0)).expect("bind listener");
  let port = listener.local_addr().expect("local address").port();
  let server = hio::spawn_local(serve_once(listener, body));
  let base = format!("http://127.0.0.1:{port}");
  let error = load(&base, "anydb_pg")
    .await
    .expect_err("a malformed keyspace timestamp must be rejected");
  server.await.expect("join server").expect("server reply");
  error
}

#[hio::test]
async fn loads_the_flat_pd_keyspace_object() -> io::Result<()> {
  let info = load_body(
    r#"{"id":7,"name":"anydb_pg","state":"ENABLED","created_at":1700000000,"state_changed_at":1700000100}"#,
  )
  .await?;
  assert_eq!(info.id, 7);
  assert_eq!(info.name, "anydb_pg");
  assert_eq!(info.state, "ENABLED");
  assert_eq!(info.created_at, Some(1_700_000_000));
  assert_eq!(info.state_changed_at, Some(1_700_000_100));
  Ok(())
}

#[hio::test]
async fn omitted_optional_timestamp_stays_null() -> io::Result<()> {
  let info = load_body(r#"{"id":1,"name":"anydb","state":"ENABLED"}"#).await?;
  assert_eq!(info.created_at, None);
  assert_eq!(info.state_changed_at, None);
  Ok(())
}

#[hio::test]
async fn rejects_a_non_integer_created_at() -> io::Result<()> {
  let error = load_error(r#"{"id":1,"name":"anydb","state":"ENABLED","created_at":"bad"}"#).await;
  assert!(
    matches!(&error, CliError::KeyspaceState(message) if message.contains("created_at")),
    "unexpected error: {error}"
  );
  Ok(())
}

#[hio::test]
async fn rejects_a_non_integer_state_changed_at() -> io::Result<()> {
  let error =
    load_error(r#"{"id":1,"name":"anydb","state":"ENABLED","state_changed_at":true}"#).await;
  assert!(
    matches!(&error, CliError::KeyspaceState(message) if message.contains("state_changed_at")),
    "unexpected error: {error}"
  );
  Ok(())
}

#[test]
fn encodes_path_segment() {
  assert_eq!(encode_segment("a b/c"), "a%20b%2Fc");
}

#[test]
fn maps_numeric_state() {
  let value = json!(1);
  assert_eq!(state_of(Some(&value)).as_deref(), Some("DISABLED"));
}

#[test]
fn maps_named_state_to_upper_case() {
  let value = json!("enabled");
  assert_eq!(state_of(Some(&value)).as_deref(), Some("ENABLED"));
}

#[test]
fn missing_state_is_not_fabricated() {
  assert_eq!(state_of(None), None);
  let value = json!(99);
  assert_eq!(state_of(Some(&value)), None);
}
