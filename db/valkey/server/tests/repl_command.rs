//! `REPLICAOF`, `SLAVEOF`, `ROLE` and `INFO replication` tenant isolation.

mod support;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
};

use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeySession};
use hio::{buf::AsyncReadRent, current_net_core, spawn_local, tcp::TcpListener};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::{
  block_on,
  snapshot::{MockServer, auth, auth_two_tenant, server},
};

fn session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 71, [9; 16], 0)
}

fn owned(arg_li: &[&str]) -> Vec<Vec<u8>> {
  arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect()
}

fn run(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (String, SessionControl) {
  let owned = owned(arg_li);
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control =
    block_on(server.execute(session, &owned, &mut out, &source.token())).expect("execute");
  (
    String::from_utf8_lossy(out.as_slice()).into_owned(),
    control,
  )
}

async fn run_async(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (String, SessionControl) {
  let owned = owned(arg_li);
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = server
    .execute(session, &owned, &mut out, &source.token())
    .await
    .expect("execute");
  (
    String::from_utf8_lossy(out.as_slice()).into_owned(),
    control,
  )
}

/// Binds one loopback upstream that holds the accepted socket until the test
/// runtime stops, so `REPLICAOF` observes a real established connection.
fn upstream_start() -> io::Result<SocketAddr> {
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?;
  spawn_local(async move {
    let Ok((mut stream, _)) = listener.accept().await else {
      return;
    };
    let mut buf = vec![0_u8; 256];
    loop {
      let (result, returned) = stream.read(buf).await;
      buf = returned;
      if !matches!(result, Ok(cnt) if cnt > 0) {
        return;
      }
    }
  });
  Ok(addr)
}

#[test]
fn replication_commands_obey_the_authentication_gate() {
  let server = server();
  let mut session = session();
  let (out, _) = run(&server, &mut session, &["ROLE"]);
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");

  session.auth_required = true;
  let (out, _) = run(&server, &mut session, &["REPLICAOF", "127.0.0.1", "1"]);
  assert!(out.starts_with("-NOAUTH"));
  let (out, _) = run(&server, &mut session, &["ROLE"]);
  assert!(out.starts_with("-NOAUTH"));
}

#[hio::test]
async fn wait_and_waitaof_use_the_shared_outbound_plane() -> io::Result<()> {
  let server = support::snapshot::server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run_async(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  // A zero replica count is already satisfied and never parks.
  let (out, _) = run_async(&server, &mut session, &["WAIT", "0", "0"]).await;
  assert_eq!(out, ":0\r\n");
  let (out, _) = run_async(&server, &mut session, &["WAITAOF", "0", "0", "0"]).await;
  assert_eq!(out, "*2\r\n:1\r\n:0\r\n");
  // A missing replica makes the caller wait for the full timeout, then report
  // the real acknowledged count instead of pretending success.
  let (out, _) = run_async(&server, &mut session, &["WAIT", "1", "5"]).await;
  assert_eq!(out, ":0\r\n");
  Ok(())
}

#[hio::test]
async fn role_reports_master_then_slave_for_the_same_tenant() -> io::Result<()> {
  let server = support::snapshot::server_from(auth(&[]));
  let mut session = session();
  let addr = upstream_start()?;
  let port = addr.port().to_string();
  assert_eq!(
    run_async(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_async(&server, &mut session, &["ROLE"]).await;
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");

  let (out, _) = run_async(&server, &mut session, &["REPLICAOF", "127.0.0.1", &port]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_async(&server, &mut session, &["ROLE"]).await;
  assert!(out.starts_with("*5\r\n$5\r\nslave\r\n"));
  assert!(out.contains("$9\r\n127.0.0.1\r\n"));
  assert!(out.contains(&format!(":{port}\r\n")));
  assert!(out.contains("connect"));

  let (out, _) = run_async(&server, &mut session, &["HELLO", "2"]).await;
  assert!(out.contains("slave"));

  let (out, _) = run_async(&server, &mut session, &["INFO", "replication"]).await;
  assert!(out.contains("role:slave"));
  assert!(out.contains("master_host:127.0.0.1"));
  assert!(out.contains(&format!("master_port:{port}")));
  assert!(out.contains("master_link_status:down"));
  assert!(out.contains("slave_repl_offset:0"));

  let (out, _) = run_async(&server, &mut session, &["SLAVEOF", "NO", "ONE"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_async(&server, &mut session, &["ROLE"]).await;
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");
  let (out, _) = run_async(&server, &mut session, &["INFO"]).await;
  assert!(out.contains("role:master"));
  Ok(())
}

#[hio::test]
async fn info_replication_reports_ascii_zero_id_before_full_resync() -> io::Result<()> {
  let server = support::snapshot::server_from(auth(&[]));
  let mut session = session();
  let addr = upstream_start()?;
  let port = addr.port().to_string();
  assert_eq!(
    run_async(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_async(&server, &mut session, &["REPLICAOF", "127.0.0.1", &port])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_async(&server, &mut session, &["INFO", "replication"]).await;
  assert!(
    out.contains("master_replid:0000000000000000000000000000000000000000\r\n"),
    "unexpected identifier field: {out:?}"
  );
  assert!(!out.contains('\0'), "identifier must not carry NUL bytes");
  Ok(())
}

#[test]
fn role_rejects_trailing_arguments() {
  let server = server();
  let mut session = session();
  let (out, _) = run(&server, &mut session, &["ROLE", "extra"]);
  assert!(out.starts_with("-ERR"), "expected arity error, got {out}");
}

#[hio::test]
async fn replication_state_is_isolated_per_tenant() -> io::Result<()> {
  let server = support::snapshot::server_from(auth_two_tenant());
  let mut alice = session();
  let mut bob = session();
  let alice_addr = upstream_start()?;
  let bob_addr = upstream_start()?;
  let alice_port = alice_addr.port().to_string();
  let bob_port = bob_addr.port().to_string();
  assert_eq!(
    run_async(&server, &mut alice, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_async(&server, &mut bob, &["AUTH", "bob@globex", "secret"])
      .await
      .0,
    "+OK\r\n"
  );

  assert_eq!(
    run_async(
      &server,
      &mut alice,
      &["REPLICAOF", "127.0.0.1", &alice_port]
    )
    .await
    .0,
    "+OK\r\n"
  );
  let (out, _) = run_async(&server, &mut bob, &["ROLE"]).await;
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");

  assert_eq!(
    run_async(&server, &mut bob, &["REPLICAOF", "127.0.0.1", &bob_port])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_async(&server, &mut alice, &["ROLE"]).await;
  assert!(out.contains(&alice_port));
  assert!(!out.contains(&bob_port));
  let (out, _) = run_async(&server, &mut bob, &["ROLE"]).await;
  assert!(out.contains(&bob_port));
  assert!(!out.contains(&alice_port));

  // Clearing one tenant never clears the other link.
  assert_eq!(
    run_async(&server, &mut alice, &["REPLICAOF", "NO", "ONE"])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_async(&server, &mut bob, &["INFO", "replication"]).await;
  assert!(out.contains("role:slave"));
  assert!(out.contains("master_host:127.0.0.1"));
  assert!(out.contains(&format!("master_port:{bob_port}")));
  Ok(())
}

#[test]
fn admin_and_dangerous_acl_cover_the_replication_surface() {
  let server = support::snapshot::server_from(auth(&["-@dangerous", "-@admin"]));
  let mut session = session();
  assert_eq!(
    run(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  let (out, _) = run(&server, &mut session, &["REPLICAOF", "127.0.0.1", "1"]);
  assert!(out.starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["SLAVEOF", "127.0.0.1", "1"]);
  assert!(out.starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["ROLE"]);
  assert!(out.starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["INFO", "replication"]);
  assert!(out.starts_with("-NOPERM"));
}

#[test]
fn malformed_replicaof_arguments_are_rejected() {
  let server = support::snapshot::server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  for arg_li in [
    vec!["REPLICAOF"],
    vec!["REPLICAOF", "10.0.0.1"],
    vec!["REPLICAOF", "10.0.0.1", "0"],
    vec!["REPLICAOF", "", "6380"],
    vec!["REPLICAOF", "bad host", "6380"],
    vec!["REPLICAOF", "10.0.0.1", "not-a-port"],
  ] {
    let (out, _) = run(&server, &mut session, &arg_li);
    assert!(out.starts_with("-ERR"), "{arg_li:?} must fail, got {out}");
  }
}

#[hio::test]
async fn unreachable_upstream_is_reported_before_acknowledgement() -> io::Result<()> {
  let server = support::snapshot::server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run_async(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_async(&server, &mut session, &["REPLICAOF", "127.0.0.1", "1"]).await;
  assert!(
    out.starts_with("-ERR replica link could not be established"),
    "unexpected reply: {out:?}"
  );
  let (out, _) = run_async(&server, &mut session, &["ROLE"]).await;
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");
  Ok(())
}
