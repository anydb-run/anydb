//! Cross-core `WAIT` alignment over the replication progress mesh.
//!
//! Two cores of one node exchange their per-scope replica summaries through
//! [`MeshEvent::Repl`], so a `WAIT` issued on one core counts the replica
//! attached on the other, and the bounded-timeout path answers instead of
//! parking on a stand-in timer.

mod support;

use std::rc::Rc;

use anydb_base::AuthCredential;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeyServer, ValkeySession};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::{
  block_on, join2,
  snapshot::{DEFAULT_USER, MockAuthPlane, TENANT, auth, snapshot},
};

fn auth_default_nopass() -> MockAuthPlane {
  let auth_plane = auth(&[]).with_default_tenant(TENANT);
  let mut snap = snapshot(&[]);
  if let Some(role) = snap
    .role_li
    .iter_mut()
    .find(|role| role.name.as_str() == DEFAULT_USER)
  {
    role.credential = AuthCredential::None;
  }
  auth_plane
    .install_snapshot(snap)
    .expect("valid ACL snapshot");
  auth_plane
}

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [5; 16], 0)
}

fn run(
  server: &ValkeyServer<anydb_kv_mock::MockTiKvClient>,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (String, SessionControl) {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control =
    block_on(server.execute(session, &owned, &mut out, &source.token())).expect("execute");
  (
    String::from_utf8_lossy(out.as_slice()).into_owned(),
    control,
  )
}

/// Logs one session in and opens its exported stream with a fake replica.
fn attach_stream(
  server: &ValkeyServer<anydb_kv_mock::MockTiKvClient>,
  session: &mut ValkeySession,
) {
  assert_eq!(
    run(server, session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  assert_eq!(
    run(server, session, &["REPLCONF", "listening-port", "6380"]).0,
    "+OK\r\n"
  );
  assert_eq!(
    run(server, session, &["REPLCONF", "capa", "eof"]).0,
    "+OK\r\n"
  );
  let (out, control) = run(server, session, &["PSYNC", "?", "-1"]);
  assert_eq!(control, SessionControl::Replica);
  assert!(out.is_empty(), "PSYNC reply is deferred, got {out:?}");
}

/// One command executed directly on the runtime under test, without nesting a
/// fresh `block_on`.
async fn run_async(
  server: &ValkeyServer<anydb_kv_mock::MockTiKvClient>,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (String, SessionControl) {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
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

/// Opens the exported stream of one session without a nested `block_on`.
async fn attach_stream_async(
  server: &ValkeyServer<anydb_kv_mock::MockTiKvClient>,
  session: &mut ValkeySession,
) {
  let (out, _) = run_async(server, session, &["AUTH", "alice@acme", "secret"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_async(server, session, &["REPLCONF", "listening-port", "6380"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_async(server, session, &["REPLCONF", "capa", "eof"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, control) = run_async(server, session, &["PSYNC", "?", "-1"]).await;
  assert_eq!(control, SessionControl::Replica);
  assert!(out.is_empty(), "PSYNC reply is deferred, got {out:?}");
}

#[test]
fn wait_counts_the_replica_of_the_sibling_core() {
  let server_a = Rc::new(support::snapshot::server_from(auth_default_nopass()).with_core_id(0));
  let server_b = Rc::new(support::snapshot::server_from(auth_default_nopass()).with_core_id(1));
  // Link the two cores through their owned mesh sender handles.
  server_a.add_remote_peer(server_b.mesh_sender());
  server_b.add_remote_peer(server_a.mesh_sender());

  let mut replica_a = session(41);
  let mut replica_b = session(42);
  attach_stream(&server_a, &mut replica_a);
  attach_stream(&server_b, &mut replica_b);

  // The attach of core A already broadcast its summary; core B drains it on
  // the next command boundary, so its `WAIT` sees two node replicas.
  let mut writer = session(43);
  assert_eq!(
    run(&server_b, &mut writer, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  assert_eq!(run(&server_b, &mut writer, &["PING"]).0, "+PONG\r\n");
  let (out, control) = run(&server_b, &mut replica_b, &["WAIT", "2", "100"]);
  assert_eq!(control, SessionControl::Continue);
  assert_eq!(
    out, ":2\r\n",
    "both cores' replicas must count, got {out:?}"
  );

  // A `WAIT` beyond the node's replica count answers after the bounded
  // timeout instead of parking on a stand-in timer.
  let (out, control) = run(&server_b, &mut replica_b, &["WAIT", "9", "30"]);
  assert_eq!(control, SessionControl::Continue);
  assert_eq!(
    out, ":2\r\n",
    "timeout returns the current count, got {out:?}"
  );
}

#[test]
fn wait_applies_a_peer_summary_that_lands_while_parked() {
  let server_a = Rc::new(support::snapshot::server_from(auth_default_nopass()).with_core_id(0));
  let server_b = Rc::new(support::snapshot::server_from(auth_default_nopass()).with_core_id(1));
  // The same-thread mesh link pushes the peer event straight into the target
  // inbox and fires its mesh notify, which is what re-polls the parked waiter.
  server_a.link_mesh(&server_b);

  // The waiting core already holds one replica, so its local count alone
  // stays one short of the ask and the `WAIT` really parks.
  let mut replica_b = session(41);
  attach_stream(&server_b, &mut replica_b);
  let mut replica_a = session(42);
  let mut waiter = session(43);
  assert_eq!(
    run(&server_b, &mut waiter, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );

  // The `WAIT` parks first and the sibling attach lands only afterwards, so
  // the summary is already queued when the waiter wakes for its next recheck.
  let ((wait_out, wait_control), _) = block_on(join2(
    run_async(&server_b, &mut waiter, &["WAIT", "2", "8000"]),
    attach_stream_async(&server_a, &mut replica_a),
  ));
  assert_eq!(wait_control, SessionControl::Continue);
  assert_eq!(
    wait_out, ":2\r\n",
    "a parked wait must apply the queued peer summary without waiting out \
     the timeout, got {wait_out:?}"
  );
}
