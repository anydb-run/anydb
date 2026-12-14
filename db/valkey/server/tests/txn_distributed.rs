//! Cross-instance `WATCH` conflict detection over shared metadata versions.

mod support;

use std::rc::Rc;

use anydb_base::AuthCredential;
use anydb_kv_mock::MockCluster;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeySession};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::{
  block_on, cluster,
  snapshot::{DEFAULT_USER, MockAuthPlane, MockServer, TENANT, auth_plane, snapshot},
};

/// Builds an auth plane whose default user accepts an empty password.
fn nopass_auth() -> MockAuthPlane {
  let auth = auth_plane(8).with_default_tenant(TENANT);
  let mut snap = snapshot(&[]);
  if let Some(role) = snap
    .role_li
    .iter_mut()
    .find(|role| role.name.as_str() == DEFAULT_USER)
  {
    role.credential = AuthCredential::None;
  }
  auth.install_snapshot(snap).expect("valid ACL snapshot");
  auth
}

/// Builds one peer over the shared data keyspace.
fn shared_server(cluster: &MockCluster) -> MockServer {
  cluster::attach(cluster, Rc::new(nopass_auth()), "valkey")
}

/// Runs one command against one peer.
fn run(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (Vec<u8>, SessionControl) {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control =
    block_on(server.execute(session, &owned, &mut out, &source.token())).expect("execute");
  (out.as_slice().to_vec(), control)
}

/// Opens one authenticated session on `server`.
fn login(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0);
  let (out, _) = run(server, &mut session, &["AUTH", "default@acme", ""]);
  assert_eq!(out, b"+OK\r\n");
  session
}

#[test]
fn cross_instance_overwrite_aborts_exec() {
  let cluster = cluster::new_cluster();
  let server_a = shared_server(&cluster);
  let server_b = shared_server(&cluster);
  let mut watcher = login(&server_a, 61);
  let mut writer = login(&server_b, 62);
  assert_eq!(
    run(&server_b, &mut writer, &["SET", "k", "v1"]).0,
    b"+OK\r\n"
  );
  assert_eq!(run(&server_a, &mut watcher, &["WATCH", "k"]).0, b"+OK\r\n");
  assert_eq!(
    run(&server_b, &mut writer, &["SET", "k", "v2"]).0,
    b"+OK\r\n"
  );
  run(&server_a, &mut watcher, &["MULTI"]);
  run(&server_a, &mut watcher, &["PING"]);
  let (out, _) = run(&server_a, &mut watcher, &["EXEC"]);
  assert_eq!(out, b"*-1\r\n");
  assert!(!watcher.txn.has_watch());
}

#[test]
fn cross_instance_creation_aborts_exec() {
  let cluster = cluster::new_cluster();
  let server_a = shared_server(&cluster);
  let server_b = shared_server(&cluster);
  let mut watcher = login(&server_a, 63);
  let mut writer = login(&server_b, 64);
  assert_eq!(
    run(&server_a, &mut watcher, &["WATCH", "fresh"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server_b, &mut writer, &["SET", "fresh", "v"]).0,
    b"+OK\r\n"
  );
  run(&server_a, &mut watcher, &["MULTI"]);
  run(&server_a, &mut watcher, &["PING"]);
  let (out, _) = run(&server_a, &mut watcher, &["EXEC"]);
  assert_eq!(out, b"*-1\r\n");
}

#[test]
fn cross_instance_delete_aborts_exec() {
  let cluster = cluster::new_cluster();
  let server_a = shared_server(&cluster);
  let server_b = shared_server(&cluster);
  let mut watcher = login(&server_a, 65);
  let mut writer = login(&server_b, 66);
  assert_eq!(
    run(&server_b, &mut writer, &["SET", "gone", "v"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server_a, &mut watcher, &["WATCH", "gone"]).0,
    b"+OK\r\n"
  );
  assert_eq!(run(&server_b, &mut writer, &["DEL", "gone"]).0, b":1\r\n");
  run(&server_a, &mut watcher, &["MULTI"]);
  run(&server_a, &mut watcher, &["PING"]);
  let (out, _) = run(&server_a, &mut watcher, &["EXEC"]);
  assert_eq!(out, b"*-1\r\n");
}

#[test]
fn unchanged_watched_key_commits() {
  let cluster = cluster::new_cluster();
  let server_a = shared_server(&cluster);
  let server_b = shared_server(&cluster);
  let mut watcher = login(&server_a, 67);
  let mut other = login(&server_b, 68);
  assert_eq!(
    run(&server_b, &mut other, &["SET", "stable", "v"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server_a, &mut watcher, &["WATCH", "stable"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server_b, &mut other, &["SET", "unrelated", "v"]).0,
    b"+OK\r\n"
  );
  run(&server_a, &mut watcher, &["MULTI"]);
  run(&server_a, &mut watcher, &["PING"]);
  let (out, _) = run(&server_a, &mut watcher, &["EXEC"]);
  assert_eq!(out, b"*1\r\n+PONG\r\n");
}
