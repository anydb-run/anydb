//! A blocked list command must rebind its queue engine after a rotation.
//!
//! `FLUSHDB` rotates the physical range and drops the pinned engine while the
//! consumer still holds that engine's `Rc`. The command has to observe the
//! invalidated binding, reopen the fresh engine and serve the element the
//! producer wrote to the new range instead of timing out on the retired one.

mod support;

use anydb_base::{AuthCredential, KeyspaceId};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeySession};
use anydb_valkey_store::ValkeyKeyspace;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::snapshot::{DEFAULT_USER, MockAuthPlane, MockServer, TENANT, snapshot};

fn mock_server() -> MockServer {
  let cluster = MockCluster::new();
  let keyspace_id = KeyspaceId::new(1).expect("ks");
  let client = MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, "valkey"));
  let keyspace = ValkeyKeyspace::new(keyspace_id, "valkey");
  support::snapshot::server_data(auth_default_nopass(), client, keyspace)
}

fn auth_default_nopass() -> MockAuthPlane {
  let auth = support::snapshot::auth_plane(8).with_default_tenant(TENANT);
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

async fn default_session(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0);
  let (out, _) = run_cmd(server, &mut session, &[b"AUTH", b"default@acme", b""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

async fn run_cmd(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&[u8]],
) -> (Vec<u8>, SessionControl) {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = server
    .execute(session, &owned, &mut out, &source.token())
    .await
    .expect("execute");
  (out.as_slice().to_vec(), control)
}

fn arg_li<'a>(raw: &'a [&'a str]) -> Vec<&'a [u8]> {
  raw.iter().map(|arg| arg.as_bytes()).collect()
}

#[hio::test]
async fn blocked_move_rebinds_after_flush_rotation() {
  let server = mock_server();
  let mut consumer = default_session(&server, 1).await;
  let mut admin = default_session(&server, 2).await;

  let (moved, ()) = support::block_on(support::join2(
    run_cmd(
      &server,
      &mut consumer,
      &arg_li(&["BLMOVE", "src", "dst", "LEFT", "RIGHT", "5"]),
    ),
    async {
      // The consumer registers its waiter before this future runs, so the
      // flush reaches a live blocked queue and invalidates its binding.
      let (out, _) = run_cmd(&server, &mut admin, &arg_li(&["FLUSHDB"])).await;
      assert_eq!(out, b"+OK\r\n");
      let (out, _) = run_cmd(&server, &mut admin, &arg_li(&["LPUSH", "src", "item"])).await;
      assert_eq!(out, b":1\r\n");
    },
  ));

  assert_eq!(moved.0, b"$4\r\nitem\r\n");
  let (out, _) = run_cmd(&server, &mut admin, &arg_li(&["LRANGE", "dst", "0", "-1"])).await;
  assert_eq!(out, b"*1\r\n$4\r\nitem\r\n");
}

#[hio::test]
async fn blocked_pop_rebinds_after_flush_rotation() {
  let server = mock_server();
  let mut consumer = default_session(&server, 1).await;
  let mut admin = default_session(&server, 2).await;

  let (popped, ()) = support::block_on(support::join2(
    run_cmd(&server, &mut consumer, &arg_li(&["BLPOP", "wait", "5"])),
    async {
      let (out, _) = run_cmd(&server, &mut admin, &arg_li(&["FLUSHDB"])).await;
      assert_eq!(out, b"+OK\r\n");
      let (out, _) = run_cmd(&server, &mut admin, &arg_li(&["RPUSH", "wait", "item"])).await;
      assert_eq!(out, b":1\r\n");
    },
  ));

  assert_eq!(popped.0, b"*2\r\n$4\r\nwait\r\n$4\r\nitem\r\n");
}
