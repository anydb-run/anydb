//! Regression tests for `PUBLISH` and `SPUBLISH` issued from Lua scripts.
//!
//! Redisson unlock and semaphore release scripts call the publish command
//! through `ARGV`, so the script host must route both names instead of falling
//! into the unknown-command branch.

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
  let out = run_cmd(server, &mut session, &["AUTH", "default@acme", ""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

async fn run_cmd(server: &MockServer, session: &mut ValkeySession, arg_li: &[&str]) -> Vec<u8> {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = server
    .execute(session, &owned, &mut out, &source.token())
    .await
    .expect("execute");
  assert_eq!(control, SessionControl::Continue);
  out.as_slice().to_vec()
}

#[hio::test]
async fn script_publish_reaches_the_pubsub_registry() {
  let server = mock_server();
  let mut session = default_session(&server, 21).await;
  let script = "return redis.call(ARGV[1], KEYS[1], ARGV[2])";
  let out = run_cmd(
    &server,
    &mut session,
    &["EVAL", script, "1", "channel", "PUBLISH", "payload"],
  )
  .await;
  assert_eq!(out, b":0\r\n");
  let out = run_cmd(
    &server,
    &mut session,
    &["EVAL", script, "1", "channel", "SPUBLISH", "payload"],
  )
  .await;
  assert_eq!(out, b":0\r\n");
}

#[hio::test]
async fn script_publish_rejects_a_missing_payload() {
  let server = mock_server();
  let mut session = default_session(&server, 22).await;
  let out = run_cmd(
    &server,
    &mut session,
    &["EVAL", "return redis.call('PUBLISH', 'channel')", "0"],
  )
  .await;
  assert!(
    out.starts_with(b"-ERR"),
    "missing payload must be a script error: {}",
    String::from_utf8_lossy(&out)
  );
}
