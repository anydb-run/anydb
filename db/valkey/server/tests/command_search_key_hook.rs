//! Key-command suites proving that `DEL`, `RENAME` and `COPY` maintain the
//! persisted search index.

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

fn text(raw: &[u8]) -> String {
  String::from_utf8_lossy(raw).into_owned()
}

fn arg_li<'a>(raw: &'a [&'a str]) -> Vec<&'a [u8]> {
  raw.iter().map(|arg| arg.as_bytes()).collect()
}

#[hio::test]
async fn search_key_commands_track_index() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.CREATE",
      "kidx",
      "PREFIX",
      "1",
      "k:",
      "SCHEMA",
      "title",
      "TEXT",
    ]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HSET", "k:1", "title", "move me"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["RENAME", "k:1", "k:2"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "kidx", "move"]),
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("k:2"),
    "rename must move the indexed document, got {reply}"
  );

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["COPY", "k:2", "k:3"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "kidx", "move"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*5\r\n:2\r\n"),
    "copy must index the destination document"
  );

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["DEL", "k:2", "k:3"])).await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT.SEARCH", "kidx", "*"])).await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "deleted keys must leave the index"
  );
}
