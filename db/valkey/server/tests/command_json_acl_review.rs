//! ACL verdicts of incomplete and unknown `JSON.*` invocations.

mod support;
use anydb_base::{AuthCredential, KeyspaceId};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{AclPolicy, SessionControl, ValkeySession};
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

fn restricted_policy() -> AclPolicy {
  let mut policy = AclPolicy::default();
  policy.apply_clause(b"~app:*").expect("key clause");
  policy
}

#[hio::test]
async fn full_access_user_reaches_the_command_handler_for_json_errors() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  // A missing key argument is an arity error, not a key-permission denial.
  let (out, _) = run_cmd(&server, &mut session, &[b"JSON.GET"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("-ERR wrong number of arguments for 'JSON.GET'"),
    "an incomplete JSON.GET must report arity, got {reply}"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.UNKNOWN", "some:key"]),
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("-ERR unknown command"),
    "an unknown JSON command must reach the dispatcher, got {reply}"
  );
}

#[hio::test]
async fn restricted_user_still_fails_closed_on_unreachable_json_keys() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  session.policy = restricted_policy();

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.GET", "denied", "$"])).await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "a restricted user must not read an unauthorized key, got {}",
    text(&out)
  );

  // An unknown JSON command under a restricted key policy fails closed.
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.UNKNOWN", "denied"])).await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "a restricted user must fail closed on an unknown JSON command, got {}",
    text(&out)
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.SET", "app:j", "$", r#"{"a":1}"#]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.GET", "app:j"])).await;
  assert!(
    text(&out).contains("\"a\":1"),
    "an authorized key must stay readable, got {}",
    text(&out)
  );
}
