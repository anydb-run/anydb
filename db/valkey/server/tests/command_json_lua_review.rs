//! Atomic string expiry, JSON accounting/protocol and read-only script tests.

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
async fn getdel_and_getex_are_atomic() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SET", "d", "v"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETDEL", "d"])).await;
  assert_eq!(out, b"$1\r\nv\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["EXISTS", "d"])).await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETDEL", "missing"])).await;
  assert_eq!(out, b"$-1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["HSET", "h", "f", "v"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETDEL", "h"])).await;
  assert!(text(&out).starts_with("-WRONGTYPE"), "got {}", text(&out));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["EXISTS", "h"])).await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SET", "e", "v"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETEX", "e", "EX", "10"])).await;
  assert_eq!(out, b"$1\r\nv\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["TTL", "e"])).await;
  assert!(
    text(&out).starts_with(':') && out != b":-1\r\n",
    "got {}",
    text(&out)
  );
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETEX", "e", "EX", "0"])).await;
  assert_eq!(text(&out), "-ERR invalid expire time\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["EXISTS", "e"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETEX", "e", "PERSIST"])).await;
  assert_eq!(out, b"$1\r\nv\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["TTL", "e"])).await;
  assert_eq!(out, b":-1\r\n");
}

#[hio::test]
async fn json_del_subpath_subtracts_only_the_difference() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.SET", "j", "$", r#"{"a":1,"b":2}"#]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.DEL", "j", "$.a"])).await;
  assert_eq!(out, b":1\r\n");
  assert!(
    session.usage.logical_byte_delta < before,
    "a sub-path delete must subtract its payload"
  );
  let before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.DEL", "j"])).await;
  assert_eq!(out, b":1\r\n");
  assert!(
    session.usage.logical_byte_delta < before,
    "a root delete must subtract the whole document"
  );
}

#[hio::test]
async fn json_resp_marks_containers_and_types_scalars() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.SET", "j", "$", r#"{"a":[1,2],"b":true}"#]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.RESP", "j", "$"])).await;
  assert_eq!(
    text(&out),
    "*1\r\n*5\r\n$1\r\n{\r\n$1\r\na\r\n*3\r\n$1\r\n[\r\n:1\r\n:2\r\n$1\r\nb\r\n$4\r\ntrue\r\n"
  );
}

#[hio::test]
async fn eval_reports_its_logical_payload_delta() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let before = session.usage.logical_byte_delta;
  let script = b"redis.call('SET', KEYS[1], 'abcd') return 1";
  let (out, _) = run_cmd(&server, &mut session, &[b"EVAL", script, b"1", b"lk"]).await;
  assert_eq!(out, b":1\r\n");
  assert!(
    session.usage.logical_byte_delta > before,
    "a script payload write must reach the session usage"
  );
}

#[hio::test]
async fn fcall_ro_allows_read_only_json_and_ft_commands_only() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let lib = br#"#!lua name=ro_review
redis.register_function{ function_name = 'ro_json', callback = function(keys, args)
  return redis.call('JSON.GET', keys[1])
end, flags = { 'no-writes' } }
redis.register_function{ function_name = 'ro_ft', callback = function(keys, args)
  return redis.call('FT.SEARCH', args[1], '*')
end, flags = { 'no-writes' } }
redis.register_function{ function_name = 'ro_bad', callback = function(keys, args)
  return redis.call('JSON.SET', keys[1], '$', '1')
end, flags = { 'no-writes' } }
"#;
  let (out, _) = run_cmd(&server, &mut session, &[b"FUNCTION", b"LOAD", lib]).await;
  assert_eq!(out, b"$9\r\nro_review\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.SET", "j", "$", r#"{"a":1}"#]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.CREATE",
      "ridx",
      "PREFIX",
      "1",
      "doc:",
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
    &arg_li(&["HSET", "doc:1", "title", "hello"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FCALL_RO", "ro_json", "1", "j"]),
  )
  .await;
  assert!(text(&out).contains(r#""a":1"#), "got {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FCALL_RO", "ro_ft", "0", "ridx"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "FCALL_RO must allow FT.SEARCH, got {}",
    text(&out)
  );
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FCALL_RO", "ro_bad", "1", "j"]),
  )
  .await;
  assert!(
    text(&out).contains("Write commands are not allowed from read-only scripts"),
    "a write inside a no-writes function must be denied, got {}",
    text(&out)
  );
}
