//! Search-hook, cross-database COPY, ACL and FLUSHDB regressions.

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

fn policy(clause_li: &[&[u8]]) -> AclPolicy {
  let mut policy = AclPolicy::default();
  for clause in clause_li {
    policy.apply_clause(clause).expect("clause");
  }
  policy
}

fn vector<'a>(name: &'a str, field: &'a str) -> Vec<&'a [u8]> {
  vec![
    b"FT.CREATE".as_slice(),
    name.as_bytes(),
    b"ON".as_slice(),
    b"HASH",
    b"PREFIX",
    b"1",
    b"doc:",
    b"SCHEMA",
    field.as_bytes(),
    b"VECTOR",
    b"HNSW",
    b"6",
    b"TYPE",
    b"FLOAT32",
    b"DIM",
    b"2",
    b"DISTANCE_METRIC",
    b"L2",
  ]
}

fn raw_vector() -> Vec<u8> {
  let mut raw = Vec::with_capacity(8);
  for value in [1.0_f32, 2.0] {
    raw.extend_from_slice(&value.to_le_bytes());
  }
  raw
}

#[hio::test]
async fn copy_into_another_database_refreshes_the_target_index() {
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

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SELECT", "1"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.CREATE",
      "didx",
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
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SELECT", "0"])).await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["COPY", "k:1", "k:2", "DB", "1"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "kidx", "move"]),
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("k:1") && !reply.contains("k:2"),
    "a cross-database copy must not leak into the source index, got {reply}"
  );

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SELECT", "1"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "didx", "move"]),
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("k:2"),
    "the copied destination must be indexed in its own database, got {reply}"
  );
}

#[hio::test]
async fn copy_db_is_denied_when_the_destination_database_is_out_of_scope() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SET", "k:1", "v"])).await;
  assert_eq!(out, b"+OK\r\n");
  session.policy = policy(&[b"db=0"]);
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["COPY", "k:1", "k:2", "DB", "1"]),
  )
  .await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "a cross-database copy outside the ACL db scope must be denied, got {}",
    text(&out)
  );
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["COPY", "k:1", "k:2"])).await;
  assert_eq!(out, b":1\r\n");
}

#[hio::test]
async fn json_commands_check_every_key_position() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  session.policy = policy(&[b"~allowed:*"]);
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.SET", "denied", "$", "1"]),
  )
  .await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.SET", "allowed:j", "$", r#"{"a":1}"#]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.GET", "denied", "$"])).await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.MGET", "denied", "allowed:j", "$"]),
  )
  .await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.MSET", "allowed:j", "$.a", "2", "denied", "$.a", "3"]),
  )
  .await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.DEBUG", "MEMORY", "allowed:j"]),
  )
  .await;
  assert!(text(&out).starts_with(':'), "got {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.DEBUG", "MEMORY", "denied"]),
  )
  .await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
}

#[hio::test]
async fn every_vector_index_is_flushed_and_binary_params_roundtrip() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  for name in ["v1", "v2"] {
    let cmd = vector(name, "vec");
    let (out, _) = run_cmd(&server, &mut session, &cmd).await;
    assert_eq!(out, b"+OK\r\n", "FT.CREATE {name}: {}", text(&out));
  }
  let raw = raw_vector();
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"HSET", b"doc:1", b"vec", raw.as_slice()],
  )
  .await;
  assert_eq!(out, b":1\r\n");

  for name in ["v1", "v2"] {
    let query = b"*=>[KNN 1 @vec $blob AS score]";
    let (out, _) = run_cmd(
      &server,
      &mut session,
      &[
        b"FT.SEARCH",
        name.as_bytes(),
        query,
        b"PARAMS",
        b"2",
        b"blob",
        raw.as_slice(),
      ],
    )
    .await;
    let reply = text(&out);
    assert!(
      reply.starts_with("*3\r\n:1\r\n") && reply.contains("doc:1"),
      "index {name} must return the binary-vector document, got {reply}"
    );
  }

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FLUSHDB"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT._LIST"])).await;
  assert_eq!(out, b"*0\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT.SEARCH", "v1", "*"])).await;
  assert!(
    text(&out).starts_with("-ERR"),
    "a flushed index must be gone, got {}",
    text(&out)
  );
}
