//! One-transaction index maintenance, `PARAMS` vectors and expiry deletion.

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

fn raw_vector() -> Vec<u8> {
  let mut raw = Vec::with_capacity(8);
  for value in [1.0_f32, 2.0] {
    raw.extend_from_slice(&value.to_le_bytes());
  }
  raw
}

fn vector_cmd<'a>(name: &'a str, prefix: &'a str) -> Vec<&'a [u8]> {
  vec![
    b"FT.CREATE".as_slice(),
    name.as_bytes(),
    b"ON".as_slice(),
    b"HASH",
    b"PREFIX",
    b"1",
    prefix.as_bytes(),
    b"SCHEMA",
    b"vec",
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

async fn knn_hit(
  server: &MockServer,
  session: &mut ValkeySession,
  index: &str,
  blob: &[u8],
) -> bool {
  let (out, _) = run_cmd(
    server,
    session,
    &[
      b"FT.SEARCH",
      index.as_bytes(),
      b"*=>[KNN 1 @vec $blob AS score]",
      b"PARAMS",
      b"2",
      b"blob",
      blob,
    ],
  )
  .await;
  text(&out).starts_with("*3\r\n:1\r\n")
}

#[hio::test]
async fn one_transaction_keeps_every_hash_and_vector_index() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.CREATE",
      "tidx",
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
  let (out, _) = run_cmd(&server, &mut session, &vector_cmd("vidx", "doc:")).await;
  assert_eq!(out, b"+OK\r\n");

  let raw = raw_vector();
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"HSET",
      b"doc:1",
      b"title",
      b"alpha",
      b"vec",
      raw.as_slice(),
    ],
  )
  .await;
  assert_eq!(out, b":2\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "tidx", "alpha"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n") && text(&out).contains("doc:1"),
    "the text index must observe the write in the same commit, got {}",
    text(&out)
  );
  assert!(
    knn_hit(&server, &mut session, "vidx", &raw).await,
    "the vector index of the same transaction must return the document"
  );

  // The update commits data and both index rows together; the old term
  // disappears and the new one is visible at once.
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"HSET", b"doc:1", b"title", b"beta"],
  )
  .await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "tidx", "alpha"]),
  )
  .await;
  assert_eq!(text(&out), "*1\r\n:0\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "tidx", "beta"]),
  )
  .await;
  assert!(text(&out).starts_with("*3\r\n:1\r\n"));
}

#[hio::test]
async fn deleting_a_key_flushes_only_its_vector_index() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &vector_cmd("vidx", "doc:")).await;
  assert_eq!(out, b"+OK\r\n");
  let raw = raw_vector();
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"HSET", b"doc:1", b"vec", raw.as_slice()],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  assert!(knn_hit(&server, &mut session, "vidx", &raw).await);

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["DEL", "doc:1"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"FT.SEARCH",
      b"vidx",
      b"*=>[KNN 1 @vec $blob AS score]",
      b"PARAMS",
      b"2",
      b"blob",
      raw.as_slice(),
    ],
  )
  .await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "a deleted key must leave its vector index, got {}",
    text(&out)
  );
}

#[hio::test]
async fn hash_and_json_indexes_claim_only_their_own_kind() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.CREATE",
      "hidx",
      "PREFIX",
      "1",
      "shared:",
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
    &arg_li(&[
      "FT.CREATE",
      "jidx",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "shared:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
    ]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.SET", "shared:1", "$", r#"{"title":"jsonvalue"}"#]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "jidx", "jsonvalue"]),
  )
  .await;
  assert!(text(&out).starts_with("*3\r\n:1\r\n"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "hidx", "jsonvalue"]),
  )
  .await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "a hash index must not claim a JSON document"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HSET", "shared:2", "title", "hashvalue"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "hidx", "hashvalue"]),
  )
  .await;
  assert!(text(&out).starts_with("*3\r\n:1\r\n"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "jidx", "hashvalue"]),
  )
  .await;
  assert_eq!(text(&out), "*1\r\n:0\r\n");
}

#[hio::test]
async fn past_absolute_deadlines_remove_indexed_keys_and_fields() {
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
    &arg_li(&["HSET", "doc:1", "title", "expired"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["EXPIREAT", "doc:1", "1"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "kidx", "expired"]),
  )
  .await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "EXPIREAT with a past deadline must clear the index"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HSET", "doc:2", "title", "fieldgone", "keep", "value"]),
  )
  .await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HEXPIREAT", "doc:2", "1", "FIELDS", "1", "title"]),
  )
  .await;
  assert_eq!(text(&out), "*1\r\n:2\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "kidx", "fieldgone"]),
  )
  .await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "HEXPIREAT with a past deadline must reindex the remaining fields"
  );
}

#[hio::test]
async fn params_accept_binary_and_text_vectors_and_keep_field_names() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &vector_cmd("vidx", "doc:")).await;
  assert_eq!(out, b"+OK\r\n");
  let raw = raw_vector();
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"HSET", b"doc:1", b"vec", raw.as_slice()],
  )
  .await;
  assert_eq!(out, b":1\r\n");

  assert!(
    knn_hit(&server, &mut session, "vidx", &raw).await,
    "a binary dim * 4 vector parameter must reach the KNN search"
  );
  assert!(
    knn_hit(&server, &mut session, "vidx", b"[1,2]").await,
    "a textual vector parameter must reach the KNN search"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.CREATE",
      "ridx",
      "PREFIX",
      "1",
      "t:",
      "SCHEMA",
      "PARAMS",
      "TEXT",
    ]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HSET", "t:1", "PARAMS", "word"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");

  // `PARAMS` here is a RETURN field name, not the parameter clause.
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "ridx", "word", "RETURN", "1", "PARAMS"]),
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("PARAMS") && reply.contains("word"),
    "a RETURN field named PARAMS must not be swallowed, got {reply}"
  );
}
