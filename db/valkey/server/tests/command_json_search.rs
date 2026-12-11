//! End-to-end RESP suites for the `JSON.*` and `FT.*` command families.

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
async fn json_document_family_and_logical_bytes() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  let doc = r#"{"name":"ada","age":30,"ok":true,"tags":["a","b"],"nested":{"x":1}}"#;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.SET", "j", "$", doc])).await;
  assert_eq!(out, b"+OK\r\n");
  assert!(
    session.usage.logical_byte_delta >= i64::try_from(doc.len()).unwrap_or(0),
    "JSON.SET must report the written payload bytes, got {}",
    session.usage.logical_byte_delta
  );

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.GET", "j", "$.name"])).await;
  assert_eq!(text(&out), "$5\r\n\"ada\"\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.TYPE", "j", "$.name"]),
  )
  .await;
  assert_eq!(text(&out), "*1\r\n$6\r\nstring\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.STRLEN", "j", "$.name"]),
  )
  .await;
  assert_eq!(text(&out), "*1\r\n:3\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.STRAPPEND", "j", "$.name", "!"]),
  )
  .await;
  assert_eq!(out, b":4\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.NUMINCRBY", "j", "$.age", "2"]),
  )
  .await;
  assert_eq!(text(&out), "$2\r\n32\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.NUMMULTBY", "j", "$.age", "2"]),
  )
  .await;
  assert_eq!(text(&out), "$2\r\n64\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.TOGGLE", "j", "$.ok"]),
  )
  .await;
  assert_eq!(out, b":0\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.ARRAPPEND", "j", "$.tags", "\"c\""]),
  )
  .await;
  assert_eq!(out, b":3\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.ARRINDEX", "j", "$.tags", "\"b\""]),
  )
  .await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.ARRLEN", "j", "$.tags"]),
  )
  .await;
  assert_eq!(text(&out), "*1\r\n:3\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.ARRINSERT", "j", "$.tags", "1", "\"z\""]),
  )
  .await;
  assert_eq!(out, b":4\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.ARRPOP", "j", "$.tags", "0"]),
  )
  .await;
  assert_eq!(text(&out), "$3\r\n\"a\"\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.ARRTRIM", "j", "$.tags", "0", "1"]),
  )
  .await;
  assert_eq!(out, b":2\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.OBJKEYS", "j", "$.nested"]),
  )
  .await;
  assert_eq!(text(&out), "*1\r\n*1\r\n$1\r\nx\r\n");

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.OBJLEN", "j", "$"])).await;
  assert_eq!(text(&out), "*1\r\n:5\r\n");

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.RESP", "j", "$.ok"])).await;
  assert_eq!(text(&out), "*1\r\n$5\r\nfalse\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.DEBUG", "MEMORY", "j", "$"]),
  )
  .await;
  let memory = text(&out);
  assert!(
    memory.starts_with(':') && memory != ":0\r\n",
    "JSON.DEBUG MEMORY must report a positive size, got {memory}"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.DEBUG", "DEPTH", "j", "$"]),
  )
  .await;
  assert_eq!(out, b":2\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.DEBUG", "FIELDS", "j", "$"]),
  )
  .await;
  let fields = text(&out);
  assert!(
    fields.starts_with(':') && fields != ":0\r\n",
    "JSON.DEBUG FIELDS must report fields, got {fields}"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.CLEAR", "j", "$.tags"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.MERGE", "j", "$", r#"{"extra":true}"#]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.MSET", "m1", "$", r#"{"a":1}"#, "m1", "$.b", "2"]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.MGET", "m1", "missing", "$.b"]),
  )
  .await;
  assert_eq!(text(&out), "*2\r\n$1\r\n2\r\n$-1\r\n");

  let before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.DEL", "j"])).await;
  assert_eq!(out, b":1\r\n");
  assert!(
    session.usage.logical_byte_delta < before,
    "JSON.DEL must report the removed payload bytes"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.FORGET", "m1", "$.a"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["EXISTS", "j"])).await;
  assert_eq!(out, b":0\r\n");
}

#[hio::test]
async fn search_hash_index_tracks_protocol_writes() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.CREATE",
      "hidx",
      "ON",
      "HASH",
      "PREFIX",
      "1",
      "doc:",
      "SCHEMA",
      "title",
      "TEXT",
      "year",
      "NUMERIC",
      "color",
      "TAG",
    ]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "HSET",
      "doc:1",
      "title",
      "hello world",
      "year",
      "2027",
      "color",
      "red",
    ]),
  )
  .await;
  assert_eq!(out, b":3\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "hidx", "hello"]),
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n"),
    "indexed hash must be searchable, got {reply}"
  );
  assert!(reply.contains("doc:1"), "hit key expected, got {reply}");
  assert!(
    reply.contains("title"),
    "projected field expected, got {reply}"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "hidx", "*", "LIMIT", "0", "10"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "star query must return the document"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HSET", "doc:1", "title", "updated value"]),
  )
  .await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "hidx", "hello"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "updated title must leave the old term unindexed"
  );
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "hidx", "updated"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "updated title must be searchable"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.AGGREGATE",
      "hidx",
      "*",
      "GROUPBY",
      "1",
      "@color",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
    ]),
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*2\r\n:1\r\n"),
    "aggregate must return one group, got {reply}"
  );
  assert!(reply.contains("red"), "group key expected, got {reply}");
  assert!(reply.contains("cnt"), "reducer alias expected, got {reply}");

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT.INFO", "hidx"])).await;
  let info = text(&out);
  assert!(info.contains("index_name"), "FT.INFO lacks index_name");
  assert!(info.contains("hidx"), "FT.INFO lacks the index name");
  assert!(info.contains("num_docs"), "FT.INFO lacks num_docs");

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT._LIST"])).await;
  assert_eq!(text(&out), "*1\r\n$4\r\nhidx\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.EXPLAIN", "hidx", "updated"]),
  )
  .await;
  assert!(
    out.starts_with(b"$"),
    "FT.EXPLAIN must return a bulk string"
  );
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.EXPLAINCLI", "hidx", "updated"]),
  )
  .await;
  assert!(out.starts_with(b"*"), "FT.EXPLAINCLI must return an array");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.ALTER", "hidx", "SCHEMA", "ADD", "body", "TEXT"]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.ALIASADD", "halias", "hidx"]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "halias", "updated"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "alias must resolve to the index"
  );
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.ALIASUPDATE", "halias", "hidx"]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT.ALIASDEL", "halias"])).await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.TAGVALS", "hidx", "color"]),
  )
  .await;
  assert_eq!(text(&out), "*1\r\n$3\r\nred\r\n");

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["HDEL", "doc:1", "title"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "hidx", "updated"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "deleted field must leave the index"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HDEL", "doc:1", "year", "color"]),
  )
  .await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT.SEARCH", "hidx", "*"])).await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "removing the hash must remove its document"
  );

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT.DROPINDEX", "hidx"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT._LIST"])).await;
  assert_eq!(text(&out), "*0\r\n");
}

#[hio::test]
async fn search_json_index_tracks_protocol_writes() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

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
      "jd:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
      "$.year",
      "AS",
      "year",
      "NUMERIC",
    ]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "JSON.SET",
      "jd:1",
      "$",
      r#"{"title":"document body","year":2020}"#,
    ]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "jidx", "document"]),
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n"),
    "indexed JSON document must be searchable, got {reply}"
  );
  assert!(reply.contains("jd:1"), "hit key expected, got {reply}");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "JSON.MSET",
      "jd:2",
      "$",
      r#"{"title":"second document","year":2021}"#,
    ]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "jidx", "document", "LIMIT", "0", "10"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*5\r\n:2\r\n"),
    "JSON.MSET must index the second document"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["JSON.SET", "jd:1", "$.title", r#""rewritten title""#]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "jidx", "document"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "rewritten title must drop the old term"
  );
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "jidx", "rewritten"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "rewritten title must be searchable"
  );

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["JSON.DEL", "jd:2"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.SEARCH", "jidx", "second"]),
  )
  .await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "deleted JSON document must leave the index"
  );

  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["FT.DROPINDEX", "jidx"])).await;
  assert_eq!(out, b"+OK\r\n");
}

#[hio::test]
async fn search_cursor_pages_and_deletes() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.CREATE",
      "cidx",
      "PREFIX",
      "1",
      "c:",
      "SCHEMA",
      "title",
      "TEXT",
    ]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  for key in ["c:1", "c:2"] {
    let (out, _) = run_cmd(
      &server,
      &mut session,
      &arg_li(&["HSET", key, "title", "alpha beta"]),
    )
    .await;
    assert_eq!(out, b":1\r\n");
  }

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.SEARCH",
      "cidx",
      "alpha",
      "LIMIT",
      "0",
      "1",
      "WITHCURSOR",
      "COUNT",
      "1",
    ]),
  )
  .await;
  let cursor = last_integer(&out);
  assert!(
    cursor > 0,
    "first page must open a cursor, got {}",
    text(&out)
  );
  assert!(
    text(&out).starts_with("*4\r\n:2\r\n"),
    "first cursor page must report the full total, got {}",
    text(&out)
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.CURSOR",
      "READ",
      "cidx",
      &cursor.to_string(),
      "COUNT",
      "1",
    ]),
  )
  .await;
  assert_eq!(
    last_integer(&out),
    0,
    "last cursor page must close the cursor, got {}",
    text(&out)
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "FT.SEARCH",
      "cidx",
      "alpha",
      "LIMIT",
      "0",
      "1",
      "WITHCURSOR",
      "COUNT",
      "1",
    ]),
  )
  .await;
  let cursor = last_integer(&out);
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["FT.CURSOR", "DEL", "cidx", &cursor.to_string()]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
}

fn last_integer(raw: &[u8]) -> i64 {
  let reply = text(raw);
  let trimmed = reply.trim_end();
  let start = trimmed.rfind(':').expect("integer prefix");
  trimmed[start + 1..].parse().expect("integer reply")
}
