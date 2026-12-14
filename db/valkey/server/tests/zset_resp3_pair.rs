//! Sorted-set `WITHSCORES` replies nest each `[member, score]` pair on RESP3.

mod support;
use anydb_base::{AuthCredential, KeyspaceId};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeySession};
use anydb_valkey_store::ValkeyKeyspace;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::snapshot::{DEFAULT_USER, MockServer, TENANT, auth_plane, snapshot};

fn mock_server() -> MockServer {
  let cluster = MockCluster::new();
  let keyspace_id = KeyspaceId::new(1).expect("ks");
  let client = MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, "valkey"));
  let keyspace = ValkeyKeyspace::new(keyspace_id, "valkey");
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
  support::snapshot::server_data(auth, client, keyspace)
}

async fn session(server: &MockServer, version: RespVersion) -> ValkeySession {
  let mut session = ValkeySession::new(version, 1, [7; 16], 0);
  let (out, _) = run(server, &mut session, &["AUTH", "default@acme", ""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

async fn run(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (Vec<u8>, SessionControl) {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = server
    .execute(session, &owned, &mut out, &source.token())
    .await
    .expect("execute");
  (out.as_slice().to_vec(), control)
}

const FLAT: &[u8] = b"*4\r\n$1\r\na\r\n$3\r\n1.5\r\n$1\r\nb\r\n$1\r\n2\r\n";
const NESTED: &[u8] = b"*2\r\n*2\r\n$1\r\na\r\n$3\r\n1.5\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n";

#[hio::test]
async fn zrange_with_scores_nests_pairs_only_on_resp3() {
  let server = mock_server();
  let mut session = session(&server, RespVersion::Resp2).await;
  run(&server, &mut session, &["ZADD", "z", "1.5", "a", "2", "b"]).await;
  let (out, _) = run(
    &server,
    &mut session,
    &["ZRANGE", "z", "0", "-1", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, FLAT);

  let (out, _) = run(&server, &mut session, &["HELLO", "3"]).await;
  assert!(out.starts_with(b"%"));
  let (out, _) = run(
    &server,
    &mut session,
    &["ZRANGE", "z", "0", "-1", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, NESTED);
  let (out, _) = run(
    &server,
    &mut session,
    &["ZRANGEBYSCORE", "z", "1", "3", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, NESTED);
  let (out, _) = run(
    &server,
    &mut session,
    &["ZREVRANGE", "z", "0", "-1", "WITHSCORES"],
  )
  .await;
  assert_eq!(
    out,
    b"*2\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n*2\r\n$1\r\na\r\n$3\r\n1.5\r\n"
  );
}

#[hio::test]
async fn zpop_and_algebra_nest_pairs_on_resp3() {
  let server = mock_server();
  let mut session = session(&server, RespVersion::Resp3).await;
  run(
    &server,
    &mut session,
    &["ZADD", "pop", "1.5", "a", "2", "b"],
  )
  .await;
  let (out, _) = run(&server, &mut session, &["ZPOPMAX", "pop", "1"]).await;
  assert_eq!(out, b"*1\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n");

  run(&server, &mut session, &["ZADD", "a", "1", "x", "2", "y"]).await;
  run(&server, &mut session, &["ZADD", "b", "3", "y", "4", "z"]).await;
  let (out, _) = run(
    &server,
    &mut session,
    &["ZUNION", "2", "a", "b", "WITHSCORES"],
  )
  .await;
  assert_eq!(
    out,
    b"*3\r\n*2\r\n$1\r\nx\r\n$1\r\n1\r\n*2\r\n$1\r\nz\r\n$1\r\n4\r\n*2\r\n$1\r\ny\r\n$1\r\n5\r\n"
  );
  let (out, _) = run(&server, &mut session, &["ZDIFF", "1", "a", "WITHSCORES"]).await;
  assert_eq!(
    out,
    b"*2\r\n*2\r\n$1\r\nx\r\n$1\r\n1\r\n*2\r\n$1\r\ny\r\n$1\r\n2\r\n"
  );
}

#[hio::test]
async fn zrandmember_and_scripts_follow_session_resp_version() {
  let server = mock_server();
  let mut session = session(&server, RespVersion::Resp2).await;
  run(&server, &mut session, &["ZADD", "zr", "1.5", "only"]).await;
  let (out, _) = run(
    &server,
    &mut session,
    &["ZRANDMEMBER", "zr", "1", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, b"*2\r\n$4\r\nonly\r\n$3\r\n1.5\r\n");

  let (out, _) = run(&server, &mut session, &["HELLO", "3"]).await;
  assert!(out.starts_with(b"%"));
  let (out, _) = run(
    &server,
    &mut session,
    &["ZRANDMEMBER", "zr", "1", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, b"*1\r\n*2\r\n$4\r\nonly\r\n$3\r\n1.5\r\n");

  // A default script keeps RESP2 even on a RESP3 connection.
  let (out, _) = run(
    &server,
    &mut session,
    &[
      "EVAL",
      "return redis.call('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES')",
      "1",
      "zr",
    ],
  )
  .await;
  assert_eq!(out, b"*2\r\n$4\r\nonly\r\n$3\r\n1.5\r\n");

  // `redis.setresp(3)` makes the same call emit nested pairs.
  let (out, _) = run(
    &server,
    &mut session,
    &[
      "EVAL",
      "redis.setresp(3) return redis.call('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES')",
      "1",
      "zr",
    ],
  )
  .await;
  assert_eq!(out, b"*1\r\n*2\r\n$4\r\nonly\r\n$3\r\n1.5\r\n");
}
