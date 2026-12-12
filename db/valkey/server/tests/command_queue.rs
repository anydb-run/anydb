//! End-to-end RESP suites for list, blocking-pop and stream commands.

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
async fn list_family_roundtrip() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let mut before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["RPUSH", "q", "a", "b", "c"]),
  )
  .await;
  assert_eq!(out, b":3\r\n");
  assert!(session.usage.logical_byte_delta > before);
  before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LPUSH", "q", "z"])).await;
  assert_eq!(out, b":4\r\n");
  assert!(session.usage.logical_byte_delta > before);
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LLEN", "q"])).await;
  assert_eq!(out, b":4\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LINDEX", "q", "0"])).await;
  assert_eq!(out, b"$1\r\nz\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LRANGE", "q", "0", "-1"])).await;
  assert_eq!(out, b"*4\r\n$1\r\nz\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LSET", "q", "0", "y"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["LINSERT", "q", "BEFORE", "y", "w"]),
  )
  .await;
  assert_eq!(out, b":5\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LPOS", "q", "b"])).await;
  assert_eq!(out, b":3\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LREM", "q", "0", "w"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LTRIM", "q", "0", "1"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LLEN", "q"])).await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["LMOVE", "q", "q2", "LEFT", "RIGHT"]),
  )
  .await;
  assert_eq!(out, b"$1\r\ny\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["LMPOP", "2", "q", "q2", "LEFT", "COUNT", "5"]),
  )
  .await;
  assert!(text(&out).starts_with("*2\r\n$1\r\nq\r\n"));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LPUSHX", "none", "x"])).await;
  assert_eq!(out, b":0\r\n");
  let before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["LPOP", "q2"])).await;
  assert_eq!(out, b"$1\r\ny\r\n");
  assert!(session.usage.logical_byte_delta < before);
}

#[hio::test]
async fn rpoplpush_moves_and_rotates() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["RPUSH", "src", "a", "b", "c"]),
  )
  .await;
  assert_eq!(out, b":3\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["RPOPLPUSH", "src", "dst"])).await;
  assert_eq!(out, b"$1\r\nc\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["LRANGE", "src", "0", "-1"]),
  )
  .await;
  assert_eq!(out, b"*2\r\n$1\r\na\r\n$1\r\nb\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["LRANGE", "dst", "0", "-1"]),
  )
  .await;
  assert_eq!(out, b"*1\r\n$1\r\nc\r\n");
  // A self-move rotates the list instead of duplicating the tail.
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["RPOPLPUSH", "src", "src"])).await;
  assert_eq!(out, b"$1\r\nb\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["LRANGE", "src", "0", "-1"]),
  )
  .await;
  assert_eq!(out, b"*2\r\n$1\r\nb\r\n$1\r\na\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["RPOPLPUSH", "none", "dst"]),
  )
  .await;
  assert_eq!(out, b"$-1\r\n");
  // BullMQ calls RPOPLPUSH from Lua, so the script host must dispatch it too.
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"EVAL",
      b"return redis.call('RPOPLPUSH', KEYS[1], KEYS[2])",
      b"2",
      b"src",
      b"dst",
    ],
  )
  .await;
  assert_eq!(out, b"$1\r\na\r\n");
}

#[hio::test]
async fn blocking_pop_wakes_on_push() {
  let server = mock_server();
  let mut consumer = default_session(&server, 1).await;
  let mut producer = default_session(&server, 2).await;
  let (blpop, push) = support::block_on(support::join2(
    run_cmd(&server, &mut consumer, &arg_li(&["BLPOP", "wake", "1"])),
    run_cmd(&server, &mut producer, &arg_li(&["RPUSH", "wake", "item"])),
  ));
  assert_eq!(push.0, b":1\r\n");
  assert_eq!(blpop.0, b"*2\r\n$4\r\nwake\r\n$4\r\nitem\r\n");
}

#[hio::test]
async fn blocking_commands_time_out_as_null() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let cmd_li: [&[&str]; 6] = [
    &["BLPOP", "none", "0.05"],
    &["BRPOP", "none", "0.05"],
    &["BLMOVE", "none", "dst", "LEFT", "RIGHT", "0.05"],
    &["BLMPOP", "0.05", "1", "none", "LEFT"],
    &["BZPOPMIN", "none", "0.05"],
    &["BZMPOP", "0.05", "1", "none", "MIN"],
  ];
  for cmd in cmd_li {
    let (out, _) = run_cmd(&server, &mut session, &arg_li(cmd)).await;
    assert_eq!(out, b"$-1\r\n", "blocking command must time out as null");
  }
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["INFO", "clients"])).await;
  assert!(text(&out).contains("blocked_clients:0"));
}

#[hio::test]
async fn info_clients_reports_active_blocked_client() {
  let server = mock_server();
  let mut blocked = default_session(&server, 1).await;
  let mut observer = default_session(&server, 2).await;
  let (block_out, (info_out, push_out)) = support::block_on(support::join2(
    run_cmd(&server, &mut blocked, &arg_li(&["BLPOP", "wake", "0"])),
    async {
      let info = run_cmd(&server, &mut observer, &arg_li(&["INFO", "clients"])).await;
      let push = run_cmd(&server, &mut observer, &arg_li(&["RPUSH", "wake", "item"])).await;
      (info, push)
    },
  ));
  assert!(
    text(&info_out.0).contains("blocked_clients:1"),
    "INFO clients must report the active blocked client, got {}",
    text(&info_out.0)
  );
  assert_eq!(push_out.0, b":1\r\n");
  assert_eq!(block_out.0, b"*2\r\n$4\r\nwake\r\n$4\r\nitem\r\n");
}

#[hio::test]
async fn blocking_sorted_set_pop_wakes_on_add() {
  let server = mock_server();
  let mut consumer = default_session(&server, 1).await;
  let mut producer = default_session(&server, 2).await;
  let (bzpop, add) = support::block_on(support::join2(
    run_cmd(&server, &mut consumer, &arg_li(&["BZPOPMIN", "wz", "1"])),
    run_cmd(&server, &mut producer, &arg_li(&["ZADD", "wz", "5", "m"])),
  ));
  assert_eq!(add.0, b":1\r\n");
  assert_eq!(bzpop.0, b"*3\r\n$2\r\nwz\r\n$1\r\nm\r\n$1\r\n5\r\n");
}

#[hio::test]
async fn stream_entry_and_trim_commands() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XADD", "s", "*", "f", "v"]),
  )
  .await;
  assert!(text(&out).contains('-'), "XADD: {}", text(&out));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["XLEN", "s"])).await;
  assert_eq!(out, b":1\r\n");
  run_cmd(
    &server,
    &mut session,
    &arg_li(&["XADD", "s", "*", "f", "v2"]),
  )
  .await;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["XRANGE", "s", "-", "+"])).await;
  assert!(text(&out).starts_with("*2"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XREVRANGE", "s", "+", "-"]),
  )
  .await;
  assert!(text(&out).starts_with("*2"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XTRIM", "s", "MAXLEN", "1"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["XINFO", "STREAM", "s"])).await;
  assert!(text(&out).contains("length"));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["XRANGE", "s", "-", "+"])).await;
  let id = text(&out)
    .split("\r\n")
    .find(|line| line.contains('-') && line.len() > 2)
    .expect("stream id")
    .to_owned();
  let before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(&server, &mut session, &[b"XDEL", b"s", id.as_bytes()]).await;
  assert_eq!(out, b":1\r\n");
  assert!(session.usage.logical_byte_delta < before);
}

#[hio::test]
async fn stream_group_read_claim_and_info() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  run_cmd(
    &server,
    &mut session,
    &arg_li(&["XADD", "s", "1-0", "f", "v"]),
  )
  .await;
  run_cmd(
    &server,
    &mut session,
    &arg_li(&["XADD", "s", "2-0", "f", "v2"]),
  )
  .await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XGROUP", "CREATE", "s", "g", "0"]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "XREADGROUP",
      "GROUP",
      "g",
      "c1",
      "COUNT",
      "1",
      "STREAMS",
      "s",
      ">",
    ]),
  )
  .await;
  assert!(text(&out).contains("1-0"), "XREADGROUP: {}", text(&out));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["XPENDING", "s", "g"])).await;
  assert!(text(&out).starts_with("*4\r\n:1\r\n"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XPENDING", "s", "g", "-", "+", "10"]),
  )
  .await;
  assert!(text(&out).starts_with("*1"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XCLAIM", "s", "g", "c2", "0", "1-0"]),
  )
  .await;
  assert!(text(&out).starts_with("*1"), "XCLAIM: {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XAUTOCLAIM", "s", "g", "c3", "0", "0-0", "COUNT", "10"]),
  )
  .await;
  assert!(text(&out).starts_with("*3"));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["XACK", "s", "g", "1-0"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["XINFO", "GROUPS", "s"])).await;
  assert!(text(&out).contains("g"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XINFO", "CONSUMERS", "s", "g"]),
  )
  .await;
  assert!(text(&out).contains("c1"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XGROUP", "DESTROY", "s", "g"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
}

#[hio::test]
async fn abort_token_cancels_blocking_pop_and_clears_blocked_clients() {
  let server = mock_server();
  let mut blocked = default_session(&server, 1).await;
  let mut observer = default_session(&server, 2).await;
  let owned = vec![b"BLPOP".to_vec(), b"never".to_vec(), b"0".to_vec()];
  let source = AbortSource::new();
  let token = source.token();
  let mut out = LocalBufMut::new();
  let (result, ()) = support::block_on(support::join2(
    server.execute(&mut blocked, &owned, &mut out, &token),
    async {
      source.abort();
    },
  ));
  assert!(
    result.is_err(),
    "an aborted blocking pop must not return a normal reply"
  );
  let (out, _) = run_cmd(&server, &mut observer, &arg_li(&["INFO", "clients"])).await;
  assert!(
    text(&out).contains("blocked_clients:0"),
    "a cancelled blocking command must release its blocked slot, got {}",
    text(&out)
  );
}

#[hio::test]
async fn stream_read_block_times_out_as_null() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XADD", "s", "*", "f", "v"]),
  )
  .await;
  assert!(text(&out).contains('-'));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XREAD", "BLOCK", "50", "STREAMS", "s", "$"]),
  )
  .await;
  assert_eq!(out, b"$-1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XREAD", "COUNT", "10", "STREAMS", "s", "0"]),
  )
  .await;
  assert!(text(&out).contains("f"));
}
