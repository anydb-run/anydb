//! End-to-end RESP suites for the string, key, hash, set, zset, bitmap,
//! HyperLogLog and geo command families.

mod support;
use std::time::Duration;

use anydb_base::{AuthCredential, KeyspaceId, TenantId, TimeoutBudget};
use anydb_kv::{KeyspaceCodec, TxnCfg, TxnMode};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_server::{SessionControl, ValkeySession};
use anydb_valkey_store::{PhysDb, ValkeyKeyspace, meta_key};
use hio::time::sleep;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::snapshot::{DEFAULT_USER, MockAuthPlane, MockServer, TENANT, TENANT_ID, snapshot};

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
async fn string_family_reports_payload_bytes() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SET", "s", "hello"])).await;
  assert_eq!(out, b"+OK\r\n");
  assert!(
    session.usage.logical_byte_delta >= 5,
    "SET must report written payload bytes, got {}",
    session.usage.logical_byte_delta
  );
  let before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["APPEND", "s", "!"])).await;
  assert_eq!(out, b":6\r\n");
  assert!(session.usage.logical_byte_delta > before);
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETRANGE", "s", "0", "2"])).await;
  assert_eq!(out, b"$3\r\nhel\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["STRLEN", "s"])).await;
  assert_eq!(out, b":6\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["SETRANGE", "s", "3", "p!"]),
  )
  .await;
  assert_eq!(out, b":6\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GET", "s"])).await;
  assert_eq!(out, b"$6\r\nhelp!!\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SETNX", "s", "x"])).await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SETNX", "fresh", "x"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["MSETNX", "a", "1", "b", "2"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["INCRBYFLOAT", "f", "1.5"])).await;
  assert_eq!(out, b"$3\r\n1.5\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETDEL", "fresh"])).await;
  assert_eq!(out, b"$1\r\nx\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["EXISTS", "fresh"])).await;
  assert_eq!(out, b":0\r\n");
}

#[hio::test]
async fn setex_getex_and_key_space_commands() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SETEX", "ex", "100", "v"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["TTL", "ex"])).await;
  assert!(
    text(&out).starts_with(':'),
    "TTL must be an integer, got {}",
    text(&out)
  );
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["PSETEX", "px", "100000", "v"]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETEX", "ex", "PERSIST"])).await;
  assert_eq!(out, b"$1\r\nv\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["TTL", "ex"])).await;
  assert_eq!(out, b":-1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETEX", "ex", "EX", "50"])).await;
  assert_eq!(out, b"$1\r\nv\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["KEYS", "*"])).await;
  assert!(text(&out).contains("ex"));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SCAN", "0"])).await;
  assert!(text(&out).starts_with('*'));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["RANDOMKEY"])).await;
  assert!(!text(&out).starts_with("-"));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["COPY", "ex", "copy"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["RENAME", "copy", "moved"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["RENAMENX", "moved", "ex"])).await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["TYPE", "moved"])).await;
  assert_eq!(out, b"+string\r\n");
}

#[hio::test]
async fn bitmap_family_roundtrip() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SETBIT", "b", "7", "1"])).await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["GETBIT", "b", "7"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["BITCOUNT", "b"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["BITPOS", "b", "1"])).await;
  assert_eq!(out, b":7\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["BITOP", "NOT", "nb", "b"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["BITFIELD", "bf", "SET", "u8", "0", "255", "GET", "u8", "0"]),
  )
  .await;
  assert_eq!(out, b"*2\r\n:0\r\n:255\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["BITFIELD_RO", "bf", "GET", "u8", "0"]),
  )
  .await;
  assert_eq!(out, b"*1\r\n:255\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["BITFIELD_RO", "bf", "SET", "u8", "0", "1"]),
  )
  .await;
  assert!(text(&out).starts_with("-ERR"));
}

#[hio::test]
async fn hll_and_geo_family_roundtrip() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["PFADD", "hll", "a", "b", "c"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["PFCOUNT", "hll"])).await;
  assert_eq!(out, b":3\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["PFADD", "hll2", "c", "d"])).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["PFMERGE", "dst", "hll", "hll2"]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["PFCOUNT", "dst"])).await;
  assert_eq!(out, b":4\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "GEOADD",
      "geo",
      "13.361389",
      "38.115556",
      "Palermo",
      "15.087269",
      "37.502669",
      "Catania",
    ]),
  )
  .await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["GEODIST", "geo", "Palermo", "Catania", "km"]),
  )
  .await;
  assert!(
    !text(&out).starts_with("-"),
    "GEODIST failed: {}",
    text(&out)
  );
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["GEOHASH", "geo", "Palermo"]),
  )
  .await;
  assert!(text(&out).contains("$11"), "GEOHASH: {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["GEOPOS", "geo", "Palermo"]),
  )
  .await;
  assert!(text(&out).starts_with('*'));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "GEOSEARCH",
      "geo",
      "FROMMEMBER",
      "Palermo",
      "BYRADIUS",
      "200",
      "km",
      "ASC",
      "WITHDIST",
    ]),
  )
  .await;
  assert!(text(&out).contains("Catania"), "GEOSEARCH: {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "GEOSEARCHSTORE",
      "near",
      "geo",
      "FROMMEMBER",
      "Palermo",
      "BYRADIUS",
      "200",
      "km",
    ]),
  )
  .await;
  assert_eq!(out, b":2\r\n");
}

#[hio::test]
async fn hash_family_including_field_ttl_and_scan() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HSET", "h", "f1", "v1", "f2", "v2"]),
  )
  .await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HINCRBYFLOAT", "h", "score", "2.5"]),
  )
  .await;
  assert_eq!(out, b"$3\r\n2.5\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["HSCAN", "h", "0"])).await;
  assert!(text(&out).contains("f1"), "HSCAN: {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HRANDFIELD", "h", "2", "WITHVALUES"]),
  )
  .await;
  assert!(text(&out).starts_with('*'));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["HSETNX", "h", "f1", "x"])).await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HEXPIRE", "h", "100", "FIELDS", "1", "f1"]),
  )
  .await;
  assert_eq!(out, b"*1\r\n:1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HTTL", "h", "FIELDS", "1", "f1"]),
  )
  .await;
  assert!(text(&out).starts_with("*1\r\n:"), "HTTL: {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["HPERSIST", "h", "FIELDS", "1", "f1"]),
  )
  .await;
  assert_eq!(out, b"*1\r\n:1\r\n");
  let before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["HDEL", "h", "f1"])).await;
  assert_eq!(out, b":1\r\n");
  assert!(
    session.usage.logical_byte_delta < before,
    "HDEL must report removed payload bytes"
  );
}

#[hio::test]
async fn zset_family_ranges_stores_and_pops() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZADD", "z", "1", "a", "2", "b", "3", "c"]),
  )
  .await;
  assert_eq!(out, b":3\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["ZINCRBY", "z", "2", "a"])).await;
  assert_eq!(out, b"$1\r\n3\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZRANGEBYSCORE", "z", "2", "3", "WITHSCORES"]),
  )
  .await;
  assert!(text(&out).contains("a"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZREVRANGE", "z", "0", "-1"]),
  )
  .await;
  assert!(text(&out).contains("c"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZREVRANGEBYSCORE", "z", "3", "1", "LIMIT", "0", "1"]),
  )
  .await;
  assert!(text(&out).starts_with("*1"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZRANGEBYLEX", "z", "-", "+", "LIMIT", "0", "2"]),
  )
  .await;
  assert!(text(&out).starts_with("*2"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZRANGESTORE", "range", "z", "0", "1"]),
  )
  .await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["ZPOPMIN", "range"])).await;
  assert!(text(&out).starts_with("*2"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZMPOP", "1", "range", "MAX", "COUNT", "5"]),
  )
  .await;
  assert!(text(&out).contains("range"));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["ZRANDMEMBER", "z", "2"])).await;
  assert!(text(&out).starts_with("*2"));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["ZSCAN", "z", "0"])).await;
  assert!(text(&out).starts_with("*2"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZLEXCOUNT", "z", "-", "+"]),
  )
  .await;
  assert!(text(&out).starts_with(':'));
}

#[hio::test]
async fn zset_remrange_dispatch() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZADD", "zr", "1", "a", "2", "b", "3", "c", "4", "d"]),
  )
  .await;
  assert_eq!(out, b":4\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZREMRANGEBYRANK", "zr", "0", "0"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZREMRANGEBYSCORE", "zr", "3", "3"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZREMRANGEBYLEX", "zr", "[b", "[b"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["ZRANGE", "zr", "0", "-1"])).await;
  assert_eq!(out, b"*1\r\n$1\r\nd\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZREMRANGEBYRANK", "zr", "5", "9"]),
  )
  .await;
  assert_eq!(out, b":0\r\n");
  // BullMQ invokes the same family from Lua, so the script host must dispatch it.
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"EVAL",
      b"return redis.call('ZREMRANGEBYSCORE', KEYS[1], 4, 4)",
      b"1",
      b"zr",
    ],
  )
  .await;
  assert_eq!(out, b":1\r\n");
}

#[hio::test]
async fn zset_algebra_and_removal_accounting() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZADD", "z1", "1", "a", "2", "b"]),
  )
  .await;
  run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZADD", "z2", "2", "b", "3", "c"]),
  )
  .await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZINTER", "2", "z1", "z2", "WITHSCORES"]),
  )
  .await;
  assert!(text(&out).contains("b"));
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["ZUNION", "2", "z1", "z2"])).await;
  let body = text(&out);
  assert!(body.starts_with("*3"), "ZUNION: {body}");
  for member in ["a", "b", "c"] {
    assert!(
      body.contains(member),
      "ZUNION must contain {member}: {body}"
    );
  }
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["ZDIFF", "2", "z1", "z2"])).await;
  assert_eq!(out, b"*1\r\n$1\r\na\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZINTERCARD", "2", "z1", "z2"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZUNIONSTORE", "zu", "2", "z1", "z2", "WEIGHTS", "2", "1"]),
  )
  .await;
  assert_eq!(out, b":3\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZINTERSTORE", "zi", "2", "z1", "z2", "AGGREGATE", "MAX"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["ZDIFFSTORE", "zd", "2", "z1", "z2"]),
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let before = session.usage.logical_byte_delta;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["ZREM", "z1", "a", "b"])).await;
  assert_eq!(out, b":2\r\n");
  assert!(
    session.usage.logical_byte_delta < before,
    "ZREM must report removed payload bytes"
  );
}

#[hio::test]
async fn command_replays_a_retryable_transaction_conflict() {
  let cluster = MockCluster::new();
  let keyspace_id = KeyspaceId::new(1).expect("ks");
  let codec = KeyspaceCodec::new(keyspace_id, "valkey");
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let keyspace = ValkeyKeyspace::new(keyspace_id, "valkey");
  let server = support::snapshot::server_data(auth_default_nopass(), client, keyspace);
  let mut session = default_session(&server, 21).await;

  // Hold the container metadata row of `replay` so the first SET attempt loses
  // the optimistic race, then release it while the server retries.
  let meta = meta_key(TenantId::new(TENANT_ID), PhysDb::identity(0), b"replay");
  let physical = ValkeyKeyspace::new(keyspace_id, "valkey").pack(&meta);
  let mut guard = support::block_on(begin_mock(
    cluster,
    KeyspaceCodec::new(keyspace_id, "valkey"),
    TxnCfg {
      mode: TxnMode::Pessimistic,
      ..TxnCfg::new()
    },
    TimeoutBudget::empty(),
  ))
  .unwrap();
  guard.ensure_primary(&physical);
  support::block_on(guard.lock(&[physical], false)).unwrap();
  let release = async {
    sleep(Duration::from_millis(5)).await;
    guard.rollback().await.unwrap();
  };
  let ((out, _), ()) = support::block_on(support::join2(
    run_cmd(&server, &mut session, &[b"SET", b"replay", b"value"]),
    release,
  ));
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"replay"]).await;
  assert_eq!(out, b"$5\r\nvalue\r\n");
}

/// Decodes one `SCAN` reply into its cursor and key page.
fn scan_reply(raw: &[u8]) -> (String, Vec<String>) {
  let mut decoder = RespDecoder::new(raw);
  let RespFrame::Array(Some(frame_li)) = decoder
    .next_frame()
    .expect("valid resp frame")
    .expect("complete resp frame")
  else {
    panic!("SCAN reply must be an array");
  };
  let RespFrame::Bulk(Some(cursor)) = &frame_li[0] else {
    panic!("SCAN cursor must be a bulk string");
  };
  let RespFrame::Array(Some(key_frame_li)) = &frame_li[1] else {
    panic!("SCAN keys must be an array");
  };
  let key_li = key_frame_li
    .iter()
    .map(|frame| match frame {
      RespFrame::Bulk(Some(key)) => String::from_utf8_lossy(key).into_owned(),
      _ => panic!("SCAN key must be a bulk string"),
    })
    .collect();
  (String::from_utf8_lossy(cursor).into_owned(), key_li)
}

#[hio::test]
async fn scan_cursor_is_decimal_and_pagination_is_complete() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  for key in ["scan-a", "scan-b", "scan-c"] {
    let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SET", key, "v"])).await;
    assert_eq!(out, b"+OK\r\n");
  }
  let mut cursor = String::from("0");
  let mut seen = Vec::new();
  for _ in 0..8 {
    let (out, _) = run_cmd(
      &server,
      &mut session,
      &arg_li(&["SCAN", &cursor, "MATCH", "scan-*", "COUNT", "1"]),
    )
    .await;
    let (next, key_li) = scan_reply(&out);
    // Every client driver decodes the cursor as an unsigned 64-bit integer.
    next.parse::<u64>().expect("decimal SCAN cursor");
    seen.extend(key_li);
    if next == "0" {
      break;
    }
    cursor = next;
  }
  seen.sort();
  assert_eq!(seen, vec!["scan-a", "scan-b", "scan-c"]);
}

#[hio::test]
async fn sscan_pages_members_with_pattern_and_cursor() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["SADD", "sset", "alpha", "beta", "gamma"]),
  )
  .await;
  assert_eq!(out, b":3\r\n");
  let mut cursor = String::from("0");
  let mut seen = Vec::new();
  for _ in 0..8 {
    let (out, _) = run_cmd(
      &server,
      &mut session,
      &arg_li(&["SSCAN", "sset", &cursor, "COUNT", "1"]),
    )
    .await;
    let (next, member_li) = scan_reply(&out);
    seen.extend(member_li);
    if next == "0" {
      break;
    }
    cursor = next;
  }
  seen.sort();
  assert_eq!(seen, vec!["alpha", "beta", "gamma"]);
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["SSCAN", "sset", "0", "MATCH", "a*", "COUNT", "10"]),
  )
  .await;
  let (next, member_li) = scan_reply(&out);
  assert_eq!(next, "0");
  assert_eq!(member_li, vec!["alpha"]);
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SSCAN", "missing", "0"])).await;
  let (next, member_li) = scan_reply(&out);
  assert_eq!(next, "0");
  assert!(member_li.is_empty());
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SSCAN", "sset", "zz"])).await;
  assert!(text(&out).contains("ERR invalid cursor"));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["SSCAN", "sset", "0", "COUNT", "0"]),
  )
  .await;
  assert!(text(&out).contains("COUNT must be > 0"));
}
