//! Stateless multi-peer Valkey HA compatibility suite over shared cluster storage.

use anydb_base::TimeoutBudget;
mod support;
use core::time::Duration;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_base::{TenantId, Tso};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal, cancel_signal_prefix};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::{Error as RespError, RespDecoder, RespFrame};
use anydb_valkey_server::{
  ActiveSessionTable, core_cfg,
  meta_codec::{client_node_id, decode_pubsub_value, pubsub_row_parts},
};
use anydb_valkey_store::{pubsub_end, pubsub_prefix};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  net::current_net_core,
  spawn_local,
  tcp::TcpStream,
};
use support::shared::SharedMockValkey;

const LUA_PING_LIB: &[u8] = b"#!lua name=peerha\nredis.register_function('kv_bump', function(keys, args)\n  return redis.call('INCRBY', keys[1], tonumber(args[1]))\nend)\n";
const LUA_ECHO_LIB: &[u8] = b"#!lua name=peerecho\nredis.register_function('echo_val', function(keys, args)\n  return args[1]\nend)\n";

fn encode_command(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", arg_li.len()).into_bytes();
  for arg in arg_li {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

fn decode_one(raw: &[u8]) -> RespFrame<'_> {
  let mut decoder = RespDecoder::new(raw);
  decoder
    .next_frame()
    .expect("valid resp frame")
    .expect("complete resp frame")
}

async fn recv_frame(stream: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    let (decoded, pos) = {
      let mut decoder = RespDecoder::new(buf);
      let decoded = decoder.next_frame();
      (decoded, decoder.position())
    };
    match decoded {
      Ok(Some(_)) => {
        let out = buf[..pos].to_vec();
        buf.drain(..pos);
        return Ok(out);
      }
      Ok(None) | Err(RespError::Incomplete) => {}
      Err(err) => return Err(io::Error::new(io::ErrorKind::InvalidData, err.to_string())),
    }
    let (res, chunk) = stream.read(vec![0_u8; 4096]).await;
    let cnt = res?;
    if cnt == 0 {
      return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    buf.extend_from_slice(&chunk[..cnt]);
  }
}

async fn call_tcp(
  stream: &mut TcpStream,
  read_buf: &mut Vec<u8>,
  arg_li: &[&[u8]],
) -> io::Result<Vec<u8>> {
  let payload = encode_command(arg_li);
  stream.write_all(payload).await.0?;
  stream.flush().await?;
  recv_frame(stream, read_buf).await
}

fn spawn_peer_node(
  shared: &SharedMockValkey,
  node_id: u64,
) -> (
  SocketAddr,
  Shutdown,
  anydb_valkey_server::ValkeyCdcHandle<anydb_kv_mock::MockTiKvClient>,
) {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, (Ipv4Addr::LOCALHOST, 0), ListenerCfg::default())
    .expect("bind loopback");
  let addr = listener.tcp_addr().expect("tcp addr");
  let stop = Shutdown::new();

  // Each peer owns an independent auth plane, session table, and Lua registry;
  // only the backing storage cluster (`shared`) is shared across nodes.
  let auth = support::snapshot::seeded_auth(
    16,
    shared.tenant_store("valkey"),
    "default",
    None,
    u32::try_from(node_id).unwrap_or(1),
    0,
  );
  let active = ActiveSessionTable::new();
  let server = shared
    .attach(Rc::new(auth), "valkey")
    .with_shared_active_table(Rc::new(active))
    .with_node_id(node_id);

  let cdc = server.cdc_handle();
  let hook = server.hook();
  let mut cfg = core_cfg();
  cfg.idle_park_delay = Duration::from_secs(5);
  let mut core_srv =
    CoreServer::build(listener, server, hook, cfg, stop.clone()).expect("core server");
  spawn_local(async move {
    let _ = core_srv.run().await;
  });
  (addr, stop, cdc)
}

#[hio::test]
async fn stateless_peer_ha_kv_lua_acl_failover() {
  let shared = SharedMockValkey::new();
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&shared, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer_node(&shared, 2);

  let mut node_a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial node_a");
  let mut buf_a = Vec::new();
  let mut node_b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial node_b");
  let mut buf_b = Vec::new();

  // 1. Cross-node KV persistence including large sparse DB id (`unlimited_db` style).
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"SELECT", b"1000000"])
      .await
      .expect("select a"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"SET", b"k:ha", b"40"])
      .await
      .expect("set a"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut node_b, &mut buf_b, &[b"SELECT", b"1000000"])
      .await
      .expect("select b"),
    b"+OK\r\n"
  );
  let got = call_tcp(&mut node_b, &mut buf_b, &[b"GET", b"k:ha"])
    .await
    .expect("get b");
  assert_eq!(decode_one(&got), RespFrame::Bulk(Some(b"40")));

  // 2. Cross-node FUNCTION LOAD -> FCALL -> DELETE -> FLUSH.
  let loaded = call_tcp(
    &mut node_a,
    &mut buf_a,
    &[b"FUNCTION", b"LOAD", b"REPLACE", LUA_PING_LIB],
  )
  .await
  .expect("function load a");
  assert_eq!(decode_one(&loaded), RespFrame::Bulk(Some(b"peerha")));

  let bumped = call_tcp(
    &mut node_b,
    &mut buf_b,
    &[b"FCALL", b"kv_bump", b"1", b"k:ha", b"2"],
  )
  .await
  .expect("fcall b");
  assert_eq!(decode_one(&bumped), RespFrame::Integer(42));

  assert_eq!(
    call_tcp(
      &mut node_b,
      &mut buf_b,
      &[b"FUNCTION", b"DELETE", b"peerha"]
    )
    .await
    .expect("function delete b"),
    b"+OK\r\n"
  );
  let deleted_err = call_tcp(
    &mut node_a,
    &mut buf_a,
    &[b"FCALL", b"kv_bump", b"1", b"k:ha", b"1"],
  )
  .await
  .expect("fcall after delete a");
  assert!(
    String::from_utf8_lossy(&deleted_err).starts_with("-ERR"),
    "expected error after cross-node delete, got: {:?}",
    String::from_utf8_lossy(&deleted_err)
  );

  let loaded_echo = call_tcp(
    &mut node_b,
    &mut buf_b,
    &[b"FUNCTION", b"LOAD", LUA_ECHO_LIB],
  )
  .await
  .expect("function load b");
  assert_eq!(decode_one(&loaded_echo), RespFrame::Bulk(Some(b"peerecho")));
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"FUNCTION", b"FLUSH"])
      .await
      .expect("function flush a"),
    b"+OK\r\n"
  );
  let flushed_err = call_tcp(
    &mut node_b,
    &mut buf_b,
    &[b"FCALL", b"echo_val", b"0", b"hi"],
  )
  .await
  .expect("fcall after flush b");
  assert!(String::from_utf8_lossy(&flushed_err).starts_with("-ERR"));

  // 3. Cross-node ACL SETUSER -> AUTH -> DELUSER.
  assert_eq!(
    call_tcp(
      &mut node_a,
      &mut buf_a,
      &[
        b"ACL",
        b"SETUSER",
        b"site$77",
        b"reset",
        b"on",
        b">secret77",
        b"allkeys",
        b"db=1000000",
        b"+@all",
      ],
    )
    .await
    .expect("acl setuser a"),
    b"+OK\r\n"
  );
  let mut user_b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial user b");
  let mut user_b_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut user_b,
      &mut user_b_buf,
      &[b"AUTH", b"site$77", b"secret77"]
    )
    .await
    .expect("auth b"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut user_b, &mut user_b_buf, &[b"SELECT", b"1000000"])
      .await
      .expect("user b select"),
    b"+OK\r\n"
  );
  let user_get = call_tcp(&mut user_b, &mut user_b_buf, &[b"GET", b"k:ha"])
    .await
    .expect("user b get");
  assert_eq!(decode_one(&user_get), RespFrame::Bulk(Some(b"42")));

  let del_out = call_tcp(&mut node_b, &mut buf_b, &[b"ACL", b"DELUSER", b"site$77"])
    .await
    .expect("acl deluser b");
  assert_eq!(decode_one(&del_out), RespFrame::Integer(1));
  let mut user_a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial user a");
  let mut user_a_buf = Vec::new();
  let auth_rej = call_tcp(
    &mut user_a,
    &mut user_a_buf,
    &[b"AUTH", b"site$77", b"secret77"],
  )
  .await
  .expect("auth rejected a");
  assert!(String::from_utf8_lossy(&auth_rej).starts_with("-WRONGPASS"));

  // 4. Reload LUA_PING_LIB before node_a shutdown and verify node_b continues uninterrupted.
  let reloaded = call_tcp(
    &mut node_a,
    &mut buf_a,
    &[b"FUNCTION", b"LOAD", b"REPLACE", LUA_PING_LIB],
  )
  .await
  .expect("function reload a");
  assert_eq!(decode_one(&reloaded), RespFrame::Bulk(Some(b"peerha")));
  assert_eq!(
    call_tcp(
      &mut node_a,
      &mut buf_a,
      &[
        b"ACL",
        b"SETUSER",
        b"site$88",
        b"reset",
        b"on",
        b">secret88",
        b"allkeys",
        b"db=1000000",
        b"+@all",
      ],
    )
    .await
    .expect("acl setuser 88"),
    b"+OK\r\n"
  );

  stop_a.trigger();
  drop(node_a);

  let after_failover = call_tcp(
    &mut node_b,
    &mut buf_b,
    &[b"FCALL", b"kv_bump", b"1", b"k:ha", b"8"],
  )
  .await
  .expect("fcall failover b");
  assert_eq!(decode_one(&after_failover), RespFrame::Integer(50));

  let mut failover_user = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial failover user");
  let mut failover_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut failover_user,
      &mut failover_buf,
      &[b"AUTH", b"site$88", b"secret88"],
    )
    .await
    .expect("auth failover b"),
    b"+OK\r\n"
  );

  stop_b.trigger();
}

#[hio::test]
async fn acl_setuser_partial_update_preserves_peer_rules_and_password() {
  let shared = SharedMockValkey::new();
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&shared, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer_node(&shared, 2);

  let mut node_a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial node_a");
  let mut buf_a = Vec::new();
  let mut node_b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial node_b");
  let mut buf_b = Vec::new();

  assert_eq!(
    call_tcp(
      &mut node_a,
      &mut buf_a,
      &[
        b"ACL",
        b"SETUSER",
        b"u1",
        b"reset",
        b"on",
        b">pw_a",
        b"~a:*",
        b"db=1000000",
        b"+@all",
      ],
    )
    .await
    .expect("setuser a"),
    b"+OK\r\n"
  );

  // Node B never saw u1 locally; a partial SETUSER must load u1 first instead of wiping pw_a/db.
  assert_eq!(
    call_tcp(
      &mut node_b,
      &mut buf_b,
      &[b"ACL", b"SETUSER", b"u1", b"~b:*"]
    )
    .await
    .expect("partial setuser b"),
    b"+OK\r\n"
  );

  let mut u1_a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial u1 a");
  let mut u1_buf_a = Vec::new();
  assert_eq!(
    call_tcp(&mut u1_a, &mut u1_buf_a, &[b"AUTH", b"u1", b"pw_a"])
      .await
      .expect("auth u1 a"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut u1_a, &mut u1_buf_a, &[b"SELECT", b"1000000"])
      .await
      .expect("select 1m"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut u1_a, &mut u1_buf_a, &[b"SET", b"a:1", b"va"])
      .await
      .expect("set a:1"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut u1_a, &mut u1_buf_a, &[b"SET", b"b:1", b"vb"])
      .await
      .expect("set b:1"),
    b"+OK\r\n"
  );
  let denied_key = call_tcp(&mut u1_a, &mut u1_buf_a, &[b"SET", b"c:1", b"vc"])
    .await
    .expect("set c:1");
  assert!(String::from_utf8_lossy(&denied_key).starts_with("-NOPERM"));
  let denied_db = call_tcp(&mut u1_a, &mut u1_buf_a, &[b"SELECT", b"0"])
    .await
    .expect("select 0");
  assert!(String::from_utf8_lossy(&denied_db).starts_with("-NOPERM"));

  let mut u1_b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial u1 b");
  let mut u1_buf_b = Vec::new();
  assert_eq!(
    call_tcp(&mut u1_b, &mut u1_buf_b, &[b"AUTH", b"u1", b"pw_a"])
      .await
      .expect("auth u1 b"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut u1_b, &mut u1_buf_b, &[b"SELECT", b"1000000"])
      .await
      .expect("select 1m b"),
    b"+OK\r\n"
  );
  let got = call_tcp(&mut u1_b, &mut u1_buf_b, &[b"GET", b"b:1"])
    .await
    .expect("get b:1");
  assert_eq!(decode_one(&got), RespFrame::Bulk(Some(b"vb")));

  stop_a.trigger();
  stop_b.trigger();
}

#[hio::test]
async fn acl_multi_deluser_single_txn() {
  let shared = SharedMockValkey::new();
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&shared, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer_node(&shared, 2);

  let mut node_a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial node_a");
  let mut buf_a = Vec::new();

  for name in [b"del_a".as_slice(), b"del_b".as_slice()] {
    assert_eq!(
      call_tcp(
        &mut node_a,
        &mut buf_a,
        &[
          b"ACL", b"SETUSER", name, b"reset", b"on", b">pw", b"allkeys", b"+@all"
        ],
      )
      .await
      .expect("setuser"),
      b"+OK\r\n"
    );
  }

  let prewrite_before = shared.cluster().prewrite_call_cnt();
  let del_reply = call_tcp(
    &mut node_a,
    &mut buf_a,
    &[b"ACL", b"DELUSER", b"del_a", b"del_b", b"del_a"],
  )
  .await
  .expect("multi deluser");
  assert_eq!(decode_one(&del_reply), RespFrame::Integer(2));
  let prewrite_after = shared.cluster().prewrite_call_cnt();
  // Every user is an independent `<prefix>_sys` ACL document, so one DELUSER
  // commits exactly one document deletion per distinct name and ignores the
  // duplicate.
  assert_eq!(
    prewrite_after,
    prewrite_before + 2,
    "ACL DELUSER must delete one document per distinct user"
  );

  for name in [b"del_a".as_slice(), b"del_b".as_slice()] {
    let mut c = TcpStream::connect(current_net_core(), addr_b)
      .await
      .expect("dial node_b");
    let mut c_buf = Vec::new();
    let res = call_tcp(&mut c, &mut c_buf, &[b"AUTH", name, b"pw"])
      .await
      .expect("auth deleted user");
    assert!(String::from_utf8_lossy(&res).starts_with("-WRONGPASS"));
  }

  stop_a.trigger();
  stop_b.trigger();
}

#[hio::test]
async fn cross_node_sparse_flushall() {
  let shared = SharedMockValkey::new();
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&shared, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer_node(&shared, 2);

  let mut node_a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial node_a");
  let mut buf_a = Vec::new();
  let mut node_b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial node_b");
  let mut buf_b = Vec::new();

  for (db, key) in [
    (b"0".as_slice(), b"k0".as_slice()),
    (b"1000000".as_slice(), b"k1m".as_slice()),
    (b"9999999".as_slice(), b"k9m".as_slice()),
  ] {
    assert_eq!(
      call_tcp(&mut node_a, &mut buf_a, &[b"SELECT", db])
        .await
        .expect("select a"),
      b"+OK\r\n"
    );
    assert_eq!(
      call_tcp(&mut node_a, &mut buf_a, &[b"SET", key, b"val"])
        .await
        .expect("set a"),
      b"+OK\r\n"
    );
  }

  // Node B never selected db 1000000 or 9999999, yet FLUSHALL must wipe all of them.
  assert_eq!(
    call_tcp(&mut node_b, &mut buf_b, &[b"FLUSHALL"])
      .await
      .expect("flushall b"),
    b"+OK\r\n"
  );

  for (db, key) in [
    (b"0".as_slice(), b"k0".as_slice()),
    (b"1000000".as_slice(), b"k1m".as_slice()),
    (b"9999999".as_slice(), b"k9m".as_slice()),
  ] {
    assert_eq!(
      call_tcp(&mut node_a, &mut buf_a, &[b"SELECT", db])
        .await
        .expect("select verify a"),
      b"+OK\r\n"
    );
    let got = call_tcp(&mut node_a, &mut buf_a, &[b"GET", key])
      .await
      .expect("get after flushall");
    assert_eq!(decode_one(&got), RespFrame::Bulk(None));
  }

  stop_a.trigger();
  stop_b.trigger();
}

/// Scans every `SYS_VALKEY_PUBSUB` row of the shared tenant.
async fn scan_pubsub(shared: &SharedMockValkey) -> Vec<(Vec<u8>, Vec<u8>)> {
  let client = shared.data_client("valkey");
  let ts = client.tso().await.expect("pubsub tso");
  client
    .scan(ScanReq {
      begin: pubsub_prefix(TenantId::new(1)),
      end: pubsub_end(TenantId::new(1)),
      limit: 64,
      ts,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: "stateless_peer_ha".into(),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    })
    .await
    .expect("scan pubsub")
}

/// Scans every catalog cancel-signal row addressed to `node_id`.
async fn scan_cancel(shared: &SharedMockValkey, node_id: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
  let client = shared.data_client("valkey");
  let ts = client.tso().await.expect("cancel tso");
  let begin = cancel_signal_prefix(node_id);
  let mut end = begin.clone();
  end.extend_from_slice(&[0xFF_u8; 17]);
  client
    .scan(ScanReq {
      begin,
      end,
      limit: 64,
      ts,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: "stateless_peer_ha".into(),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    })
    .await
    .expect("scan cancel")
}

/// Wraps one put change as a CDC event.
fn put_change(key: Vec<u8>, value: Vec<u8>) -> CdcChange {
  CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::ZERO,
    origin: CdcOrigin::Local,
  }
}

#[hio::test]
async fn cross_node_pubsub_delivers_through_the_shared_registry() {
  let shared = SharedMockValkey::new();
  let (addr_a, stop_a, cdc_a) = spawn_peer_node(&shared, 1);
  let (addr_b, stop_b, cdc_b) = spawn_peer_node(&shared, 2);

  let mut sub = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial subscriber");
  let mut sub_buf = Vec::new();
  call_tcp(&mut sub, &mut sub_buf, &[b"SUBSCRIBE", b"news"])
    .await
    .expect("subscribe b");

  let mut publisher = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial publisher");
  let mut pub_buf = Vec::new();
  let published = call_tcp(&mut publisher, &mut pub_buf, &[b"PUBLISH", b"news", b"hi"])
    .await
    .expect("publish a");
  // Node A holds no local subscriber, so the reply counts only its own fan-out.
  assert_eq!(decode_one(&published), RespFrame::Integer(0));

  let row_li = scan_pubsub(&shared).await;
  let (key, value) = row_li
    .into_iter()
    .find(|(key, _)| pubsub_row_parts(key).is_ok_and(|(_, _, channel)| channel == b"news"))
    .expect("published row");
  let (_, _, channel) = pubsub_row_parts(&key).expect("row parts");
  assert_eq!(channel, b"news");
  let (origin, origin_core, payload) = decode_pubsub_value(&value).expect("value");
  assert_eq!(origin, 1);
  assert_eq!(origin_core, 0);
  assert_eq!(payload, b"hi");

  // The publisher node skips its own row; the peer delivers it locally.
  assert_eq!(
    cdc_a.apply_cdc_change(&put_change(key.clone(), value.clone())),
    0
  );
  assert_eq!(cdc_b.apply_cdc_change(&put_change(key, value)), 1);

  let out = call_tcp(&mut sub, &mut sub_buf, &[b"PING"])
    .await
    .expect("subscriber ping");
  let text = String::from_utf8_lossy(&out);
  assert!(text.contains("message") && text.contains("news") && text.contains("hi"));

  stop_a.trigger();
  stop_b.trigger();
}

#[hio::test]
async fn cross_node_client_kill_uses_the_trusted_cancel_signal() {
  let shared = SharedMockValkey::new();
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&shared, 1);
  let (addr_b, stop_b, cdc_b) = spawn_peer_node(&shared, 2);

  let mut victim = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial victim");
  let mut victim_buf = Vec::new();
  let id_out = call_tcp(&mut victim, &mut victim_buf, &[b"CLIENT", b"ID"])
    .await
    .expect("client id");
  let RespFrame::Integer(client_id) = decode_one(&id_out) else {
    panic!("CLIENT ID must return an integer");
  };
  let client_id = u64::try_from(client_id).expect("non-negative client id");
  // The high bits carry the stateless owning node id.
  assert_eq!(client_node_id(client_id), 2);

  let mut killer = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial killer");
  let mut killer_buf = Vec::new();
  let kill_out = call_tcp(
    &mut killer,
    &mut killer_buf,
    &[b"CLIENT", b"KILL", b"ID", client_id.to_string().as_bytes()],
  )
  .await
  .expect("client kill");
  assert_eq!(decode_one(&kill_out), RespFrame::Integer(1));

  let row_li = scan_cancel(&shared, 2).await;
  let (key, value) = row_li.into_iter().next().expect("cancel signal row");
  let signal = CancelSignal::decode(&value).expect("cancel signal value");
  assert_eq!(signal.auth, CancelAuth::Trusted);
  assert_eq!(signal.reason, CancelReason::Terminate);
  // The same row is addressed to node B only; node A's handle ignores it.
  assert_eq!(cdc_b.apply_cdc_change(&put_change(key, value)), 1);

  assert!(
    call_tcp(&mut victim, &mut victim_buf, &[b"PING"])
      .await
      .is_err(),
    "the killed connection must be closed by its owning node"
  );

  stop_a.trigger();
  stop_b.trigger();
}

#[hio::test]
async fn script_cache_is_shared_and_flush_epoch_invalidates_peers() {
  let shared = SharedMockValkey::new();
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&shared, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer_node(&shared, 2);

  let mut node_a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial node_a");
  let mut buf_a = Vec::new();
  let mut node_b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial node_b");
  let mut buf_b = Vec::new();

  let loaded = call_tcp(&mut node_a, &mut buf_a, &[b"SCRIPT", b"LOAD", b"return 42"])
    .await
    .expect("script load a");
  let RespFrame::Bulk(Some(sha)) = decode_one(&loaded) else {
    panic!("SCRIPT LOAD must return a bulk digest");
  };
  let sha = sha.to_vec();
  assert_eq!(sha.len(), 40);

  let evaluated = call_tcp(&mut node_b, &mut buf_b, &[b"EVALSHA", &sha, b"0"])
    .await
    .expect("evalsha b");
  assert_eq!(decode_one(&evaluated), RespFrame::Integer(42));

  let exists = call_tcp(&mut node_b, &mut buf_b, &[b"SCRIPT", b"EXISTS", &sha])
    .await
    .expect("exists b");
  assert_eq!(
    decode_one(&exists),
    RespFrame::Array(Some(vec![RespFrame::Integer(1)]))
  );

  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"SCRIPT", b"FLUSH"])
      .await
      .expect("flush a"),
    b"+OK\r\n"
  );

  let gone = call_tcp(&mut node_b, &mut buf_b, &[b"SCRIPT", b"EXISTS", &sha])
    .await
    .expect("exists after flush b");
  assert_eq!(
    decode_one(&gone),
    RespFrame::Array(Some(vec![RespFrame::Integer(0)]))
  );
  let missing = call_tcp(&mut node_b, &mut buf_b, &[b"EVALSHA", &sha, b"0"])
    .await
    .expect("evalsha after flush b");
  assert!(String::from_utf8_lossy(&missing).starts_with("-NOSCRIPT"));

  stop_a.trigger();
  stop_b.trigger();
}
