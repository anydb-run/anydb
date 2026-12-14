//! Stateless Valkey compute peers sharing one storage cluster over real CDC.
//!
//! Every peer runs the production-shaped CDC consumer: a control-plane feed for
//! cancel signals and runtime ACL documents, three precise data-plane feeds for
//! the pub/sub, script and function registries, and a metadata feed per database
//! that holds a blocked consumer. The suite never applies a CDC change by hand,
//! so a regression in the consumer lifecycle fails here.

#![cfg(feature = "valkey")]

#[path = "valkey_stateless_ha/support.rs"]
mod support;

use core::time::Duration;

use anydb_kv_mock::MockCluster;
use anydb_srv::admin::{MetricsSnapshot, route_with_health};
use anydb_valkey_server::meta_codec::client_node_id;
use hio::time::sleep;
use support::{
  Frame, TestResult, build_peer, call_tcp, decode_one, dial, function_restore_payload, join2,
  recv_frame, send_tcp, spawn_node, spawn_peer, spawn_peer_isolated,
};

const LUA_BUMP_LIB: &[u8] = b"#!lua name=ha_lib\nredis.register_function('ha_incr', function(keys, args)\n  return redis.call('INCRBY', keys[1], tonumber(args[1]))\nend)\n";
const LUA_ECHO_LIB: &[u8] = b"#!lua name=ha_echo\nredis.register_function('ha_echo', function(keys, args)\n  return args[1]\nend)\n";
#[hio::test]
async fn cross_node_kv_lua_acl_function_search_and_failover() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 1, 0).await?;
  let node_b = spawn_node(&cluster, 2, 0).await?;
  let mut a = dial(node_a.addr).await?;
  let mut buf_a = Vec::new();
  let mut b = dial(node_b.addr).await?;
  let mut buf_b = Vec::new();
  // 1. Cross-node key visibility and a WATCH conflict from the peer node.
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SELECT", b"5"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SET", b"ha:k", b"7"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut b, &mut buf_b, &[b"SELECT", b"5"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    decode_one(&call_tcp(&mut b, &mut buf_b, &[b"GET", b"ha:k"]).await?),
    Frame::Bulk(Some(b"7".to_vec()))
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"WATCH", b"ha:w"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(call_tcp(&mut a, &mut buf_a, &[b"MULTI"]).await?, b"+OK\r\n");
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SET", b"ha:w", b"2"]).await?,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    call_tcp(&mut b, &mut buf_b, &[b"SET", b"ha:w", b"3"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(call_tcp(&mut a, &mut buf_a, &[b"EXEC"]).await?, b"*-1\r\n");
  // 4. SCRIPT LOAD on A -> EVALSHA on B -> SCRIPT FLUSH on A invalidates B.
  let loaded = call_tcp(&mut a, &mut buf_a, &[b"SCRIPT", b"LOAD", b"return 42"]).await?;
  let Frame::Bulk(Some(sha)) = decode_one(&loaded) else {
    panic!("SCRIPT LOAD must return a digest");
  };
  assert_eq!(
    decode_one(&call_tcp(&mut b, &mut buf_b, &[b"EVALSHA", &sha, b"0"]).await?),
    Frame::Integer(42)
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SCRIPT", b"FLUSH"]).await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;
  let gone = call_tcp(&mut b, &mut buf_b, &[b"EVALSHA", &sha, b"0"]).await?;
  assert!(String::from_utf8_lossy(&gone).starts_with("-NOSCRIPT"));
  // 5. Cross-node FUNCTION LOAD / RESTORE / FLUSH.
  assert_eq!(
    decode_one(
      &call_tcp(
        &mut a,
        &mut buf_a,
        &[b"FUNCTION", b"LOAD", b"REPLACE", LUA_BUMP_LIB]
      )
      .await?
    ),
    Frame::Bulk(Some(b"ha_lib".to_vec()))
  );
  assert_eq!(
    decode_one(
      &call_tcp(
        &mut b,
        &mut buf_b,
        &[b"FCALL", b"ha_incr", b"1", b"ha:k", b"5"]
      )
      .await?
    ),
    Frame::Integer(12)
  );
  let restore = function_restore_payload(LUA_ECHO_LIB);
  assert_eq!(
    call_tcp(
      &mut b,
      &mut buf_b,
      &[b"FUNCTION", b"RESTORE", &restore, b"REPLACE"]
    )
    .await?,
    b"+OK\r\n"
  );
  assert_eq!(
    decode_one(&call_tcp(&mut a, &mut buf_a, &[b"FCALL", b"ha_echo", b"0", b"hi"]).await?),
    Frame::Bulk(Some(b"hi".to_vec()))
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"FUNCTION", b"FLUSH"]).await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;
  let flushed = call_tcp(&mut b, &mut buf_b, &[b"FCALL", b"ha_echo", b"0", b"hi"]).await?;
  assert!(String::from_utf8_lossy(&flushed).starts_with("-ERR"));
  // 6. ACL partial update merges the peer's persisted rules, then AUTH/DELUSER.
  assert_eq!(
    call_tcp(
      &mut a,
      &mut buf_a,
      &[
        b"ACL", b"SETUSER", b"ha$user", b"reset", b"on", b">pw", b"~a:*", b"db=5", b"+@all"
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut b,
      &mut buf_b,
      &[b"ACL", b"SETUSER", b"ha$user", b"~b:*"]
    )
    .await?,
    b"+OK\r\n"
  );
  let mut user = dial(node_a.addr).await?;
  let mut user_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"AUTH", b"ha$user", b"pw"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"SELECT", b"5"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"SET", b"a:1", b"va"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"SET", b"b:1", b"vb"]).await?,
    b"+OK\r\n"
  );
  let denied = call_tcp(&mut user, &mut user_buf, &[b"SET", b"c:1", b"vc"]).await?;
  assert!(String::from_utf8_lossy(&denied).starts_with("-NOPERM"));
  assert_eq!(
    decode_one(&call_tcp(&mut b, &mut buf_b, &[b"ACL", b"DELUSER", b"ha$user"]).await?),
    Frame::Integer(1)
  );
  let mut rejected = dial(node_a.addr).await?;
  let mut rejected_buf = Vec::new();
  let auth_rej = call_tcp(
    &mut rejected,
    &mut rejected_buf,
    &[b"AUTH", b"ha$user", b"pw"],
  )
  .await?;
  assert!(String::from_utf8_lossy(&auth_rej).starts_with("-WRONGPASS"));
  // 8. Cross-node FT.* index visibility and an explicit CONFIG SET refusal.
  assert_eq!(
    call_tcp(
      &mut a,
      &mut buf_a,
      &[
        b"FT.CREATE",
        b"ha_idx",
        b"ON",
        b"HASH",
        b"PREFIX",
        b"1",
        b"doc:",
        b"SCHEMA",
        b"title",
        b"TEXT"
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut a,
      &mut buf_a,
      &[b"HSET", b"doc:1", b"title", b"hello world"]
    )
    .await?,
    b":1\r\n"
  );
  let found = call_tcp(&mut b, &mut buf_b, &[b"FT.SEARCH", b"ha_idx", b"hello"]).await?;
  let Frame::Array(item_li) = decode_one(&found) else {
    panic!("FT.SEARCH must return an array");
  };
  assert!(item_li.contains(&Frame::Bulk(Some(b"doc:1".to_vec()))));
  let config = call_tcp(&mut b, &mut buf_b, &[b"CONFIG", b"SET", b"maxmemory", b"1"]).await?;
  assert!(String::from_utf8_lossy(&config).starts_with("-ERR"));
  // 9. Removing node A leaves node B serving the same committed state.
  node_a.stop.trigger();
  drop(a);
  sleep(Duration::from_millis(50)).await;
  assert_eq!(
    decode_one(&call_tcp(&mut b, &mut buf_b, &[b"GET", b"ha:k"]).await?),
    Frame::Bulk(Some(b"12".to_vec()))
  );
  // Readiness follows the real node latch: a running node is 200 and a
  // triggered node is 503.
  let snapshot = MetricsSnapshot::default();
  assert_eq!(
    route_with_health("/healthz", &snapshot, !node_b.stop.hit()).status,
    200
  );
  node_b.stop.trigger();
  assert_eq!(
    route_with_health("/healthz", &snapshot, !node_b.stop.hit()).status,
    503
  );
  drop(node_a);
  drop(node_b);
  Ok(())
}
#[hio::test]
async fn cross_node_pubsub_blocking_and_same_node_mesh() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 11, 0).await?;
  let node_b = spawn_node(&cluster, 12, 0).await?;
  // 2. A `BLPOP` parked on A is woken by a `LPUSH` committed on B.
  let mut blocked = dial(node_a.addr).await?;
  let mut blocked_buf = Vec::new();
  send_tcp(&mut blocked, &[b"BLPOP", b"ha:q", b"30"]).await?;
  sleep(Duration::from_millis(300)).await;
  let mut pusher = dial(node_b.addr).await?;
  let mut pusher_buf = Vec::new();
  assert_eq!(
    decode_one(&call_tcp(&mut pusher, &mut pusher_buf, &[b"LPUSH", b"ha:q", b"job"]).await?),
    Frame::Integer(1)
  );
  let popped = recv_frame(&mut blocked, &mut blocked_buf).await?;
  assert_eq!(
    decode_one(&popped),
    Frame::Array(vec![
      Frame::Bulk(Some(b"ha:q".to_vec())),
      Frame::Bulk(Some(b"job".to_vec())),
    ])
  );
  // A blocked `XREAD` on A is woken by an `XADD` committed on B.
  let mut stream_reader = dial(node_a.addr).await?;
  let mut stream_buf = Vec::new();
  send_tcp(
    &mut stream_reader,
    &[b"XREAD", b"BLOCK", b"30000", b"STREAMS", b"ha:s", b"0-0"],
  )
  .await?;
  sleep(Duration::from_millis(300)).await;
  assert!(
    !call_tcp(
      &mut pusher,
      &mut pusher_buf,
      &[b"XADD", b"ha:s", b"*", b"field", b"value"]
    )
    .await?
    .is_empty()
  );
  let read = recv_frame(&mut stream_reader, &mut stream_buf).await?;
  let text = String::from_utf8_lossy(&read);
  assert!(text.contains("ha:s") && text.contains("field"));
  // 3. Cross-node PUBLISH/SUBSCRIBE, PSUBSCRIBE and shard channels.
  let mut pub_a = dial(node_a.addr).await?;
  let mut pub_a_buf = Vec::new();
  let mut sub = dial(node_b.addr).await?;
  let mut sub_buf = Vec::new();
  send_tcp(&mut sub, &[b"SUBSCRIBE", b"news"]).await?;
  let _ = recv_frame(&mut sub, &mut sub_buf).await?;
  send_tcp(&mut sub, &[b"PSUBSCRIBE", b"news.*"]).await?;
  let _ = recv_frame(&mut sub, &mut sub_buf).await?;
  send_tcp(&mut sub, &[b"SSUBSCRIBE", b"shard"]).await?;
  let _ = recv_frame(&mut sub, &mut sub_buf).await?;
  assert_eq!(
    decode_one(&call_tcp(&mut pub_a, &mut pub_a_buf, &[b"PUBLISH", b"news", b"hi"]).await?),
    Frame::Integer(0)
  );
  assert!(
    recv_frame(&mut sub, &mut sub_buf)
      .await?
      .windows(2)
      .any(|w| w == b"hi".as_slice())
  );
  assert_eq!(
    decode_one(&call_tcp(&mut pub_a, &mut pub_a_buf, &[b"PUBLISH", b"news.1", b"pm"]).await?),
    Frame::Integer(0)
  );
  assert!(
    recv_frame(&mut sub, &mut sub_buf)
      .await?
      .windows(2)
      .any(|w| w == b"pm".as_slice())
  );
  assert_eq!(
    decode_one(&call_tcp(&mut pub_a, &mut pub_a_buf, &[b"SPUBLISH", b"shard", b"sm"]).await?),
    Frame::Integer(0)
  );
  assert!(
    recv_frame(&mut sub, &mut sub_buf)
      .await?
      .windows(2)
      .any(|w| w == b"sm".as_slice())
  );
  // Same-node dual core: the publishing core skips its own echo while the
  // sibling core consumes the row through CDC, so the message arrives once.
  let (core0, runtime0, ts0) = build_peer(&cluster, 21, 0).await?;
  let (core1, runtime1, ts1) = build_peer(&cluster, 21, 1).await?;
  let peer0 = spawn_peer(core0, runtime0, ts0)?;
  let peer1 = spawn_peer(core1, runtime1, ts1)?;
  let mut local_sub = dial(peer1.addr).await?;
  let mut local_buf = Vec::new();
  send_tcp(&mut local_sub, &[b"SUBSCRIBE", b"local"]).await?;
  let _ = recv_frame(&mut local_sub, &mut local_buf).await?;
  let mut local_pub = dial(peer0.addr).await?;
  let mut local_pub_buf = Vec::new();
  assert_eq!(
    decode_one(
      &call_tcp(
        &mut local_pub,
        &mut local_pub_buf,
        &[b"PUBLISH", b"local", b"once"]
      )
      .await?
    ),
    Frame::Integer(0)
  );
  let one = recv_frame(&mut local_sub, &mut local_buf).await?;
  assert!(one.windows(4).any(|w| w == b"once".as_slice()));
  // A PING must resolve to a PONG, proving no duplicate message was queued.
  let ping = call_tcp(&mut local_sub, &mut local_buf, &[b"PING"]).await?;
  assert!(String::from_utf8_lossy(&ping).contains("pong"));
  node_a.stop.trigger();
  node_b.stop.trigger();
  peer0.stop.trigger();
  peer1.stop.trigger();
  drop(node_a);
  drop(node_b);
  drop(peer0);
  drop(peer1);
  Ok(())
}
#[hio::test]
async fn cross_node_client_kill_and_cross_tenant_rejection() -> TestResult {
  let cluster = MockCluster::new();
  let high_node = u64::from(u32::MAX);
  let node_a = spawn_node(&cluster, high_node, 0).await?;
  let node_b = spawn_node(&cluster, 1_u64 << 20, 0).await?;
  // 7. A high-bit node id survives the wire layout and reaches the exact peer.
  let mut victim = dial(node_b.addr).await?;
  let mut victim_buf = Vec::new();
  let id_out = call_tcp(&mut victim, &mut victim_buf, &[b"CLIENT", b"ID"]).await?;
  let Frame::Integer(client_id) = decode_one(&id_out) else {
    panic!("CLIENT ID must return an integer");
  };
  let client_id = u64::try_from(client_id).expect("non-negative client id");
  assert_eq!(client_node_id(client_id), 1_u64 << 20);
  // A different tenant can never cancel the session, even with the right id.
  let mut other = dial(node_a.addr).await?;
  let mut other_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut other,
      &mut other_buf,
      &[b"AUTH", b"default@other", b""]
    )
    .await?,
    b"+OK\r\n"
  );
  let denied = call_tcp(
    &mut other,
    &mut other_buf,
    &[b"CLIENT", b"KILL", b"ID", client_id.to_string().as_bytes()],
  )
  .await?;
  assert_eq!(decode_one(&denied), Frame::Integer(1));
  sleep(Duration::from_millis(100)).await;
  assert!(
    call_tcp(&mut victim, &mut victim_buf, &[b"PING"])
      .await
      .is_ok(),
    "a cross-tenant kill must not disconnect the victim"
  );
  // The owning tenant disconnects the same session through the sys CDC feed.
  let mut killer = dial(node_a.addr).await?;
  let mut killer_buf = Vec::new();
  assert_eq!(
    decode_one(
      &call_tcp(
        &mut killer,
        &mut killer_buf,
        &[b"CLIENT", b"KILL", b"ID", client_id.to_string().as_bytes()],
      )
      .await?
    ),
    Frame::Integer(1)
  );
  let mut closed = false;
  for _ in 0..100 {
    if call_tcp(&mut victim, &mut victim_buf, &[b"PING"])
      .await
      .is_err()
    {
      closed = true;
      break;
    }
    sleep(Duration::from_millis(20)).await;
  }
  assert!(closed, "the owning node must disconnect the killed client");
  // Same-node cross-core kill: core 0 cancels a session parked on core 1.
  let (core0, runtime0, ts0) = build_peer(&cluster, 31, 0).await?;
  let (core1, runtime1, ts1) = build_peer(&cluster, 31, 1).await?;
  let peer0 = spawn_peer(core0, runtime0, ts0)?;
  let peer1 = spawn_peer(core1, runtime1, ts1)?;
  let mut cross = dial(peer1.addr).await?;
  let mut cross_buf = Vec::new();
  let cross_id = call_tcp(&mut cross, &mut cross_buf, &[b"CLIENT", b"ID"]).await?;
  let Frame::Integer(cross_id) = decode_one(&cross_id) else {
    panic!("CLIENT ID must return an integer");
  };
  let mut cross_killer = dial(peer0.addr).await?;
  let mut cross_killer_buf = Vec::new();
  assert_eq!(
    decode_one(
      &call_tcp(
        &mut cross_killer,
        &mut cross_killer_buf,
        &[b"CLIENT", b"KILL", b"ID", cross_id.to_string().as_bytes()],
      )
      .await?
    ),
    Frame::Integer(1)
  );
  let mut cross_closed = false;
  for _ in 0..100 {
    if call_tcp(&mut cross, &mut cross_buf, &[b"PING"])
      .await
      .is_err()
    {
      cross_closed = true;
      break;
    }
    sleep(Duration::from_millis(20)).await;
  }
  assert!(
    cross_closed,
    "a same-node sibling core must honor the signal"
  );
  node_a.stop.trigger();
  node_b.stop.trigger();
  peer0.stop.trigger();
  peer1.stop.trigger();
  drop(node_a);
  drop(node_b);
  drop(peer0);
  drop(peer1);
  Ok(())
}

#[hio::test]
async fn concurrent_acl_set_user_keeps_both_rewrite_rule() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 51, 0).await?;
  let node_b = spawn_node(&cluster, 52, 0).await?;
  let mut a = dial(node_a.addr).await?;
  let mut buf_a = Vec::new();
  let mut b = dial(node_b.addr).await?;
  let mut buf_b = Vec::new();
  // Both peers merge a clause into the same user at the same time, so the
  // loser must retry the transaction instead of overwriting the winner.
  let (set_a, set_b) = join2(
    call_tcp(
      &mut a,
      &mut buf_a,
      &[
        b"ACL",
        b"SETUSER",
        b"cas$user",
        b"on",
        b">pw",
        b"~a:*",
        b"db=5",
        b"+@all",
      ],
    ),
    call_tcp(
      &mut b,
      &mut buf_b,
      &[b"ACL", b"SETUSER", b"cas$user", b"~b:*"],
    ),
  )
  .await;
  assert_eq!(set_a?, b"+OK\r\n");
  assert_eq!(set_b?, b"+OK\r\n");
  let mut user = dial(node_a.addr).await?;
  let mut user_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"AUTH", b"cas$user", b"pw"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"SELECT", b"5"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"SET", b"a:1", b"va"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"SET", b"b:1", b"vb"]).await?,
    b"+OK\r\n"
  );
  let denied = call_tcp(&mut user, &mut user_buf, &[b"SET", b"c:1", b"vc"]).await?;
  assert!(String::from_utf8_lossy(&denied).starts_with("-NOPERM"));
  node_a.stop.trigger();
  node_b.stop.trigger();
  Ok(())
}

#[hio::test]
async fn concurrent_function_load_and_script_flush_never_resurrect() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 61, 0).await?;
  let node_b = spawn_node(&cluster, 62, 0).await?;
  let mut a = dial(node_a.addr).await?;
  let mut buf_a = Vec::new();
  let mut b = dial(node_b.addr).await?;
  let mut buf_b = Vec::new();
  assert_eq!(
    decode_one(
      &call_tcp(
        &mut a,
        &mut buf_a,
        &[b"FUNCTION", b"LOAD", b"REPLACE", LUA_BUMP_LIB]
      )
      .await?
    ),
    Frame::Bulk(Some(b"ha_lib".to_vec()))
  );
  // A replaces its library while B loads a script; neither registry may clear
  // the other.
  let (replaced, loaded) = join2(
    call_tcp(
      &mut a,
      &mut buf_a,
      &[b"FUNCTION", b"LOAD", b"REPLACE", LUA_ECHO_LIB],
    ),
    call_tcp(&mut b, &mut buf_b, &[b"SCRIPT", b"LOAD", b"return 7"]),
  )
  .await;
  assert_eq!(
    decode_one(&replaced?),
    Frame::Bulk(Some(b"ha_echo".to_vec()))
  );
  let Frame::Bulk(Some(sha)) = decode_one(&loaded?) else {
    panic!("SCRIPT LOAD must return a digest");
  };
  sleep(Duration::from_millis(50)).await;
  assert_eq!(
    decode_one(&call_tcp(&mut b, &mut buf_b, &[b"FCALL", b"ha_echo", b"0", b"hi"]).await?),
    Frame::Bulk(Some(b"hi".to_vec()))
  );
  assert_eq!(
    decode_one(&call_tcp(&mut a, &mut buf_a, &[b"EVALSHA", &sha, b"0"]).await?),
    Frame::Integer(7)
  );
  // Flushing the script cache while the peer reloads a library must not revive
  // the flushed script or drop the reloaded function.
  let (reloaded, flushed) = join2(
    call_tcp(
      &mut a,
      &mut buf_a,
      &[b"FUNCTION", b"LOAD", b"REPLACE", LUA_BUMP_LIB],
    ),
    call_tcp(&mut b, &mut buf_b, &[b"SCRIPT", b"FLUSH"]),
  )
  .await;
  assert_eq!(
    decode_one(&reloaded?),
    Frame::Bulk(Some(b"ha_lib".to_vec()))
  );
  assert_eq!(flushed?, b"+OK\r\n");
  sleep(Duration::from_millis(50)).await;
  assert_eq!(
    decode_one(
      &call_tcp(
        &mut b,
        &mut buf_b,
        &[b"FCALL", b"ha_incr", b"1", b"cas:k", b"5"]
      )
      .await?
    ),
    Frame::Integer(5)
  );
  let gone = call_tcp(&mut a, &mut buf_a, &[b"EVALSHA", &sha, b"0"]).await?;
  assert!(String::from_utf8_lossy(&gone).starts_with("-NOSCRIPT"));
  node_a.stop.trigger();
  node_b.stop.trigger();
  Ok(())
}

#[hio::test]
async fn feed_reconnect_resync_refreshes_a_pure_acl_tenant() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 71, 0).await?;
  // Node B keeps its listener but never starts a CDC consumer, so the ACL row
  // committed on A is exactly the row a dropped feed would have missed.
  let (server_b, _runtime_b, _ts_b) = build_peer(&cluster, 72, 0).await?;
  let node_b = spawn_peer_isolated(server_b)?;
  let mut b = dial(node_b.addr).await?;
  let mut buf_b = Vec::new();
  let stale = call_tcp(&mut b, &mut buf_b, &[b"ACL", b"GETUSER", b"re$user"]).await?;
  assert!(!String::from_utf8_lossy(&stale).contains("b:*"));
  let mut a = dial(node_a.addr).await?;
  let mut buf_a = Vec::new();
  assert_eq!(
    call_tcp(
      &mut a,
      &mut buf_a,
      &[
        b"ACL", b"SETUSER", b"re$user", b"on", b">pw", b"~b:*", b"db=5", b"+@all",
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  // The pure key-value/ACL tenant never ran Lua and was never explicitly
  // marked dirty, so only the reconnect generation can force the reload.
  let still_stale = call_tcp(&mut b, &mut buf_b, &[b"ACL", b"GETUSER", b"re$user"]).await?;
  assert!(!String::from_utf8_lossy(&still_stale).contains("b:*"));
  node_b.cdc.mark_resync();
  let fresh = call_tcp(&mut b, &mut buf_b, &[b"ACL", b"GETUSER", b"re$user"]).await?;
  let text = String::from_utf8_lossy(&fresh);
  assert!(
    text.contains("b:*"),
    "resync must reload the ACL row: {text}"
  );
  node_a.stop.trigger();
  node_b.stop.trigger();
  Ok(())
}
