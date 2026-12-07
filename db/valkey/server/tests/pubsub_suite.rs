//! Pub/sub fan-out, push framing, channel ACLs and cross-core delivery.

mod support;

use anydb_base::Tso;
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeyServer, ValkeySession};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::block_on;

fn session(id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, id, [1; 16], 0)
}

fn run(
  server: &ValkeyServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (Vec<u8>, SessionControl) {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control =
    block_on(server.execute(session, &owned, &mut out, &source.token())).expect("execute");
  (out.as_slice().to_vec(), control)
}

fn text(raw: &[u8]) -> String {
  String::from_utf8_lossy(raw).into_owned()
}

fn key_event(key: &[u8]) -> WatchEvent {
  WatchEvent {
    payload: WatchPayload::Key(key.to_vec()),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::Generic,
  }
}

#[test]
fn resp2_subscribe_publish_delivers_a_push() {
  let server = ValkeyServer::default();
  let mut sub = session(1);
  let mut publisher = session(2);
  let (out, _) = run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  assert_eq!(out, b"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "hi"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert_eq!(
    out,
    b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n*2\r\n$4\r\npong\r\n$0\r\n\r\n"
  );
  assert!(!sub.is_clean_idle());
  run(&server, &mut sub, &["UNSUBSCRIBE", "news"]);
  assert!(sub.is_clean_idle());
}

#[test]
fn resp3_uses_push_frames() {
  let server = ValkeyServer::default();
  let mut sub = session(3);
  let mut publisher = session(4);
  run(&server, &mut sub, &["HELLO", "3"]);
  let (out, _) = run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  assert_eq!(out, b">3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");
  run(&server, &mut publisher, &["PUBLISH", "news", "hi"]);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(out.starts_with(b">3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n"));
}

#[test]
fn pattern_and_shard_messages_use_their_own_frames() {
  let server = ValkeyServer::default();
  let mut sub = session(5);
  let mut publisher = session(6);
  let (out, _) = run(&server, &mut sub, &["PSUBSCRIBE", "n*"]);
  assert!(text(&out).contains("psubscribe"));
  run(&server, &mut publisher, &["PUBLISH", "news", "hi"]);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("pmessage"));
  assert!(body.contains("n*"));
  let (out, _) = run(&server, &mut sub, &["SSUBSCRIBE", "sh"]);
  assert!(text(&out).contains("ssubscribe"));
  let (out, _) = run(&server, &mut publisher, &["SPUBLISH", "sh", "shard"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(text(&out).contains("smessage"));
}

#[test]
fn pubsub_introspection_reports_local_state() {
  let server = ValkeyServer::default();
  let mut sub = session(7);
  let mut probe = session(8);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  run(&server, &mut sub, &["PSUBSCRIBE", "n*"]);
  run(&server, &mut sub, &["SSUBSCRIBE", "shard"]);
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "CHANNELS"]);
  assert_eq!(out, b"*1\r\n$4\r\nnews\r\n");
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "NUMSUB", "news", "none"]);
  assert_eq!(out, b"*4\r\n$4\r\nnews\r\n:1\r\n$4\r\nnone\r\n:0\r\n");
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "NUMPAT"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "SHARDCHANNELS"]);
  assert_eq!(out, b"*1\r\n$5\r\nshard\r\n");
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "SHARDNUMSUB", "shard"]);
  assert_eq!(out, b"*2\r\n$5\r\nshard\r\n:1\r\n");
}

#[test]
fn channel_acl_blocks_subscribe_and_publish() {
  let server = ValkeyServer::with_auth(support::snapshot::auth(&["~allowed:*"]));
  let mut sub = session(9);
  let (out, _) = run(&server, &mut sub, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut sub, &["SUBSCRIBE", "allowed:1"]);
  assert!(text(&out).starts_with("*3\r\n$9\r\nsubscribe"));
  let (out, _) = run(&server, &mut sub, &["SUBSCRIBE", "denied:1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let mut publisher = session(19);
  run(&server, &mut publisher, &["AUTH", "alice@acme", "secret"]);
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "denied:1", "x"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn disconnect_deregisters_every_subscription() {
  let server = ValkeyServer::default();
  let mut probe = session(10);
  {
    let mut sub = session(11);
    run(&server, &mut sub, &["SUBSCRIBE", "gone"]);
  }
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "CHANNELS"]);
  assert_eq!(out, b"*0\r\n");
}

#[test]
fn linked_cores_exchange_published_messages() {
  let core_a = ValkeyServer::default();
  let core_b = ValkeyServer::default();
  core_a.link_mesh(&core_b);
  let mut sub = session(12);
  let mut publisher = session(13);
  run(&core_b, &mut sub, &["SUBSCRIBE", "news"]);
  run(&core_a, &mut publisher, &["PUBLISH", "news", "remote"]);
  let (out, _) = run(&core_b, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("message"));
  assert!(body.contains("remote"));
}

#[test]
fn cdc_event_fans_out_on_the_shard_channel() {
  let server = ValkeyServer::default();
  let mut sub = session(14);
  run(&server, &mut sub, &["SSUBSCRIBE", "invalidated"]);
  assert_eq!(server.on_watch_event(&key_event(b"invalidated")), 1);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("smessage"));
  assert!(body.contains("invalidated"));
}

#[test]
fn resp2_subscribed_mode_filters_regular_commands() {
  let server = ValkeyServer::default();
  let mut sub = session(15);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  let (out, _) = run(&server, &mut sub, &["GET", "k"]);
  let body = text(&out);
  assert!(body.starts_with("-ERR"));
  assert!(body.contains("only (P|S)SUBSCRIBE"));
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert_eq!(out, b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");
}

#[test]
fn resp3_unsubscribe_without_subscriptions_emits_null() {
  let server = ValkeyServer::default();
  let mut sub = session(17);
  run(&server, &mut sub, &["HELLO", "3"]);
  let (out, _) = run(&server, &mut sub, &["UNSUBSCRIBE"]);
  assert_eq!(out, b">3\r\n$11\r\nunsubscribe\r\n_\r\n:0\r\n");
}

#[test]
fn shard_ack_counts_only_shard_subscriptions() {
  let server = ValkeyServer::default();
  let mut sub = session(18);
  run(&server, &mut sub, &["SUBSCRIBE", "a"]);
  let (out, _) = run(&server, &mut sub, &["SSUBSCRIBE", "b"]);
  assert_eq!(out, b"*3\r\n$10\r\nssubscribe\r\n$1\r\nb\r\n:1\r\n");
}
