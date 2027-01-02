//! Integration tests for `VK3_37`: tenant-scoped Valkey 9.2.2 Pub/Sub.
//!
//! Expects `pub mod pubsub;` to be wired in `src/lib.rs`.

use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId};
use anydb_valkey_engine::{
  Access,
  cmd::ResolveErr,
  pubsub::{
    PubSubCmd, PubSubError, PubSubFrame, PubSubHub, PubSubLimits, PubSubReply, PubSubScope,
    PubSubStats, encode_subscribed_ping, is_allowed_in_subscribed_mode, pattern_literal_prefix,
    pubsub_help_reply, run_cmd, subscribed_mode_err,
  },
};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{CmdArg, RespDecoder, RespFrame, RespVersion};
use hio::MockRuntime;
use hio_buf::LocalBufMut;

type TestResult = Result<(), Box<dyn Error>>;

fn rw_access(prefix: &[u8]) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read: true,
    write: true,
    script: false,
    replica: false,
  }
}

fn ro_access(prefix: &[u8]) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read: true,
    write: false,
    script: false,
    replica: false,
  }
}

fn wo_access(prefix: &[u8]) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read: false,
    write: true,
    script: false,
    replica: false,
  }
}

fn arg_li<'a>(items: &'a [&'a [u8]]) -> Vec<CmdArg<'a>> {
  items.iter().map(|&b| CmdArg::Borrowed(b)).collect()
}

fn assert_hub_empty(hub: &PubSubHub) {
  assert_eq!(hub.stats(), PubSubStats::default());
}

fn encode_frame(frame: &PubSubFrame, version: RespVersion) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut out = LocalBufMut::new();
  frame.encode_into(&mut out, version)?;
  assert_eq!(out.len(), frame.encoded_len(version));
  Ok(out.as_slice().to_vec())
}

#[test]
fn resolve_validates_all_nine_commands_and_arity() -> TestResult {
  assert_eq!(
    PubSubCmd::resolve(b"SUBSCRIBE", None, 1),
    Ok(PubSubCmd::Subscribe)
  );
  assert_eq!(
    PubSubCmd::resolve(b"subscribe", None, 3),
    Ok(PubSubCmd::Subscribe)
  );
  assert_eq!(
    PubSubCmd::resolve(b"SUBSCRIBE", None, 0),
    Err(ResolveErr::Syntax)
  );

  assert_eq!(
    PubSubCmd::resolve(b"UNSUBSCRIBE", None, 0),
    Ok(PubSubCmd::Unsubscribe)
  );
  assert_eq!(
    PubSubCmd::resolve(b"unsubscribe", None, 2),
    Ok(PubSubCmd::Unsubscribe)
  );

  assert_eq!(
    PubSubCmd::resolve(b"PSUBSCRIBE", None, 1),
    Ok(PubSubCmd::Psubscribe)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PSUBSCRIBE", None, 2),
    Ok(PubSubCmd::Psubscribe)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PSUBSCRIBE", None, 0),
    Err(ResolveErr::Syntax)
  );

  assert_eq!(
    PubSubCmd::resolve(b"PUNSUBSCRIBE", None, 0),
    Ok(PubSubCmd::Punsubscribe)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUNSUBSCRIBE", None, 2),
    Ok(PubSubCmd::Punsubscribe)
  );

  assert_eq!(
    PubSubCmd::resolve(b"PUBLISH", None, 2),
    Ok(PubSubCmd::Publish)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBLISH", None, 1),
    Err(ResolveErr::Syntax)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBLISH", None, 3),
    Err(ResolveErr::Syntax)
  );

  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", None, 0),
    Err(ResolveErr::Syntax)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", Some(b"UNKNOWN"), 1),
    Err(ResolveErr::Syntax)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", Some(b"CHANNELS"), 1),
    Ok(PubSubCmd::PubsubChannels)
  );
  assert_eq!(
    PubSubCmd::resolve(b"pubsub", Some(b"channels"), 2),
    Ok(PubSubCmd::PubsubChannels)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", Some(b"CHANNELS"), 3),
    Err(ResolveErr::Syntax)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", Some(b"HELP"), 1),
    Ok(PubSubCmd::PubsubHelp)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", Some(b"HELP"), 2),
    Err(ResolveErr::Syntax)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", Some(b"NUMPAT"), 1),
    Ok(PubSubCmd::PubsubNumpat)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", Some(b"NUMPAT"), 2),
    Err(ResolveErr::Syntax)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", Some(b"NUMSUB"), 1),
    Ok(PubSubCmd::PubsubNumsub)
  );
  assert_eq!(
    PubSubCmd::resolve(b"PUBSUB", Some(b"NUMSUB"), 4),
    Ok(PubSubCmd::PubsubNumsub)
  );
  assert_eq!(
    PubSubCmd::resolve(b"GET", None, 1),
    Err(ResolveErr::Unsupported)
  );
  Ok(())
}

#[test]
fn tenant_and_resource_isolation_hold() -> TestResult {
  let hub = PubSubHub::default();
  let access = rw_access(b"");
  let tenant_a_r1 = PubSubScope::from_ids(OrgId::new(1), DatabaseId::new(10));
  let tenant_a_r2 = PubSubScope::from_ids(OrgId::new(1), DatabaseId::new(20));
  let tenant_b_r1 = PubSubScope::from_ids(OrgId::new(2), DatabaseId::new(10));

  let sub_a1 = hub.register(tenant_a_r1, &rw_access(b""))?;
  let sub_a2 = hub.register(tenant_a_r2, &rw_access(b""))?;
  let sub_b1 = hub.register(tenant_b_r1, &rw_access(b""))?;

  let _ = sub_a1.subscribe(&access, &[b"shared"])?;
  let _ = sub_a2.subscribe(&access, &[b"shared"])?;
  let _ = sub_b1.subscribe(&access, &[b"shared"])?;
  let _ = sub_b1.psubscribe(&access, &[b"sh*"])?;

  let out_a1 = hub.publish(&tenant_a_r1, b"shared", b"hello-a1");
  assert_eq!(out_a1.receivers, 1);
  assert_eq!(out_a1.evicted_slow, 0);
  assert_eq!(
    sub_a1.try_recv(),
    Some(PubSubFrame::Message {
      channel: Rc::from(b"shared".as_slice()),
      payload: Rc::from(b"hello-a1".as_slice()),
    })
  );
  assert_eq!(sub_a2.try_recv(), None);
  assert_eq!(sub_b1.try_recv(), None);

  assert_eq!(hub.numpat(&tenant_a_r1, &access), 0);
  assert_eq!(hub.numpat(&tenant_b_r1, &access), 1);
  assert_eq!(
    hub.numsub(&tenant_a_r1, &[b"shared"]),
    vec![(b"shared".to_vec(), 1)]
  );
  assert_eq!(
    hub.numsub(&tenant_b_r1, &[b"shared"]),
    vec![(b"shared".to_vec(), 1)]
  );

  drop(sub_a1);
  drop(sub_a2);
  drop(sub_b1);
  assert_hub_empty(&hub);
  Ok(())
}

#[test]
fn exact_and_multiple_patterns_all_deliver_and_count() -> TestResult {
  let hub = PubSubHub::default();
  let scope = PubSubScope::new(7, 9);
  let access = rw_access(b"");

  let s1 = hub.register(scope, &rw_access(b""))?;
  let s2 = hub.register(scope, &rw_access(b""))?;

  let sub_frames = s1.subscribe(&access, &[b"news.tech", b"news.tech", b"news.biz"])?;
  assert_eq!(sub_frames.len(), 3);
  assert_eq!(
    sub_frames[0],
    PubSubFrame::Subscribe {
      channel: Rc::from(b"news.tech".as_slice()),
      count: 1,
    }
  );
  assert_eq!(
    sub_frames[1],
    PubSubFrame::Subscribe {
      channel: Rc::from(b"news.tech".as_slice()),
      count: 1,
    }
  );
  assert_eq!(
    sub_frames[2],
    PubSubFrame::Subscribe {
      channel: Rc::from(b"news.biz".as_slice()),
      count: 2,
    }
  );

  let psub_frames = s1.psubscribe(&access, &[b"news.*", b"news.*", b"n*"])?;
  assert_eq!(psub_frames.len(), 3);
  assert_eq!(
    psub_frames[0],
    PubSubFrame::Psubscribe {
      pattern: Rc::from(b"news.*".as_slice()),
      count: 3,
    }
  );
  assert_eq!(
    psub_frames[1],
    PubSubFrame::Psubscribe {
      pattern: Rc::from(b"news.*".as_slice()),
      count: 3,
    }
  );
  assert_eq!(
    psub_frames[2],
    PubSubFrame::Psubscribe {
      pattern: Rc::from(b"n*".as_slice()),
      count: 4,
    }
  );

  let _ = s2.psubscribe(&access, &[b"news.*"])?;
  assert_eq!(hub.numpat(&scope, &access), 3);

  let outcome = hub.publish(&scope, b"news.tech", b"release");
  // s1 receives: 1 message + 2 pmessage; s2 receives: 1 pmessage.
  assert_eq!(outcome.receivers, 4);
  assert_eq!(outcome.evicted_slow, 0);
  assert_eq!(s1.queue_len(), 3);
  assert_eq!(s2.queue_len(), 1);

  assert_eq!(
    s1.try_recv(),
    Some(PubSubFrame::Message {
      channel: Rc::from(b"news.tech".as_slice()),
      payload: Rc::from(b"release".as_slice()),
    })
  );
  let mut p_pats = Vec::new();
  while let Some(frame) = s1.try_recv() {
    match frame {
      PubSubFrame::Pmessage {
        pattern,
        channel,
        payload,
      } => {
        assert_eq!(channel.as_ref(), b"news.tech");
        assert_eq!(payload.as_ref(), b"release");
        p_pats.push(pattern.to_vec());
      }
      other => return Err(format!("unexpected frame: {other:?}").into()),
    }
  }
  p_pats.sort_unstable();
  assert_eq!(p_pats, vec![b"n*".to_vec(), b"news.*".to_vec()]);

  drop(s1);
  drop(s2);
  assert_hub_empty(&hub);
  Ok(())
}

#[test]
fn unsubscribe_and_punsubscribe_semantics_and_independence() -> TestResult {
  let hub = PubSubHub::default();
  let scope = PubSubScope::new(1, 1);
  let access = rw_access(b"");
  let sub = hub.register(scope, &rw_access(b""))?;

  // Unsubscribing when empty emits null channel/pattern with count 0.
  assert_eq!(
    sub.unsubscribe(&[]),
    vec![PubSubFrame::Unsubscribe {
      channel: None,
      count: 0,
    }]
  );
  assert_eq!(
    sub.punsubscribe(&[]),
    vec![PubSubFrame::Punsubscribe {
      pattern: None,
      count: 0,
    }]
  );

  let _ = sub.subscribe(&access, &[b"b", b"a"])?;
  let _ = sub.psubscribe(&access, &[b"y*", b"x*"])?;
  assert_eq!(sub.subscription_count(), 4);

  // Duplicate unsubscribe args emit one frame each without double-decrementing.
  let dup_unsub = sub.unsubscribe(&[b"a", b"a", b"missing"]);
  assert_eq!(
    dup_unsub,
    vec![
      PubSubFrame::Unsubscribe {
        channel: Some(Rc::from(b"a".as_slice())),
        count: 3,
      },
      PubSubFrame::Unsubscribe {
        channel: Some(Rc::from(b"a".as_slice())),
        count: 3,
      },
      PubSubFrame::Unsubscribe {
        channel: Some(Rc::from(b"missing".as_slice())),
        count: 3,
      },
    ]
  );

  // Empty UNSUBSCRIBE removes remaining exact channels while keeping patterns.
  assert_eq!(
    sub.unsubscribe(&[]),
    vec![PubSubFrame::Unsubscribe {
      channel: Some(Rc::from(b"b".as_slice())),
      count: 2,
    }]
  );
  assert_eq!(
    sub.unsubscribe(&[]),
    vec![PubSubFrame::Unsubscribe {
      channel: None,
      count: 2,
    }]
  );

  // Empty PUNSUBSCRIBE removes all patterns in sorted order.
  assert_eq!(
    sub.punsubscribe(&[]),
    vec![
      PubSubFrame::Punsubscribe {
        pattern: Some(Rc::from(b"x*".as_slice())),
        count: 1,
      },
      PubSubFrame::Punsubscribe {
        pattern: Some(Rc::from(b"y*".as_slice())),
        count: 0,
      },
    ]
  );
  assert!(!sub.is_subscribed());
  drop(sub);
  assert_hub_empty(&hub);
  Ok(())
}

#[test]
fn pubsub_introspection_commands_and_duplicates() -> TestResult {
  let hub = PubSubHub::default();
  let scope = PubSubScope::new(3, 4);
  let full = rw_access(b"");
  let app = rw_access(b"app:");

  let s1 = hub.register(scope, &rw_access(b""))?;
  let s2 = hub.register(scope, &rw_access(b"app:"))?;
  let _ = s1.subscribe(&full, &[b"app:chat", b"sys:audit", b"app:alerts"])?;
  let _ = s2.subscribe(&app, &[b"app:chat"])?;
  let _ = s1.psubscribe(&full, &[b"sys:*", b"app:*"])?;
  let _ = s2.psubscribe(&app, &[b"app:log.*"])?;

  // PUBSUB CHANNELS without and with pattern, plus prefix filtering.
  let all_ch = run_cmd(&hub, &s1, &full, PubSubCmd::PubsubChannels, &[])?;
  assert_eq!(
    all_ch,
    PubSubReply::Single(Reply::Array(vec![
      Reply::Bulk(b"app:alerts".to_vec()),
      Reply::Bulk(b"app:chat".to_vec()),
      Reply::Bulk(b"sys:audit".to_vec()),
    ]))
  );
  let pat_args = arg_li(&[b"app:*"]);
  let filtered_ch = run_cmd(&hub, &s1, &full, PubSubCmd::PubsubChannels, &pat_args)?;
  assert_eq!(
    filtered_ch,
    PubSubReply::Single(Reply::Array(vec![
      Reply::Bulk(b"app:alerts".to_vec()),
      Reply::Bulk(b"app:chat".to_vec()),
    ]))
  );
  let wildcard_args = arg_li(&[b"*"]);
  let scoped_ch = run_cmd(&hub, &s2, &app, PubSubCmd::PubsubChannels, &wildcard_args)?;
  assert_eq!(
    scoped_ch,
    PubSubReply::Single(Reply::Array(vec![
      Reply::Bulk(b"app:alerts".to_vec()),
      Reply::Bulk(b"app:chat".to_vec()),
    ]))
  );

  // PUBSUB NUMSUB: empty, duplicates, unknown channel, exact-only.
  let empty_ns = run_cmd(&hub, &s1, &full, PubSubCmd::PubsubNumsub, &[])?;
  assert_eq!(empty_ns, PubSubReply::Single(Reply::Array(Vec::new())));

  let ns_args = arg_li(&[b"app:chat", b"app:chat", b"missing", b"app:alerts"]);
  let ns = run_cmd(&hub, &s1, &full, PubSubCmd::PubsubNumsub, &ns_args)?;
  assert_eq!(
    ns,
    PubSubReply::Single(Reply::Array(vec![
      Reply::Bulk(b"app:chat".to_vec()),
      Reply::Integer(2),
      Reply::Bulk(b"app:chat".to_vec()),
      Reply::Integer(2),
      Reply::Bulk(b"missing".to_vec()),
      Reply::Integer(0),
      Reply::Bulk(b"app:alerts".to_vec()),
      Reply::Integer(1),
    ]))
  );

  // PUBSUB NUMPAT respects prefix visibility.
  assert_eq!(
    run_cmd(&hub, &s1, &full, PubSubCmd::PubsubNumpat, &[])?,
    PubSubReply::Single(Reply::Integer(3))
  );
  assert_eq!(
    run_cmd(&hub, &s2, &app, PubSubCmd::PubsubNumpat, &[])?,
    PubSubReply::Single(Reply::Integer(2))
  );

  // PUBSUB HELP returns expected array of help lines.
  assert_eq!(
    run_cmd(&hub, &s1, &full, PubSubCmd::PubsubHelp, &[])?,
    PubSubReply::Single(pubsub_help_reply())
  );

  drop(s1);
  drop(s2);
  assert_hub_empty(&hub);
  Ok(())
}

#[test]
fn channel_and_pattern_authorization_enforced() -> TestResult {
  assert_eq!(pattern_literal_prefix(b"app:news.*"), b"app:news.");
  assert_eq!(pattern_literal_prefix(b"app\\:news\\**"), b"app:news*");
  assert_eq!(pattern_literal_prefix(b"app:foo[a-z]"), b"app:foo");
  assert_eq!(pattern_literal_prefix(b"app:\\"), b"app:\\");
  assert_eq!(pattern_literal_prefix(b"*"), b"");

  let hub = PubSubHub::default();
  let scope = PubSubScope::new(10, 1);
  let app_ro = ro_access(b"app:");
  let app_wo = wo_access(b"app:");
  let app_rw = rw_access(b"app:");

  let sub = hub.register(scope, &rw_access(b"app:"))?;
  // Prefix mismatch and missing read/write flags are rejected atomically.
  assert_eq!(
    sub.subscribe(&app_ro, &[b"app:ok", b"secret:no"]),
    Err(PubSubError::Denied)
  );
  assert_eq!(sub.subscription_count(), 0);
  assert_eq!(
    sub.subscribe(&app_wo, &[b"app:ok"]),
    Err(PubSubError::Denied)
  );
  assert_eq!(sub.psubscribe(&app_ro, &[b"*"]), Err(PubSubError::Denied));
  assert_eq!(sub.psubscribe(&app_ro, &[b"ap*"]), Err(PubSubError::Denied));
  assert_eq!(
    sub.psubscribe(&app_ro, &[b"app:*"]),
    Ok(vec![PubSubFrame::Psubscribe {
      pattern: Rc::from(b"app:*".as_slice()),
      count: 1,
    }])
  );

  let pub_args = arg_li(&[b"app:x", b"msg"]);
  assert_eq!(
    run_cmd(&hub, &sub, &app_ro, PubSubCmd::Publish, &pub_args),
    Err(PubSubError::Denied)
  );
  let bad_pub = arg_li(&[b"other:x", b"msg"]);
  assert_eq!(
    run_cmd(&hub, &sub, &app_rw, PubSubCmd::Publish, &bad_pub),
    Err(PubSubError::Denied)
  );
  assert_eq!(
    run_cmd(&hub, &sub, &app_wo, PubSubCmd::Publish, &pub_args)?,
    PubSubReply::Single(Reply::Integer(1))
  );

  // Defense in depth: after prefix refresh, deliveries outside the new prefix stop.
  sub.update_access(&ro_access(b"app:v2:"));
  assert_eq!(hub.publish(&scope, b"app:v1:event", b"drop").receivers, 0);
  assert_eq!(hub.publish(&scope, b"app:v2:event", b"keep").receivers, 1);

  drop(sub);
  assert_hub_empty(&hub);
  Ok(())
}

#[test]
fn resp2_and_resp3_wire_frames_and_subscribed_mode_rules() -> TestResult {
  let msg = PubSubFrame::Message {
    channel: Rc::from(b"ch".as_slice()),
    payload: Rc::from(b"a\r\nb\0c".as_slice()),
  };
  let r2 = encode_frame(&msg, RespVersion::Resp2)?;
  let r3 = encode_frame(&msg, RespVersion::Resp3)?;
  assert_eq!(
    r2,
    b"*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$6\r\na\r\nb\0c\r\n"
  );
  assert_eq!(
    r3,
    b">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$6\r\na\r\nb\0c\r\n"
  );

  let pmsg = PubSubFrame::Pmessage {
    pattern: Rc::from(b"c*".as_slice()),
    channel: Rc::from(b"ch".as_slice()),
    payload: Rc::from(b"".as_slice()),
  };
  assert_eq!(
    encode_frame(&pmsg, RespVersion::Resp3)?,
    b">4\r\n$8\r\npmessage\r\n$2\r\nc*\r\n$2\r\nch\r\n$0\r\n\r\n"
  );

  let empty_unsub = PubSubFrame::Unsubscribe {
    channel: None,
    count: 0,
  };
  assert_eq!(
    encode_frame(&empty_unsub, RespVersion::Resp2)?,
    b"*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:0\r\n"
  );
  assert_eq!(
    encode_frame(&empty_unsub, RespVersion::Resp3)?,
    b">3\r\n$11\r\nunsubscribe\r\n_\r\n:0\r\n"
  );

  let mut decoder = RespDecoder::new(&r3);
  assert_eq!(
    decoder.next_frame()?,
    Some(RespFrame::Push(vec![
      RespFrame::Bulk(Some(b"message")),
      RespFrame::Bulk(Some(b"ch")),
      RespFrame::Bulk(Some(b"a\r\nb\0c")),
    ]))
  );

  // Subscribed-mode restrictions.
  assert!(is_allowed_in_subscribed_mode(
    RespVersion::Resp2,
    b"SUBSCRIBE"
  ));
  assert!(is_allowed_in_subscribed_mode(
    RespVersion::Resp2,
    b"unsubscribe"
  ));
  assert!(is_allowed_in_subscribed_mode(
    RespVersion::Resp2,
    b"PSUBSCRIBE"
  ));
  assert!(is_allowed_in_subscribed_mode(
    RespVersion::Resp2,
    b"PUNSUBSCRIBE"
  ));
  assert!(is_allowed_in_subscribed_mode(RespVersion::Resp2, b"PING"));
  assert!(is_allowed_in_subscribed_mode(RespVersion::Resp2, b"QUIT"));
  assert!(is_allowed_in_subscribed_mode(RespVersion::Resp2, b"RESET"));
  assert!(!is_allowed_in_subscribed_mode(RespVersion::Resp2, b"GET"));
  assert!(!is_allowed_in_subscribed_mode(
    RespVersion::Resp2,
    b"PUBLISH"
  ));
  assert!(!is_allowed_in_subscribed_mode(
    RespVersion::Resp2,
    b"PUBSUB"
  ));
  assert!(is_allowed_in_subscribed_mode(RespVersion::Resp3, b"GET"));
  assert!(is_allowed_in_subscribed_mode(
    RespVersion::Resp3,
    b"PUBLISH"
  ));

  assert_eq!(
    subscribed_mode_err(b"GET"),
    b"ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
  );

  let mut ping_buf = LocalBufMut::new();
  encode_subscribed_ping(&mut ping_buf, RespVersion::Resp2, None)?;
  assert_eq!(ping_buf.as_slice(), b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");

  ping_buf.clear();
  encode_subscribed_ping(&mut ping_buf, RespVersion::Resp2, Some(b"hi"))?;
  assert_eq!(ping_buf.as_slice(), b"*2\r\n$4\r\npong\r\n$2\r\nhi\r\n");

  ping_buf.clear();
  encode_subscribed_ping(&mut ping_buf, RespVersion::Resp3, None)?;
  assert_eq!(ping_buf.as_slice(), b"+PONG\r\n");

  ping_buf.clear();
  encode_subscribed_ping(&mut ping_buf, RespVersion::Resp3, Some(b"hi"))?;
  assert_eq!(ping_buf.as_slice(), b"$2\r\nhi\r\n");
  Ok(())
}

#[test]
fn slow_subscriber_eviction_and_byte_budget_isolate_healthy_clients() -> TestResult {
  let limits = PubSubLimits {
    max_queue_msgs: 2,
    max_queue_bytes: 128,
    ..PubSubLimits::default()
  };
  let hub = PubSubHub::new(limits);
  let scope = PubSubScope::new(5, 5);
  let access = rw_access(b"");

  let fast = hub.register(scope, &rw_access(b""))?;
  let slow = hub.register(scope, &rw_access(b""))?;
  let _ = fast.subscribe(&access, &[b"ev"])?;
  let _ = slow.subscribe(&access, &[b"ev"])?;

  // Fill slow subscriber to msg limit while draining fast.
  assert_eq!(hub.publish(&scope, b"ev", b"1").receivers, 2);
  assert_eq!(hub.publish(&scope, b"ev", b"2").receivers, 2);
  assert!(fast.try_recv().is_some());
  assert!(fast.try_recv().is_some());

  // Third publish overflows slow subscriber and evicts it without hurting fast.
  let out = hub.publish(&scope, b"ev", b"3");
  assert_eq!(out.receivers, 1);
  assert_eq!(out.evicted_slow, 1);
  assert!(slow.is_overflowed());
  assert_eq!(slow.queue_len(), 0);
  assert_eq!(slow.queue_bytes(), 0);
  assert_eq!(slow.subscription_count(), 0);
  assert_eq!(
    slow.subscribe(&access, &[b"ev"]),
    Err(PubSubError::ClientClosed)
  );
  assert_eq!(fast.queue_len(), 1);
  assert!(fast.try_recv().is_some());

  // Byte budget eviction when frame exceeds max_queue_bytes even if msg count < max.
  let byte_slow = hub.register(scope, &rw_access(b""))?;
  let _ = byte_slow.subscribe(&access, &[b"ev"])?;
  let big_payload = vec![b'x'; 200];
  let out_big = hub.publish(&scope, b"ev", &big_payload);
  assert_eq!(out_big.evicted_slow, 2);
  assert_eq!(out_big.receivers, 0);
  assert!(fast.is_overflowed());
  assert!(byte_slow.is_overflowed());

  assert_hub_empty(&hub);
  drop(fast);
  drop(slow);
  drop(byte_slow);
  assert_hub_empty(&hub);
  Ok(())
}

#[test]
fn slow_subscriber_with_exact_and_pattern_hit_subtracts_prior_delivery() -> TestResult {
  let limits = PubSubLimits {
    max_queue_msgs: 1,
    ..PubSubLimits::default()
  };
  let hub = PubSubHub::new(limits);
  let scope = PubSubScope::new(9, 1);
  let access = rw_access(b"");

  let combo = hub.register(scope, &rw_access(b""))?;
  let _ = combo.subscribe(&access, &[b"ev.a"])?;
  let _ = combo.psubscribe(&access, &[b"ev.*"])?;

  let out = hub.publish(&scope, b"ev.a", b"boom");
  assert_eq!(out.receivers, 0);
  assert_eq!(out.evicted_slow, 1);
  assert!(combo.is_overflowed());
  assert_hub_empty(&hub);
  Ok(())
}

#[test]
fn async_notify_wakes_subscriber_on_publish_and_eviction() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let hub = PubSubHub::new(PubSubLimits {
      max_queue_msgs: 1,
      ..PubSubLimits::default()
    });
    let scope = PubSubScope::new(8, 2);
    let access = rw_access(b"");
    let sub = hub.register(scope, &rw_access(b""))?;
    let _ = sub.subscribe(&access, &[b"ch"])?;

    let _ = hub.publish(&scope, b"ch", b"first");
    sub.notified().await;
    let mut out = LocalBufMut::new();
    let drained = sub.drain_into(&mut out, RespVersion::Resp3, 4, 1024)?;
    assert_eq!(drained, 1);
    assert_eq!(
      out.as_slice(),
      b">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$5\r\nfirst\r\n"
    );

    // Overflow notification wakes the task so it can observe eviction immediately.
    let _ = hub.publish(&scope, b"ch", b"one");
    let _ = hub.publish(&scope, b"ch", b"two");
    sub.notified().await;
    assert!(sub.is_overflowed());

    drop(sub);
    assert_hub_empty(&hub);
    Ok(())
  })
}
