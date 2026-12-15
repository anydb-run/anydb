//! SaaS usage accumulation and billing-ring emission of one Valkey session.

mod support;
use std::{cell::Cell, num::NonZeroU32, rc::Rc};

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId};
use anydb_usage::channel;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::{
  block_on,
  snapshot::{MockServer, auth, server_with_store},
};

fn session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 3, [1; 16], 0)
}

#[test]
fn usage_slice_carries_engine_org_database_and_user() {
  let mut session = session();
  session.add_usage(12, 2, 1, 5);
  let slice = session.take_usage_slice(99).expect("usage slice");
  assert_eq!(slice.engine(), Some(EngineKind::Valkey));
  assert_eq!(slice.node_id, 0);
  assert_eq!(slice.net_byte_cnt, 12);
  assert_eq!(slice.read_op_cnt, 2);
  assert_eq!(slice.write_op_cnt, 1);
  assert_eq!(slice.sql_cpu_us, 5);
  assert_eq!(slice.window_start_ms, 99);
  assert!(session.take_usage_slice(100).is_none());
}

#[test]
fn authenticated_usage_slice_carries_identity_scope() {
  let server = support::snapshot::server_from(auth(&[]));
  let mut session = session();
  let source = AbortSource::new();
  let arg_li = vec![b"AUTH".to_vec(), b"alice@acme".to_vec(), b"secret".to_vec()];
  let mut out = LocalBufMut::new();
  block_on(server.execute(&mut session, &arg_li, &mut out, &source.token())).expect("auth");
  session.add_usage(7, 1, 0, 2);
  let slice = session.take_usage_slice(0).expect("usage slice");
  assert_eq!(slice.engine(), Some(EngineKind::Valkey));
  assert_eq!(slice.org_id, OrgId::new(7).get());
  assert_eq!(slice.db_id, DatabaseId::new(0).get());
  assert_eq!(slice.role_id, RoleId::new(11).get());
}

#[test]
fn usage_ring_receives_flushed_slice() {
  let (sink, mut collector) = channel(8);
  let mut session = session();
  session.usage.org_id = 7;
  session.usage.role_id = 11;
  session.usage_sink = Some(sink);
  session.add_usage(20, 3, 4, 6);
  session.flush_usage();
  assert_eq!(collector.drain(), 1);
  assert!(session.take_usage_slice(0).is_none());
}

#[test]
fn execute_counts_the_served_command() {
  let server = server_with_store();
  let mut session = session();
  let source = AbortSource::new();
  let arg_li = vec![b"GET".to_vec(), b"key".to_vec()];
  let mut out = LocalBufMut::new();
  block_on(server.execute(&mut session, &arg_li, &mut out, &source.token())).expect("execute");
  let slice = session.take_usage_slice(0).expect("usage slice");
  assert_eq!(slice.read_op_cnt, 1);
  assert_eq!(slice.engine(), Some(EngineKind::Valkey));
}

fn command(server: &MockServer, session: &mut ValkeySession, raw: &[&[u8]]) -> String {
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let arg_li = raw.iter().map(|arg| arg.to_vec()).collect::<Vec<_>>();
  block_on(server.execute(session, &arg_li, &mut out, &source.token())).unwrap();
  String::from_utf8_lossy(out.as_slice()).into_owned()
}

#[test]
fn script_cpu_timeout_returns_resp_and_allows_the_next_command() {
  let server = support::snapshot::server_from(auth(&["+@all", "~*"]));
  server.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
  let mut session = session();
  let run = |session: &mut ValkeySession, raw: &[&[u8]]| command(&server, session, raw);
  assert_eq!(
    run(&mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    "+OK\r\n"
  );
  let reply = run(
    &mut session,
    &[
      b"EVAL",
      b"return pcall(function() while true do end end)",
      b"0",
    ],
  );
  assert!(reply.contains("CPU time limit exceeded"), "{reply}");
  assert!(session.usage.sql_cpu_us >= 1000);
  assert_eq!(run(&mut session, &[b"PING"]), "+PONG\r\n");
}

#[test]
fn exec_stops_after_script_timeout_and_select_keeps_old_cpu_owner() {
  let server = support::snapshot::server_from(auth(&["+@all", "~*"]));
  let mut session = session();
  let mut run = |raw: &[&[u8]]| command(&server, &mut session, raw);
  assert_eq!(run(&[b"AUTH", b"alice@acme", b"secret"]), "+OK\r\n");
  let group = Rc::new(Cell::new(NonZeroU32::new(100).unwrap()));
  server
    .cpu_policy()
    .bind(OrgId::new(7), RoleId::new(11), Some(Rc::clone(&group)));
  assert_eq!(run(&[b"MULTI"]), "+OK\r\n");
  assert_eq!(run(&[b"EVAL", b"while true do end", b"0"]), "+QUEUED\r\n");
  assert_eq!(run(&[b"SET", b"later", b"no"]), "+QUEUED\r\n");
  group.set(NonZeroU32::new(1).unwrap());
  let reply = run(&[b"EXEC"]);
  assert!(reply.starts_with("*2\r\n"), "{reply}");
  assert_eq!(
    reply.matches("CPU time limit exceeded").count(),
    2,
    "{reply}"
  );
  group.set(NonZeroU32::new(100).unwrap());
  assert_eq!(run(&[b"GET", b"later"]), "$-1\r\n");

  let (sink, mut collector) = channel(8);
  session.usage_sink = Some(sink);
  let before = session.usage.sql_cpu_us;
  assert!(before >= 1000);
  assert_eq!(
    command(&server, &mut session, &[b"SELECT", b"1"]),
    "+OK\r\n"
  );
  assert_eq!(session.usage.db_id, 1);
  assert_eq!(session.usage.sql_cpu_us, 0);
  let mut old_us = 0;
  collector.drain_limit_with(8, |slice| {
    assert_eq!((slice.org_id, slice.role_id, slice.db_id), (7, 11, 0));
    old_us += slice.sql_cpu_us;
  });
  assert!(old_us >= before);
}

fn large_script_source() -> String {
  let mut src = String::from("local a = 0\n");
  for _ in 0..40_000 {
    src.push_str("a = a + 1\n");
  }
  src.push_str("return a\n");
  src
}

#[test]
fn script_compile_and_function_load_honor_the_cpu_budget() {
  let server = support::snapshot::server_from(auth(&["+@all", "~*"]));
  server.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
  let mut session = session();
  let run = |session: &mut ValkeySession, raw: &[&[u8]]| command(&server, session, raw);
  assert_eq!(
    run(&mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    "+OK\r\n"
  );
  let src = large_script_source();
  for raw in [
    vec![b"EVAL".as_slice(), src.as_bytes(), b"0".as_slice()],
    vec![b"SCRIPT".as_slice(), b"LOAD".as_slice(), src.as_bytes()],
  ] {
    let reply = run(&mut session, &raw);
    assert!(reply.contains("CPU time limit exceeded"), "{reply}");
    assert!(session.usage.sql_cpu_us >= 1000);
    assert_eq!(run(&mut session, &[b"PING"]), "+PONG\r\n");
  }
  let lib = format!("#!lua name=lib\n{src}");
  let reply = run(&mut session, &[b"FUNCTION", b"LOAD", lib.as_bytes()]);
  assert!(reply.contains("CPU time limit exceeded"), "{reply}");
  assert!(session.usage.sql_cpu_us >= 1000);
  assert_eq!(run(&mut session, &[b"PING"]), "+PONG\r\n");
  // The failed load must not leave a partial library behind.
  let reply = run(&mut session, &[b"FUNCTION", b"LIST"]);
  assert!(reply.starts_with("*0\r\n"), "{reply}");
}

#[test]
fn exec_replays_queued_script_compiles_under_one_budget() {
  let server = support::snapshot::server_from(auth(&["+@all", "~*"]));
  server.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
  let mut session = session();
  let run = |session: &mut ValkeySession, raw: &[&[u8]]| command(&server, session, raw);
  assert_eq!(
    run(&mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    "+OK\r\n"
  );
  let src = large_script_source();
  assert_eq!(run(&mut session, &[b"MULTI"]), "+OK\r\n");
  assert_eq!(
    run(&mut session, &[b"EVAL", src.as_bytes(), b"0"]),
    "+QUEUED\r\n"
  );
  assert_eq!(run(&mut session, &[b"PING"]), "+QUEUED\r\n");
  let reply = run(&mut session, &[b"EXEC"]);
  assert!(reply.starts_with("*2\r\n"), "{reply}");
  assert!(
    reply.matches("CPU time limit exceeded").count() >= 1,
    "{reply}"
  );
  // The connection remains usable with a fresh per-command budget.
  assert_eq!(run(&mut session, &[b"PING"]), "+PONG\r\n");
}

#[test]
fn cpu_group_policy_is_scoped_to_one_org() {
  let server = support::snapshot::server_from(support::snapshot::auth_two_org());
  let group = Rc::new(Cell::new(NonZeroU32::new(1).unwrap()));
  server
    .cpu_policy()
    .bind(OrgId::new(7), RoleId::new(11), Some(group));
  let mut alice = session();
  let mut bob = session();
  let run = |session: &mut ValkeySession, raw: &[&[u8]]| command(&server, session, raw);
  assert_eq!(
    run(&mut alice, &[b"AUTH", b"alice@acme", b"secret"]),
    "+OK\r\n"
  );
  assert_eq!(
    run(&mut bob, &[b"AUTH", b"bob@globex", b"secret"]),
    "+OK\r\n"
  );
  let src = large_script_source();
  let limited = run(&mut alice, &[b"EVAL", src.as_bytes(), b"0"]);
  assert!(limited.contains("CPU time limit exceeded"), "{limited}");
  let ok_src = "local a = 0 for i = 1, 100 do a = a + i end return a";
  assert_eq!(
    run(&mut bob, &[b"EVAL", ok_src.as_bytes(), b"0"]),
    ":5050\r\n"
  );
  assert_eq!(run(&mut alice, &[b"PING"]), "+PONG\r\n");
  assert_eq!(run(&mut bob, &[b"PING"]), "+PONG\r\n");
}
