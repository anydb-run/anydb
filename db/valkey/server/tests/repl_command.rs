//! `REPLICAOF`, `SLAVEOF`, `ROLE` and `INFO replication` tenant isolation.

mod support;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeySession};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::{
  block_on,
  snapshot::{MockServer, auth, auth_two_tenant, server},
};

fn session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 71, [9; 16], 0)
}

fn run(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (String, SessionControl) {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control =
    block_on(server.execute(session, &owned, &mut out, &source.token())).expect("execute");
  (
    String::from_utf8_lossy(out.as_slice()).into_owned(),
    control,
  )
}

#[test]
fn replication_commands_obey_the_authentication_gate() {
  let server = server();
  let mut session = session();
  let (out, _) = run(&server, &mut session, &["ROLE"]);
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");

  session.auth_required = true;
  let (out, _) = run(&server, &mut session, &["REPLICAOF", "10.0.0.1", "6380"]);
  assert!(out.starts_with("-NOAUTH"));
  let (out, _) = run(&server, &mut session, &["ROLE"]);
  assert!(out.starts_with("-NOAUTH"));
}

#[test]
fn role_reports_master_then_slave_for_the_same_tenant() {
  let server = support::snapshot::server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  let (out, _) = run(&server, &mut session, &["ROLE"]);
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");

  let (out, _) = run(&server, &mut session, &["REPLICAOF", "10.0.0.1", "6380"]);
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run(&server, &mut session, &["ROLE"]);
  assert!(out.starts_with("*5\r\n$5\r\nslave\r\n"));
  assert!(out.contains("$8\r\n10.0.0.1\r\n"));
  assert!(out.contains(":6380\r\n"));
  assert!(out.contains("connect"));

  let (out, _) = run(&server, &mut session, &["HELLO", "2"]);
  assert!(out.contains("slave"));

  let (out, _) = run(&server, &mut session, &["INFO", "replication"]);
  assert!(out.contains("role:slave"));
  assert!(out.contains("master_host:10.0.0.1"));
  assert!(out.contains("master_port:6380"));
  assert!(out.contains("master_link_status:down"));
  assert!(out.contains("slave_repl_offset:0"));

  let (out, _) = run(&server, &mut session, &["SLAVEOF", "NO", "ONE"]);
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run(&server, &mut session, &["ROLE"]);
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");
  let (out, _) = run(&server, &mut session, &["INFO"]);
  assert!(out.contains("role:master"));
}

#[test]
fn info_replication_reports_ascii_zero_id_before_full_resync() {
  let server = support::snapshot::server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut session, &["REPLICAOF", "10.0.0.1", "6380"]).0,
    "+OK\r\n"
  );
  let (out, _) = run(&server, &mut session, &["INFO", "replication"]);
  assert!(
    out.contains("master_replid:0000000000000000000000000000000000000000\r\n"),
    "unexpected identifier field: {out:?}"
  );
  assert!(!out.contains('\0'), "identifier must not carry NUL bytes");
}

#[test]
fn role_rejects_trailing_arguments() {
  let server = server();
  let mut session = session();
  let (out, _) = run(&server, &mut session, &["ROLE", "extra"]);
  assert!(out.starts_with("-ERR"), "expected arity error, got {out}");
}

#[test]
fn replication_state_is_isolated_per_tenant() {
  let server = support::snapshot::server_from(auth_two_tenant());
  let mut alice = session();
  let mut bob = session();
  assert_eq!(
    run(&server, &mut alice, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut bob, &["AUTH", "bob@globex", "secret"]).0,
    "+OK\r\n"
  );

  assert_eq!(
    run(&server, &mut alice, &["REPLICAOF", "10.0.0.1", "6380"]).0,
    "+OK\r\n"
  );
  let (out, _) = run(&server, &mut bob, &["ROLE"]);
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");

  assert_eq!(
    run(&server, &mut bob, &["REPLICAOF", "10.0.0.2", "6381"]).0,
    "+OK\r\n"
  );
  let (out, _) = run(&server, &mut alice, &["ROLE"]);
  assert!(out.contains("10.0.0.1"));
  assert!(!out.contains("10.0.0.2"));
  let (out, _) = run(&server, &mut bob, &["ROLE"]);
  assert!(out.contains("10.0.0.2"));
  assert!(!out.contains("10.0.0.1"));

  // Clearing one tenant never clears the other link.
  assert_eq!(
    run(&server, &mut alice, &["REPLICAOF", "NO", "ONE"]).0,
    "+OK\r\n"
  );
  let (out, _) = run(&server, &mut bob, &["INFO", "replication"]);
  assert!(out.contains("role:slave"));
  assert!(out.contains("master_host:10.0.0.2"));
}

#[test]
fn admin_and_dangerous_acl_cover_the_replication_surface() {
  let server = support::snapshot::server_from(auth(&["-@dangerous", "-@admin"]));
  let mut session = session();
  assert_eq!(
    run(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  let (out, _) = run(&server, &mut session, &["REPLICAOF", "10.0.0.1", "6380"]);
  assert!(out.starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["SLAVEOF", "10.0.0.1", "6380"]);
  assert!(out.starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["ROLE"]);
  assert!(out.starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["INFO", "replication"]);
  assert!(out.starts_with("-NOPERM"));
}

#[test]
fn malformed_replicaof_arguments_are_rejected() {
  let server = support::snapshot::server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  for arg_li in [
    vec!["REPLICAOF"],
    vec!["REPLICAOF", "10.0.0.1"],
    vec!["REPLICAOF", "10.0.0.1", "0"],
    vec!["REPLICAOF", "", "6380"],
    vec!["REPLICAOF", "bad host", "6380"],
    vec!["REPLICAOF", "10.0.0.1", "not-a-port"],
  ] {
    let (out, _) = run(&server, &mut session, &arg_li);
    assert!(out.starts_with("-ERR"), "{arg_li:?} must fail, got {out}");
  }
}
