//! Parked sessions must reject credential-only ACL writes and feed reconnects.

mod support;

use core::net::{Ipv4Addr, SocketAddr};
use std::rc::Rc;

use anydb_base::{Error as BaseError, TenantId};
use anydb_engine_spi::{IdleTls, InlineOutcome, ProtocolServerSpi, RawConn, ResumedConn};
use anydb_net::{ListenerCfg, NetListener};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeyIdle, ValkeySession};
use hio::{current_net_core, tcp::TcpStream};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::{
  cluster,
  snapshot::{self, MockServer},
};

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0)
}

fn park_idle(session: ValkeySession) -> ValkeyIdle {
  let policy = Rc::new(session.policy.clone());
  ValkeyIdle::new(session, policy, None)
}

async fn run_async(server: &MockServer, session: &mut ValkeySession, arg_li: &[&str]) -> Vec<u8> {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = server
    .execute(session, &owned, &mut out, &source.token())
    .await
    .expect("execute");
  assert_eq!(control, SessionControl::Continue);
  out.as_slice().to_vec()
}

/// Accepts one loopback socket pair so a parked session can resume.
async fn socket_pair() -> (TcpStream, TcpStream) {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(
    core.clone(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .expect("bind loopback");
  let addr: SocketAddr = listener.tcp_addr().expect("listener address");
  let client = TcpStream::connect(core, addr).await.expect("dial loopback");
  let server = match listener.accept_raw().await.expect("accept loopback") {
    RawConn::Tcp(stream, _peer) => stream,
    RawConn::Uds(_) => panic!("a TCP listener accepted a UDS stream"),
  };
  (client, server)
}

async fn resume_verdict(server: &MockServer, idle: ValkeyIdle) -> Result<(), BaseError> {
  let (_client, io) = socket_pair().await;
  let source = AbortSource::new();
  let abort = source.token();
  let resumed = ResumedConn {
    id: 0,
    io,
    tls: IdleTls::Plain,
    abort: abort.clone(),
    rx_prefix: Vec::new(),
    session: idle,
  };
  server.resume(resumed, abort).await.map(|_| ())
}

#[hio::test]
async fn password_only_acl_change_rejects_a_parked_resume() {
  let server = snapshot::server_from(snapshot::auth(&[]));
  let mut admin = session(31);
  assert_eq!(
    run_async(&server, &mut admin, &["AUTH", "alice@acme", "secret"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_async(
      &server,
      &mut admin,
      &[
        "ACL",
        "SETUSER",
        "idle$repw",
        "reset",
        "on",
        ">pw",
        "~*",
        "+@all",
      ],
    )
    .await,
    b"+OK\r\n"
  );

  let mut user = session(32);
  assert_eq!(
    run_async(&server, &mut user, &["AUTH", "idle$repw@acme", "pw"]).await,
    b"+OK\r\n"
  );
  let mut idle = park_idle(user);

  // Only the verifier changes; the compiled policy of the user is untouched.
  assert_eq!(
    run_async(
      &server,
      &mut admin,
      &["ACL", "SETUSER", "idle$repw", "resetpass", ">new_pw"],
    )
    .await,
    b"+OK\r\n"
  );

  let mut tx = Vec::new();
  assert_eq!(
    server.try_inline_idle(&mut idle, b"PING\r\n", &mut tx),
    InlineOutcome::Unpark,
    "a credential-only commit must leave the inline fast path"
  );
  assert!(tx.is_empty());
  assert!(
    matches!(resume_verdict(&server, idle).await, Err(BaseError::Auth)),
    "a parked session with revoked credentials must not resume"
  );
}

#[hio::test]
async fn feed_reconnect_forces_a_parked_acl_reload_before_resume() {
  let cluster = cluster::new_cluster();
  // The two listeners share the control plane but not their in-memory ACL
  // tables; the second one has no CDC consumer, exactly like a disconnected
  // feed.
  let server_a = cluster::attach(&cluster, Rc::new(snapshot::auth(&[])), "valkey");
  let server_b = cluster::attach(&cluster, Rc::new(snapshot::auth(&[])), "valkey");
  let mut admin = session(41);
  assert_eq!(
    run_async(&server_a, &mut admin, &["AUTH", "alice@acme", "secret"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_async(
      &server_a,
      &mut admin,
      &[
        "ACL",
        "SETUSER",
        "idle$resync",
        "reset",
        "on",
        ">pw",
        "~*",
        "+@all",
      ],
    )
    .await,
    b"+OK\r\n"
  );

  let mut user = session(42);
  assert_eq!(
    run_async(&server_b, &mut user, &["AUTH", "idle$resync@acme", "pw"]).await,
    b"+OK\r\n"
  );
  let mut idle = park_idle(user);

  assert_eq!(
    run_async(&server_a, &mut admin, &["ACL", "DELUSER", "idle$resync"],).await,
    b":1\r\n"
  );
  // A skipped CDC row leaves the peer cache stale; the reconnect generation
  // must force the parked socket through the full revalidation path.
  server_b.cdc_handle().mark_resync();
  let mut tx = Vec::new();
  assert_eq!(
    server_b.try_inline_idle(&mut idle, b"PING\r\n", &mut tx),
    InlineOutcome::Unpark,
    "a reconnected feed must leave the inline fast path"
  );
  assert!(tx.is_empty());
  assert!(
    matches!(resume_verdict(&server_b, idle).await, Err(BaseError::Auth)),
    "the resume must reload the ACL and observe the deletion"
  );
}

#[hio::test]
async fn resync_baseline_rejects_every_parked_session_after_one_reload() {
  let cluster = cluster::new_cluster();
  let server_a = cluster::attach(&cluster, Rc::new(snapshot::auth(&[])), "valkey");
  let server_b = cluster::attach(&cluster, Rc::new(snapshot::auth(&[])), "valkey");
  let mut admin = session(51);
  assert_eq!(
    run_async(&server_a, &mut admin, &["AUTH", "alice@acme", "secret"]).await,
    b"+OK\r\n"
  );
  for user in ["idle$gone", "idle$repw2"] {
    assert_eq!(
      run_async(
        &server_a,
        &mut admin,
        &["ACL", "SETUSER", user, "reset", "on", ">pw", "~*", "+@all"],
      )
      .await,
      b"+OK\r\n"
    );
  }

  let mut gone = session(52);
  assert_eq!(
    run_async(&server_b, &mut gone, &["AUTH", "idle$gone@acme", "pw"]).await,
    b"+OK\r\n"
  );
  let mut repw = session(53);
  assert_eq!(
    run_async(&server_b, &mut repw, &["AUTH", "idle$repw2@acme", "pw"]).await,
    b"+OK\r\n"
  );
  let mut gone_idle = park_idle(gone);
  let mut repw_idle = park_idle(repw);

  // One user is deleted and the other only changes its verifier, so a policy
  // comparison alone would let the second session resume with a revoked
  // password.
  assert_eq!(
    run_async(&server_a, &mut admin, &["ACL", "DELUSER", "idle$gone"]).await,
    b":1\r\n"
  );
  assert_eq!(
    run_async(
      &server_a,
      &mut admin,
      &["ACL", "SETUSER", "idle$repw2", "resetpass", ">new_pw"],
    )
    .await,
    b"+OK\r\n"
  );

  let cdc = server_b.cdc_handle();
  cdc.mark_resync();
  // A fresh login performs the only post-reconnect reload. Its snapshot
  // becomes the tenant baseline that every session parked earlier must clear.
  let mut fresh = session(54);
  assert_eq!(
    run_async(&server_b, &mut fresh, &["AUTH", "alice@acme", "secret"]).await,
    b"+OK\r\n"
  );
  assert!(
    cdc.acl_resync_tso(TenantId::new(7)).is_some(),
    "the first reload after a reconnect must record the tenant baseline"
  );

  for (idx, idle) in [&mut gone_idle, &mut repw_idle].into_iter().enumerate() {
    let mut tx = Vec::new();
    assert_eq!(
      server_b.try_inline_idle(idle, b"PING\r\n", &mut tx),
      InlineOutcome::Unpark,
      "parked session {idx} must leave the inline fast path"
    );
    assert!(tx.is_empty());
  }
  assert!(
    matches!(
      resume_verdict(&server_b, gone_idle).await,
      Err(BaseError::Auth)
    ),
    "a parked session of a deleted user must not resume"
  );
  assert!(
    matches!(
      resume_verdict(&server_b, repw_idle).await,
      Err(BaseError::Auth)
    ),
    "a parked session of a password-only change must not resume"
  );
}

#[hio::test]
async fn runtime_acl_reload_preserves_only_the_matching_valkey_user() {
  use anydb_base::{EngineKind, UserId};

  let cluster = cluster::new_cluster();
  let writer = cluster::attach(&cluster, Rc::new(snapshot::auth(&[])), "valkey");
  let mut admin = session(71);
  assert_eq!(
    run_async(&writer, &mut admin, &["AUTH", "alice@acme", "secret"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_async(
      &writer,
      &mut admin,
      &["ACL", "SETUSER", "service", "on", ">pw", "+@all", "~*"]
    )
    .await,
    b"+OK\r\n"
  );
  let record = writer.auth().get_user("acme", "service").unwrap().unwrap();
  let mut snap = snapshot::snapshot(&[]);
  let mut vk = snap.role_li[0].clone();
  vk.role_id = record.role_id;
  vk.name = record.name;
  vk.user_id = Some(UserId::new(200));
  let mut pg = vk.clone();
  pg.engine = EngineKind::Pg;
  pg.user_id = Some(UserId::new(100));
  snap.role_li.extend([pg, vk]);
  let auth = snapshot::auth_plane(8);
  auth.install_snapshot(snap).unwrap();
  let peer = cluster::attach(&cluster, Rc::new(auth), "valkey");
  peer.cdc_handle().mark_resync();
  let mut login = session(72);
  assert_eq!(
    run_async(&peer, &mut login, &["AUTH", "service@acme", "pw"]).await,
    b"+OK\r\n"
  );
  assert_eq!(login.identity.unwrap().user_id, Some(UserId::new(200)));
}
