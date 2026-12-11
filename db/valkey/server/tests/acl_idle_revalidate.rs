//! Parked sessions must reject credential-only ACL writes and feed reconnects.

mod support;

use core::net::{Ipv4Addr, SocketAddr};
use std::rc::Rc;

use anydb_base::Error as BaseError;
use anydb_engine_spi::{IdleTls, InlineOutcome, ProtocolServerSpi, RawConn, ResumedConn};
use anydb_net::{ListenerCfg, NetListener};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeyIdle, ValkeySession};
use hio::{net::current_net_core, tcp::TcpStream};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::{
  shared::SharedMockValkey,
  snapshot::{self, MockServer},
};

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0)
}

fn park_idle(session: ValkeySession) -> ValkeyIdle {
  let policy = Rc::new(session.policy.clone());
  ValkeyIdle::new(session, policy, None, true)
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
  let shared = SharedMockValkey::new();
  // The two listeners share the control plane but not their in-memory ACL
  // tables; the second one has no CDC consumer, exactly like a disconnected
  // feed.
  let server_a = shared.attach(Rc::new(snapshot::auth(&[])), "valkey");
  let server_b = shared.attach(Rc::new(snapshot::auth(&[])), "valkey");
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
