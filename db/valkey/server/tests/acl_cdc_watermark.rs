//! ACL CDC notifications only disconnect sessions with a stale ACL snapshot.

#[path = "support/peer.rs"]
mod peer;
mod support;

use core::time::Duration;
use std::net::SocketAddr;

use anydb_base::{EngineKind, TenantId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_tenant::{AclDocKind, acl_doc_key};
use anydb_valkey_proto::RespFrame;
use hio::{net::current_net_core, tcp::TcpStream, time::sleep};
use peer::{call_tcp, decode_one, spawn_peer_node};
use support::shared::SharedMockValkey;

const USER_NAME: &str = "wm$user";
const USER_PASSWORD: &str = "pw";

fn acl_change(commit_ts: Tso) -> CdcChange {
  CdcChange {
    op: ChangeOp::Put,
    key: acl_doc_key(
      TenantId::new(1),
      EngineKind::Valkey,
      AclDocKind::User.as_u8(),
      USER_NAME,
    ),
    value: Some(Vec::new()),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts,
    origin: CdcOrigin::Local,
  }
}

async fn dial(addr: SocketAddr) -> TcpStream {
  TcpStream::connect(current_net_core(), addr)
    .await
    .expect("dial peer")
}

#[hio::test]
async fn stale_acl_cdc_row_spares_a_newer_session() {
  let shared = SharedMockValkey::new();
  let (addr, stop, cdc) = spawn_peer_node(&shared, 1);
  let mut admin = dial(addr).await;
  let mut admin_buf = Vec::new();
  let created = call_tcp(
    &mut admin,
    &mut admin_buf,
    &[
      b"ACL",
      b"SETUSER",
      USER_NAME.as_bytes(),
      b"reset",
      b"on",
      b">pw",
      b"~k:*",
      b"+@all",
    ],
  )
  .await
  .expect("acl setuser");
  assert_eq!(decode_one(&created), RespFrame::Simple(b"OK"));

  // The login scan happens after the ACL commit, so this session already
  // carries the committed document.
  let mut user = dial(addr).await;
  let mut user_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut user,
      &mut user_buf,
      &[b"AUTH", USER_NAME.as_bytes(), USER_PASSWORD.as_bytes()],
    )
    .await
    .expect("auth user"),
    b"+OK\r\n"
  );

  // A delayed notification for an older commit must not tear this session
  // down; only commits newer than the scan watermark may.
  assert_eq!(
    cdc
      .apply_cdc_change(&acl_change(Tso::new(1)))
      .expect("stale change"),
    1
  );
  let after_stale = call_tcp(&mut user, &mut user_buf, &[b"SET", b"k:1", b"v"])
    .await
    .expect("set after stale change");
  assert_eq!(decode_one(&after_stale), RespFrame::Simple(b"OK"));

  // A commit past the watermark invalidates the cached policy, so the next
  // command on the stale session must be refused at the transport boundary.
  assert_eq!(
    cdc
      .apply_cdc_change(&acl_change(Tso::new(u64::MAX)))
      .expect("newer change"),
    1
  );
  let mut closed = false;
  for _ in 0..100 {
    if call_tcp(&mut user, &mut user_buf, &[b"PING"])
      .await
      .is_err()
    {
      closed = true;
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert!(
    closed,
    "a newer ACL commit must disconnect the stale session"
  );
  stop.trigger();
}
