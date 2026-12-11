//! Cross-node Valkey RBAC roles, selectors, digest and revocation over CDC.

#![cfg(feature = "valkey")]

#[path = "valkey_stateless_ha/support.rs"]
mod support;

use core::time::Duration;

use anydb_kv_mock::MockCluster;
use hio::time::sleep;
use support::{
  Frame, TestResult, call_tcp, decode_one, dial, function_restore_payload, join2, send_tcp,
  spawn_node,
};

#[hio::test]
async fn cross_node_acl_role_digest_and_revocation() -> TestResult {
  // Keep the shared fixture surface linked for this focused suite.
  let _ = send_tcp;
  let _ = function_restore_payload(b"");
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 71, 0).await?;
  let node_b = spawn_node(&cluster, 72, 0).await?;
  let mut a = dial(node_a.addr).await?;
  let mut buf_a = Vec::new();
  let mut b = dial(node_b.addr).await?;
  let mut buf_b = Vec::new();

  assert_eq!(
    call_tcp(
      &mut a,
      &mut buf_a,
      &[
        b"ACL",
        b"SETROLE",
        b"reader",
        b"resetkeys",
        b"-@all",
        b"( ~app:* +@read )",
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut a,
      &mut buf_a,
      &[
        b"ACL",
        b"SETUSER",
        b"ha_reader",
        b"reset",
        b"on",
        b">pw",
        b"resetkeys",
        b"nocommands",
        b"role=reader",
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;

  let mut user = dial(node_b.addr).await?;
  let mut user_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"AUTH", b"ha_reader", b"pw"]).await?,
    b"+OK\r\n"
  );
  let allowed = call_tcp(&mut user, &mut user_buf, &[b"GET", b"app:1"]).await?;
  assert!(!String::from_utf8_lossy(&allowed).starts_with("-NOPERM"));
  let denied = call_tcp(&mut user, &mut user_buf, &[b"SET", b"app:1", b"v"]).await?;
  assert!(String::from_utf8_lossy(&denied).starts_with("-NOPERM"));

  let (digest_a, digest_b) = join2(
    call_tcp(&mut a, &mut buf_a, &[b"ACL", b"DIGEST"]),
    call_tcp(&mut b, &mut buf_b, &[b"ACL", b"DIGEST"]),
  )
  .await;
  let (digest_a, digest_b) = (digest_a?, digest_b?);
  let Frame::Bulk(Some(digest_a)) = decode_one(&digest_a) else {
    panic!("ACL DIGEST must return a digest");
  };
  let Frame::Bulk(Some(digest_b)) = decode_one(&digest_b) else {
    panic!("ACL DIGEST must return a digest");
  };
  assert_eq!(digest_a, digest_b);

  let role = call_tcp(&mut b, &mut buf_b, &[b"ACL", b"GETROLE", b"reader"]).await?;
  assert!(String::from_utf8_lossy(&role).contains("ha_reader"));

  let log = call_tcp(&mut b, &mut buf_b, &[b"ACL", b"LOG"]).await?;
  assert!(String::from_utf8_lossy(&log).contains("command"));

  assert_eq!(
    decode_one(&call_tcp(&mut a, &mut buf_a, &[b"ACL", b"DELUSER", b"ha_reader"]).await?),
    Frame::Integer(1)
  );
  sleep(Duration::from_millis(50)).await;
  let mut rejected = dial(node_b.addr).await?;
  let mut rejected_buf = Vec::new();
  let auth_rej = call_tcp(
    &mut rejected,
    &mut rejected_buf,
    &[b"AUTH", b"ha_reader", b"pw"],
  )
  .await?;
  assert!(String::from_utf8_lossy(&auth_rej).starts_with("-WRONGPASS"));
  Ok(())
}
