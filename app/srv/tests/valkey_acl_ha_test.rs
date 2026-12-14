//! Cross-node Valkey RBAC roles, selectors, digest and revocation over CDC.

#![cfg(feature = "valkey")]

#[path = "valkey_stateless_ha/support.rs"]
mod support;

use core::time::Duration;

use anydb_kv_mock::MockCluster;
use hio::{tcp::TcpStream, time::sleep};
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

/// Waits until one connection is closed by the server.
async fn wait_closed(stream: &mut TcpStream, buf: &mut Vec<u8>) -> bool {
  for _ in 0..200 {
    if call_tcp(stream, buf, &[b"PING"]).await.is_err() {
      return true;
    }
    sleep(Duration::from_millis(10)).await;
  }
  false
}

#[hio::test]
async fn runtime_user_lifecycle_reaches_every_peer() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 81, 0).await?;
  let node_b = spawn_node(&cluster, 82, 0).await?;
  let mut admin = dial(node_a.addr).await?;
  let mut admin_buf = Vec::new();
  let mut peer = dial(node_b.addr).await?;
  let mut peer_buf = Vec::new();

  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[
        b"ACL", b"SETUSER", b"rt", b"reset", b"on", b">pw", b"~*", b"+@all"
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;
  assert_eq!(
    call_tcp(&mut peer, &mut peer_buf, &[b"AUTH", b"rt", b"pw"]).await?,
    b"+OK\r\n"
  );

  // A peer must observe an `off`/`on` toggle and a `resetpass` change.
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[b"ACL", b"SETUSER", b"rt", b"off"]
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;
  let mut off = dial(node_b.addr).await?;
  let mut off_buf = Vec::new();
  assert!(
    String::from_utf8_lossy(&call_tcp(&mut off, &mut off_buf, &[b"AUTH", b"rt", b"pw"]).await?)
      .starts_with("-WRONGPASS")
  );

  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[b"ACL", b"SETUSER", b"rt", b"on"]
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;
  let mut on = dial(node_b.addr).await?;
  let mut on_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut on, &mut on_buf, &[b"AUTH", b"rt", b"pw"]).await?,
    b"+OK\r\n"
  );

  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[b"ACL", b"SETUSER", b"rt", b"resetpass", b">new"],
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;
  let mut old = dial(node_b.addr).await?;
  let mut old_buf = Vec::new();
  assert!(
    String::from_utf8_lossy(&call_tcp(&mut old, &mut old_buf, &[b"AUTH", b"rt", b"pw"]).await?)
      .starts_with("-WRONGPASS")
  );
  let mut fresh = dial(node_b.addr).await?;
  let mut fresh_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut fresh, &mut fresh_buf, &[b"AUTH", b"rt", b"new"]).await?,
    b"+OK\r\n"
  );

  assert_eq!(
    decode_one(&call_tcp(&mut admin, &mut admin_buf, &[b"ACL", b"DELUSER", b"rt"]).await?),
    Frame::Integer(1)
  );
  sleep(Duration::from_millis(50)).await;
  let mut gone = dial(node_b.addr).await?;
  let mut gone_buf = Vec::new();
  assert!(
    String::from_utf8_lossy(&call_tcp(&mut gone, &mut gone_buf, &[b"AUTH", b"rt", b"new"]).await?)
      .starts_with("-WRONGPASS")
  );
  // The authenticated peer connection was revoked with the deleted user, so a
  // fresh default connection performs the final state checks.
  let mut verifier = dial(node_b.addr).await?;
  let mut verifier_buf = Vec::new();
  let user = call_tcp(
    &mut verifier,
    &mut verifier_buf,
    &[b"ACL", b"GETUSER", b"rt"],
  )
  .await?;
  assert_eq!(decode_one(&user), Frame::Bulk(None));
  let roles = call_tcp(&mut verifier, &mut verifier_buf, &[b"ACL", b"ROLES"]).await?;
  assert!(!String::from_utf8_lossy(&roles).contains("rt"));
  Ok(())
}

#[hio::test]
async fn self_acl_setuser_keeps_the_administrator_connected() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 83, 0).await?;
  let mut admin = dial(node_a.addr).await?;
  let mut buf = Vec::new();
  // The deployment default user is installed implicitly, so it can rewrite
  // its own ACL document without an explicit AUTH.
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut buf,
      &[
        b"ACL", b"SETUSER", b"default", b"reset", b"on", b"+@all", b"~*"
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  // The CDC row of this very commit must not disconnect the writer.
  sleep(Duration::from_millis(200)).await;
  assert_eq!(
    call_tcp(&mut admin, &mut buf, &[b"PING"]).await?,
    b"+PONG\r\n"
  );
  Ok(())
}

#[hio::test]
async fn parked_sessions_revalidate_acl_before_inline_ping() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 84, 0).await?;
  let node_b = spawn_node(&cluster, 85, 0).await?;
  let mut admin = dial(node_a.addr).await?;
  let mut admin_buf = Vec::new();
  for name in [
    b"idler_del".as_slice(),
    b"idler_down".as_slice(),
    b"idler_repw".as_slice(),
  ] {
    let mut arg_li = vec![b"ACL".as_slice(), b"SETUSER".as_slice(), name];
    arg_li.extend_from_slice(&[
      b"reset".as_slice(),
      b"on".as_slice(),
      b">pw".as_slice(),
      b"~*".as_slice(),
      b"+@all".as_slice(),
    ]);
    assert_eq!(
      call_tcp(&mut admin, &mut admin_buf, &arg_li).await?,
      b"+OK\r\n"
    );
  }
  sleep(Duration::from_millis(50)).await;

  let mut del = dial(node_b.addr).await?;
  let mut del_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut del, &mut del_buf, &[b"AUTH", b"idler_del", b"pw"]).await?,
    b"+OK\r\n"
  );
  let mut down = dial(node_b.addr).await?;
  let mut down_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut down, &mut down_buf, &[b"AUTH", b"idler_down", b"pw"]).await?,
    b"+OK\r\n"
  );
  let mut repw = dial(node_b.addr).await?;
  let mut repw_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut repw, &mut repw_buf, &[b"AUTH", b"idler_repw", b"pw"]).await?,
    b"+OK\r\n"
  );

  // The peer parks an idle socket after its configured delay.
  sleep(Duration::from_millis(5_300)).await;
  assert_eq!(
    decode_one(
      &call_tcp(
        &mut admin,
        &mut admin_buf,
        &[b"ACL", b"DELUSER", b"idler_del"]
      )
      .await?
    ),
    Frame::Integer(1)
  );
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[b"ACL", b"SETUSER", b"idler_down", b"-@all"],
    )
    .await?,
    b"+OK\r\n"
  );
  // A credential-only rewrite keeps every command rule but revokes the parked
  // login, so the socket must reconnect instead of resuming.
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[b"ACL", b"SETUSER", b"idler_repw", b"resetpass", b">new_pw"],
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(100)).await;
  assert!(
    wait_closed(&mut del, &mut del_buf).await,
    "a deleted user must not resume"
  );
  assert!(
    wait_closed(&mut down, &mut down_buf).await,
    "a downgraded user must not resume"
  );
  assert!(
    wait_closed(&mut repw, &mut repw_buf).await,
    "a re-passworded user must not resume with the old verifier"
  );
  Ok(())
}

#[hio::test]
async fn role_change_cascades_to_peer_sessions() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 86, 0).await?;
  let node_b = spawn_node(&cluster, 87, 0).await?;
  let mut admin = dial(node_a.addr).await?;
  let mut admin_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[
        b"ACL",
        b"SETROLE",
        b"cascade",
        b"resetkeys",
        b"-@all",
        b"(~app:* +@read)"
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"cascade_user",
        b"reset",
        b"on",
        b">pw",
        b"resetkeys",
        b"nocommands",
        b"role=cascade",
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;

  let mut user = dial(node_b.addr).await?;
  let mut user_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut user, &mut user_buf, &[b"AUTH", b"cascade_user", b"pw"]).await?,
    b"+OK\r\n"
  );
  assert!(
    !String::from_utf8_lossy(&call_tcp(&mut user, &mut user_buf, &[b"GET", b"app:1"]).await?)
      .starts_with("-NOPERM")
  );

  // A role edit revokes the merged selectors of every online member.
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[
        b"ACL",
        b"SETROLE",
        b"cascade",
        b"clearselectors",
        b"resetkeys",
        b"-@all",
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(100)).await;
  assert!(wait_closed(&mut user, &mut user_buf).await);
  let mut again = dial(node_b.addr).await?;
  let mut again_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut again,
      &mut again_buf,
      &[b"AUTH", b"cascade_user", b"pw"]
    )
    .await?,
    b"+OK\r\n"
  );
  assert!(
    String::from_utf8_lossy(&call_tcp(&mut again, &mut again_buf, &[b"GET", b"app:1"]).await?)
      .starts_with("-NOPERM")
  );
  Ok(())
}

#[hio::test]
async fn concurrent_delrole_and_setuser_never_leave_a_dangling_reference() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 88, 0).await?;
  let node_b = spawn_node(&cluster, 89, 0).await?;
  let mut a = dial(node_a.addr).await?;
  let mut a_buf = Vec::new();
  let mut b = dial(node_b.addr).await?;
  let mut b_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut a,
      &mut a_buf,
      &[b"ACL", b"SETROLE", b"race", b"-@all", b"+get"]
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;

  let (set_res, del_res) = join2(
    call_tcp(
      &mut a,
      &mut a_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"race_user",
        b"reset",
        b"on",
        b">pw",
        b"resetkeys",
        b"nocommands",
        b"role=race",
      ],
    ),
    call_tcp(&mut b, &mut b_buf, &[b"ACL", b"DELROLE", b"race"]),
  )
  .await;
  let set_ok = set_res? == b"+OK\r\n";
  let del_ok = matches!(decode_one(&del_res?), Frame::Integer(1));
  assert!(
    !(set_ok && del_ok),
    "the role cannot be both assigned and deleted"
  );
  sleep(Duration::from_millis(50)).await;

  let role = call_tcp(&mut a, &mut a_buf, &[b"ACL", b"GETROLE", b"race"]).await?;
  if matches!(decode_one(&role), Frame::Bulk(None)) {
    let user = call_tcp(&mut a, &mut a_buf, &[b"ACL", b"GETUSER", b"race_user"]).await?;
    if !matches!(decode_one(&user), Frame::Bulk(None)) {
      assert!(
        !String::from_utf8_lossy(&user).contains("race"),
        "a user must never reference a deleted role"
      );
    }
  }
  Ok(())
}

#[hio::test]
async fn concurrent_deluser_and_setuser_leave_one_consistent_state() -> TestResult {
  let cluster = MockCluster::new();
  let node_a = spawn_node(&cluster, 90, 0).await?;
  let node_b = spawn_node(&cluster, 91, 0).await?;
  let mut a = dial(node_a.addr).await?;
  let mut a_buf = Vec::new();
  let mut b = dial(node_b.addr).await?;
  let mut b_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut a,
      &mut a_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"race_user",
        b"reset",
        b"on",
        b">pw",
        b"~*",
        b"+@all"
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(50)).await;

  // Both writers serialize on the tenant ACL guard, so the batch delete and
  // the clause merge cannot interleave inside one document set.
  let (del_res, set_res) = join2(
    call_tcp(&mut a, &mut a_buf, &[b"ACL", b"DELUSER", b"race_user"]),
    call_tcp(
      &mut b,
      &mut b_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"race_user",
        b"reset",
        b"on",
        b">pw2",
        b"~*",
        b"+@all",
      ],
    ),
  )
  .await;
  assert_eq!(set_res?, b"+OK\r\n");
  assert_eq!(
    decode_one(&del_res?),
    Frame::Integer(1),
    "the pre-created user must be removed by the batch delete"
  );
  sleep(Duration::from_millis(100)).await;

  // A fresh peer reads the ACL document and the authoritative role row from
  // storage, so a split between the two tables surfaces here.
  let node_c = spawn_node(&cluster, 92, 0).await?;
  let mut view = dial(node_c.addr).await?;
  let mut view_buf = Vec::new();
  let user = call_tcp(
    &mut view,
    &mut view_buf,
    &[b"ACL", b"GETUSER", b"race_user"],
  )
  .await?;
  let present = !matches!(decode_one(&user), Frame::Bulk(None));
  let mut login = dial(node_c.addr).await?;
  let mut login_buf = Vec::new();
  let accepted =
    call_tcp(&mut login, &mut login_buf, &[b"AUTH", b"race_user", b"pw2"]).await? == b"+OK\r\n";
  assert_eq!(
    present, accepted,
    "the ACL document and the role row must describe the same final state"
  );
  Ok(())
}
