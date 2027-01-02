//! Regression tests for `GV5_78`: `allow_forward_dest` always rejects hosted
//! self-loop domains even with `admin_bypass = false`, and unified send-gate checks.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  BIND_MODE_BOTH, BIND_MODE_RECV_ONLY, DkimKeyring, DomainCheckRecord, Error, MailDomainRecord,
  MailPlane, VERIFY_DEGRADED, VERIFY_PENDING, VERIFY_SUSPENDED, VERIFY_VERIFIED,
  is_domain_send_ready, is_send_gate_ready,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[test]
fn gv5_78_allow_forward_dest_rejects_hosted_self_loop_even_without_admin_bypass() {
  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())
      .expect("plane")
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]));
    let t1 = TenantId::new(81).expect("t1");
    let t2 = TenantId::new(82).expect("t2");

    let (dom1, _) = plane
      .create_domain(t1, "owned.example", 0, 1, 10)
      .await
      .expect("dom1");
    plane
      .verify_domain(t1, dom1.domain_id, 11)
      .await
      .expect("verify dom1");
    let (dom2, _) = plane
      .create_domain(t2, "other-hosted.example", 0, 1, 12)
      .await
      .expect("dom2");
    plane
      .verify_domain(t2, dom2.domain_id, 13)
      .await
      .expect("verify dom2");

    // Own hosted domain must be rejected even when admin_bypass = false.
    let err_own = plane
      .allow_forward_dest(t1, "user@owned.example", false, 20)
      .await
      .expect_err("own hosted domain must reject");
    assert!(matches!(
      err_own,
      Error::InvalidArgument("self-loop forward destination domain")
    ));

    // Another tenant's hosted domain must also be rejected when admin_bypass = false.
    let err_cross = plane
      .allow_forward_dest(t1, "user@other-hosted.example", false, 21)
      .await
      .expect_err("cross-tenant hosted domain must reject");
    assert!(matches!(
      err_cross,
      Error::InvalidArgument("self-loop forward destination domain")
    ));

    // External unhosted domain succeeds cleanly.
    let ok = plane
      .allow_forward_dest(t1, "user@external.example", false, 22)
      .await
      .expect("external dest succeeds");
    assert_eq!(ok.dest_norm, "user@external.example");
  }));
}

#[test]
fn gv5_78_unified_send_gate_and_domain_send_ready_helpers() {
  assert!(!is_send_gate_ready(None));
  let mut check = DomainCheckRecord {
    send_gate_ok: true,
    send_verify_state: VERIFY_VERIFIED,
    ..DomainCheckRecord::default()
  };
  assert!(is_send_gate_ready(Some(&check)));
  check.send_verify_state = VERIFY_DEGRADED;
  assert!(is_send_gate_ready(Some(&check)));
  check.send_verify_state = VERIFY_PENDING;
  assert!(!is_send_gate_ready(Some(&check)));
  check.send_verify_state = VERIFY_SUSPENDED;
  assert!(!is_send_gate_ready(Some(&check)));
  check.send_verify_state = VERIFY_VERIFIED;
  check.send_gate_ok = false;
  assert!(!is_send_gate_ready(Some(&check)));

  check.send_gate_ok = true;
  let mut dom = MailDomainRecord {
    user_send_enabled: true,
    bind_mode: BIND_MODE_BOTH,
    ..MailDomainRecord::default()
  };
  assert!(is_domain_send_ready(&dom, Some(&check)));
  dom.bind_mode = BIND_MODE_RECV_ONLY;
  assert!(!is_domain_send_ready(&dom, Some(&check)));
  dom.bind_mode = BIND_MODE_BOTH;
  dom.user_send_enabled = false;
  assert!(!is_domain_send_ready(&dom, Some(&check)));
}
