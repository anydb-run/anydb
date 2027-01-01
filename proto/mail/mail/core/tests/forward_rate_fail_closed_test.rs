//! Fail-closed tests for `put_forward_rate_in_txn` (`normalize_forward_rate_key` propagation).

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{Error, MailPlane};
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
fn put_forward_rate_in_txn_rejects_empty_rate_key_base_local() {
  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tid = TenantId::new(77).expect("tid");

    // `+tag@example.com` passes `normalize_forward_dest`, yet yields an empty base local
    // in `normalize_forward_rate_key`; persistence must fail closed and roll back atomically.
    let err = plane
      .allow_forward_dest(tid, "+tag@example.com", false, 1_000)
      .await
      .expect_err("empty rate-key base local must fail closed");
    assert!(matches!(
      err,
      Error::InvalidArgument("forward destination local part")
    ));
    assert!(
      !plane
        .is_forward_dest_allowed(tid, "+tag@example.com")
        .await
        .expect("allowed check")
    );
    assert!(
      plane
        .get_forward_dest(tid, "+tag@example.com")
        .await
        .expect("get")
        .is_none()
    );
  }));
}
