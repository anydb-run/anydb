//! PF2_03 RFC 9228 / RFC 5321 address normalization and case/+tag route-cycle tests.

use core::{
  error::Error as StdError,
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  ACTION_FORWARD, DkimKeyring, Error, MailPlane, ROUTE_EXACT, ROUTE_PLUS_PREFIX, RouteRuleReq,
  normalize_suppression_rcpt,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

type TestResult = Result<(), Box<dyn StdError>>;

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

fn new_plane() -> Result<MailPlane<MemKvStore, MemObjStore>, Box<dyn StdError>> {
  Ok(
    MailPlane::new(MemKvStore::new(), MemObjStore::new())?
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x55_u8; 32])),
  )
}

async fn setup_verified_domain(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tenant_id: TenantId,
  name: &str,
  now_ms: u64,
) -> Result<u64, Box<dyn StdError>> {
  let (dom, _) = plane.create_domain(tenant_id, name, 0, 1, now_ms).await?;
  plane
    .verify_domain(tenant_id, dom.domain_id, now_ms + 1)
    .await?;
  Ok(dom.domain_id)
}

#[test]
fn suppression_address_normalization_folds_case_plus_tag_and_bounds_local_part() -> TestResult {
  assert_eq!(
    normalize_suppression_rcpt(" <Alice+news@EXAMPLE.COM.> ")?,
    "alice@example.com"
  );
  assert_eq!(
    normalize_suppression_rcpt("bob+tag1+tag2@sub.example.org")?,
    "bob@sub.example.org"
  );
  assert!(normalize_suppression_rcpt("missing-at-sign").is_err());
  assert!(normalize_suppression_rcpt("+tag@example.com").is_err());
  let over_64 = format!("{}@example.com", "a".repeat(65));
  assert!(normalize_suppression_rcpt(&over_64).is_err());
  Ok(())
}

#[test]
fn route_cycle_detection_handles_mixed_case_and_plus_tag_equivalence() -> TestResult {
  block_on(Box::pin(async {
    let plane = new_plane()?;
    let t1 = TenantId::new(91).ok_or("non-zero tenant id")?;
    let t2 = TenantId::new(92).ok_or("non-zero tenant id")?;

    plane
      .allow_forward_dest(t1, "alice+tag@ALPHA.EXAMPLE", false, 21)
      .await?;
    plane
      .allow_forward_dest(t1, "bob@BETA.EXAMPLE", false, 22)
      .await?;
    plane
      .allow_forward_dest(t2, "ALICE+loop@alpha.example", false, 23)
      .await?;

    let dom_a = setup_verified_domain(&plane, t1, "alpha.example", 10).await?;
    let dom_b = setup_verified_domain(&plane, t2, "beta.example", 20).await?;

    // Mixed-case and +tag self-loop on `ROUTE_PLUS_PREFIX` must fail.
    let self_loop = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t1,
        domain_id: dom_a,
        priority: 1,
        match_kind: ROUTE_PLUS_PREFIX,
        match_pattern: "Alice",
        action: ACTION_FORWARD,
        action_target: "alice+tag@ALPHA.EXAMPLE",
        stop_on_match: true,
      })
      .await;
    assert!(matches!(self_loop, Err(Error::LoopDepthExceeded)));

    // Two-domain mixed-case +tag cycle (`alice@alpha` -> `bob@beta` -> `ALICE+loop@alpha`).
    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t1,
        domain_id: dom_a,
        priority: 2,
        match_kind: ROUTE_PLUS_PREFIX,
        match_pattern: "alice",
        action: ACTION_FORWARD,
        action_target: "bob@BETA.EXAMPLE",
        stop_on_match: true,
      })
      .await?;

    let close_cycle = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t2,
        domain_id: dom_b,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "Bob",
        action: ACTION_FORWARD,
        action_target: "ALICE+loop@alpha.example",
        stop_on_match: true,
      })
      .await;
    assert!(matches!(close_cycle, Err(Error::LoopDepthExceeded)));
    Ok(())
  }))
}
