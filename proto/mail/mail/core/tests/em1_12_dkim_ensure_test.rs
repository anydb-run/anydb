//! Idempotent DKIM slot provisioning and public TXT derivation tests (`EM1_12`).

use core::{
  error::Error,
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  DKIM_ACTIVE, DKIM_WARMUP, DkimKeyring, Error as CoreErr, MailPlane, dkim_ed25519_public_txt,
  dkim_rsa_public_txt, generate_ed25519_secret, generate_rsa_secret,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

type TestResult = Result<(), Box<dyn Error>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  loop {
    match Pin::as_mut(&mut fut).poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => spin_loop(),
    }
  }
}

#[test]
fn em1_12_dkim_ensure_public_slots_is_idempotent_and_handles_warmup() -> TestResult {
  block_on(Box::pin(async {
    let keyring = DkimKeyring::with_key(1, [0x42_u8; 32]);
    let plane =
      MailPlane::new(MemKvStore::new(), MemObjStore::new())?.with_dkim_keyring(keyring.clone());
    let tid = TenantId::new(1).ok_or("valid tenant id")?;
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await?;
    let (dom, _) = plane
      .create_domain(tid, "AnyDB.Run.", 1, pool.pool_id, 100)
      .await?;

    // 1. First call creates & activates slot 0 (s1) with valid RSA DKIM TXT.
    let first = plane
      .dkim_ensure_public_slots(tid, dom.domain_id, &dom.domain_norm, false, 1_000)
      .await?;
    assert!(first.created);
    assert_eq!(first.slots.len(), 1);
    let s1 = &first.slots[0];
    assert_eq!(s1.slot, 0);
    assert_eq!(s1.selector, "s1");
    assert_eq!(s1.state, DKIM_ACTIVE);
    assert_eq!(s1.generation, 1);
    assert_eq!(s1.host, "s1._domainkey.anydb.run");
    assert!(s1.txt.starts_with("v=DKIM1; k=rsa; p="));
    assert!(s1.txt.len() > 64);

    // 2. Second call is strictly idempotent: created = false, same generation & TXT.
    let second = plane
      .dkim_ensure_public_slots(tid, dom.domain_id, &dom.domain_norm, true, 2_000)
      .await?;
    assert!(!second.created);
    assert_eq!(second.slots, first.slots);
    let slot0_db = plane
      .get_dkim_key(tid, dom.domain_id, 0)
      .await?
      .ok_or("slot 0 persisted")?;
    assert_eq!(slot0_db.state, DKIM_ACTIVE);
    assert_eq!(slot0_db.generation, 1);

    // 3. Begin warmup on slot 1 (s2): include_warmup toggles visibility cleanly.
    let warmup = plane.dkim_begin_rotation(tid, dom.domain_id, 3_000).await?;
    assert_eq!(warmup.slot, 1);
    assert_eq!(warmup.state, DKIM_WARMUP);
    assert_eq!(warmup.generation, 2);

    let active_only = plane
      .dkim_ensure_public_slots(tid, dom.domain_id, &dom.domain_norm, false, 4_000)
      .await?;
    assert!(!active_only.created);
    assert_eq!(active_only.slots.len(), 1);
    assert_eq!(active_only.slots[0], first.slots[0]);

    let with_warmup = plane
      .dkim_ensure_public_slots(tid, dom.domain_id, &dom.domain_norm, true, 5_000)
      .await?;
    assert!(!with_warmup.created);
    assert_eq!(with_warmup.slots.len(), 2);
    assert_eq!(with_warmup.slots[0], first.slots[0]);
    let s2 = &with_warmup.slots[1];
    assert_eq!(s2.slot, 1);
    assert_eq!(s2.selector, "s2");
    assert_eq!(s2.state, DKIM_WARMUP);
    assert_eq!(s2.generation, 2);
    assert_eq!(s2.host, "s2._domainkey.anydb.run");
    assert!(s2.txt.starts_with("v=DKIM1; k=rsa; p="));
    assert_ne!(s2.txt, s1.txt);

    // 4. Missing keyring fails explicitly with Error::Crypto.
    let no_ring = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
    assert!(matches!(
      no_ring
        .dkim_ensure_public_slots(tid, dom.domain_id, &dom.domain_norm, false, 6_000)
        .await,
      Err(CoreErr::Crypto)
    ));

    // 5. Public TXT helpers derive valid RSA and Ed25519 records and reject bad lengths.
    let (rsa_pq, _) = generate_rsa_secret(&keyring, tid.get(), 0, 1, b"test-rsa")?;
    let rsa_txt = dkim_rsa_public_txt(&rsa_pq)?;
    assert!(rsa_txt.starts_with("v=DKIM1; k=rsa; p="));
    assert!(matches!(
      dkim_rsa_public_txt(&[0u8; 8]),
      Err(CoreErr::Crypto)
    ));

    let (ed_seed, _) = generate_ed25519_secret(&keyring, tid.get(), 0, 1, b"test-ed")?;
    let ed_txt = dkim_ed25519_public_txt(&ed_seed)?;
    assert!(ed_txt.starts_with("v=DKIM1; k=ed25519; p="));
    assert!(matches!(
      dkim_ed25519_public_txt(&[0u8; 8]),
      Err(CoreErr::Crypto)
    ));
    Ok(())
  }))
}
