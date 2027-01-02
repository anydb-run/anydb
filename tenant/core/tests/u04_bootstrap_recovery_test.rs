//! U04 root bootstrap identity, self-routing S3 access key echo, idempotent
//! replay rejection, and emergency root credential reset at the tenant layer.

use core::{
  error::Error as StdError,
  future::{Future, poll_fn},
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{
  ACCESS_KEY_LEN, AccessKeyId, BootstrapRootOutcome, Error, ROOT_CREDENTIAL_ENGINES, TenantPlane,
  format_s3_access_key,
};

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

/// Polls two futures in alternating steps inside one single-threaded task.
async fn join2<A, B, F1, F2>(f1: F1, f2: F2) -> (A, B)
where
  F1: Future<Output = A>,
  F2: Future<Output = B>,
{
  let mut f1 = pin!(f1);
  let mut f2 = pin!(f2);
  let mut r1: Option<A> = None;
  let mut r2: Option<B> = None;
  poll_fn(|cx| {
    if r1.is_none()
      && let Poll::Ready(v) = f1.as_mut().poll(cx)
    {
      r1 = Some(v);
    }
    if r2.is_none()
      && let Poll::Ready(v) = f2.as_mut().poll(cx)
    {
      r2 = Some(v);
    }
    if r1.is_some() && r2.is_some() {
      return match (r1.take(), r2.take()) {
        (Some(a), Some(b)) => Poll::Ready((a, b)),
        _ => Poll::Pending,
      };
    }
    Poll::Pending
  })
  .await
}

fn hex_nibble(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    _ => None,
  }
}

fn decode_hex_upper(raw: &str) -> Result<Vec<u8>, Box<dyn StdError>> {
  let (pairs, rem) = raw.as_bytes().as_chunks::<2>();
  if !rem.is_empty() {
    return Err("odd hex length".into());
  }
  let mut out = Vec::with_capacity(pairs.len());
  for &[hi_byte, lo_byte] in pairs {
    let hi = hex_nibble(hi_byte).ok_or("invalid hex digit")?;
    let lo = hex_nibble(lo_byte).ok_or("invalid hex digit")?;
    out.push((hi << 4) | lo);
  }
  Ok(out)
}

fn assert_self_routing_s3_key(
  access_key: &str,
  expected_cred_id: u64,
) -> Result<(), Box<dyn StdError>> {
  let hex = access_key
    .strip_prefix("AK2")
    .ok_or("S3 access key must carry the AK2 prefix")?;
  if hex.len() != ACCESS_KEY_LEN * 2 {
    return Err("S3 access key must be 48 uppercase hex digits".into());
  }
  if !hex
    .bytes()
    .all(|byte| byte.is_ascii_digit() || (b'A'..=b'F').contains(&byte))
  {
    return Err("S3 access key hex digits must be uppercase".into());
  }
  let raw = decode_hex_upper(hex)?;
  let parsed = AccessKeyId::from_raw(&raw).ok_or("S3 access key domain tag mismatch")?;
  assert_eq!(parsed.tenant_id(), Some(TenantId::ROOT));
  assert_eq!(parsed.credential_id(), expected_cred_id);
  assert_eq!(AccessKeyId::parse_ak2(access_key), Some(parsed));
  Ok(())
}

#[test]
fn bootstrap_issues_root_identity_and_self_routing_s3_access_key() -> Result<(), Box<dyn StdError>>
{
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new())?;
    assert!(!plane.is_bootstrap_completed().await?);
    assert!(matches!(
      plane
        .reset_root_credential(EngineId::PG, 1, b"pre-bootstrap")
        .await,
      Err(Error::NotFound)
    ));

    let outcome: BootstrapRootOutcome = plane
      .bootstrap_root_with_credentials("root", 1, b"init-secret", EngineMask::ALL)
      .await?;
    assert_eq!(outcome.tenant.tenant_id, TenantId::ROOT.get());
    assert_eq!(outcome.tenant.parent_id, TenantId::ROOT.get());
    assert_eq!(outcome.tenant.ancestor_li, vec![TenantId::ROOT.get()]);
    assert_eq!(outcome.tenant.name, "root");
    assert_eq!(outcome.tenant.route_slug.as_deref(), Some("root"));
    assert_eq!(outcome.tenant.engine_mask, EngineMask::ALL.raw());
    assert_eq!(outcome.tenant.epoch, 1);
    assert!(!outcome.tenant.suspended);
    assert!(plane.is_bootstrap_completed().await?);
    assert_eq!(
      plane.resolve_route_slug("root").await?,
      Some(TenantId::ROOT)
    );

    let root = plane
      .get_principal(TenantId::ROOT, 1)
      .await?
      .ok_or("missing root principal")?;
    assert_eq!(root.name, "root");
    assert_eq!(root.cap_mask, u64::MAX);
    assert!(root.enabled);
    let grant = plane
      .get_grant(TenantId::ROOT, None, 1)
      .await?
      .ok_or("missing root tenant-admin grant")?;
    assert_eq!(grant.grant_id, 1);
    assert_eq!(grant.resource_id, None);
    assert_eq!(grant.principal_id, 1);
    assert_eq!(grant.cap_mask, u64::MAX);

    assert_eq!(outcome.credentials.len(), ROOT_CREDENTIAL_ENGINES.len());
    for (expected_engine, cred) in ROOT_CREDENTIAL_ENGINES.iter().zip(&outcome.credentials) {
      assert_eq!(cred.engine_id, *expected_engine);
      assert_eq!(cred.kind, 1);
      assert_eq!(cred.secret, b"init-secret");
      if cred.engine_id == EngineId::S3 {
        let seq = u32::try_from(cred.credential_id).map_err(|_| "credential id exceeds u32")?;
        assert_eq!(cred.access_key, format_s3_access_key(TenantId::ROOT, seq));
        assert_self_routing_s3_key(&cred.access_key, cred.credential_id)?;
        let resolved = plane
          .credential_by_key(TenantId::ROOT, EngineId::S3, &cred.access_key)
          .await?
          .ok_or("bootstrapped S3 access key is not addressable")?;
        assert_eq!(resolved.credential_id, cred.credential_id);
        assert_eq!(resolved.principal_id, 1);
        assert_eq!(resolved.engine_id, EngineId::S3.get());
        assert_eq!(resolved.kind, 1);
        assert_eq!(resolved.secret, b"init-secret");
        assert!(resolved.enabled);
      } else {
        assert_eq!(cred.access_key, "root");
        let resolved = plane
          .credential_by_key(TenantId::ROOT, cred.engine_id, "root")
          .await?
          .ok_or("bootstrapped engine credential is not addressable")?;
        assert_eq!(resolved.credential_id, cred.credential_id);
        assert_eq!(resolved.secret, b"init-secret");
      }
    }
    assert!(plane.children_of(TenantId::ROOT).await?.is_empty());
    Ok::<(), Box<dyn StdError>>(())
  }))
}

#[test]
fn bootstrap_pg_verifier_only_overrides_pg_credential_secret() -> Result<(), Box<dyn StdError>> {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new())?;
    let pg_verifier = b"SCRAM-SHA-256$4096:c2FsdA==$c3RvcmVk:c2ln";
    let outcome = plane
      .bootstrap_root_with_pg_verifier("root", 1, b"init-secret", pg_verifier, EngineMask::ALL)
      .await?;

    let pg = outcome
      .credentials
      .iter()
      .find(|cred| cred.engine_id == EngineId::PG)
      .ok_or("bootstrap did not issue a PG credential")?;
    assert_eq!(pg.secret.as_slice(), pg_verifier.as_slice());
    let pg_row = plane
      .credential_by_key(TenantId::ROOT, EngineId::PG, "root")
      .await?
      .ok_or("missing PG root credential")?;
    assert_eq!(pg_row.secret.as_slice(), pg_verifier.as_slice());

    for cred in &outcome.credentials {
      if cred.engine_id == EngineId::PG {
        continue;
      }
      assert_eq!(cred.secret, b"init-secret");
    }
    Ok::<(), Box<dyn StdError>>(())
  }))
}

#[test]
fn bootstrap_replay_rejects_and_reset_preserves_issued_credentials() -> Result<(), Box<dyn StdError>>
{
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new())?;
    let outcome = plane
      .bootstrap_root_with_credentials("root", 1, b"pw-one", EngineMask::ALL)
      .await?;
    let s3_key = outcome
      .credentials
      .iter()
      .find(|cred| cred.engine_id == EngineId::S3)
      .ok_or("bootstrap did not issue an S3 credential")?
      .access_key
      .clone();

    assert!(matches!(
      plane
        .bootstrap_root_with_credentials("root", 1, b"pw-two", EngineMask::ALL)
        .await,
      Err(Error::Conflict)
    ));
    let idempotent = plane.bootstrap_root(EngineMask::ALL).await?;
    assert_eq!(idempotent.tenant_id, TenantId::ROOT.get());
    let untouched = plane
      .credential_by_key(TenantId::ROOT, EngineId::PG, "root")
      .await?
      .ok_or("missing PG root credential")?;
    assert_eq!(untouched.secret, b"pw-one");

    plane
      .reset_root_credential(EngineId::PG, 2, b"pw-recovered")
      .await?;
    let pg = plane
      .credential_by_key(TenantId::ROOT, EngineId::PG, "root")
      .await?
      .ok_or("missing PG credential after reset")?;
    assert_eq!(pg.credential_id, 1);
    assert_eq!(pg.kind, 2);
    assert_eq!(pg.secret, b"pw-recovered");
    assert_eq!(
      plane
        .credentials_of(TenantId::ROOT, 1, EngineId::PG)
        .await?
        .len(),
      1
    );

    plane
      .reset_root_credential(EngineId::S3, 2, b"s3-recovered")
      .await?;
    let s3 = plane
      .credential_by_key(TenantId::ROOT, EngineId::S3, &s3_key)
      .await?
      .ok_or("S3 self-routing key changed after reset")?;
    assert_eq!(s3.kind, 2);
    assert_eq!(s3.secret, b"s3-recovered");
    assert_eq!(
      plane
        .credentials_of(TenantId::ROOT, 1, EngineId::S3)
        .await?
        .len(),
      1
    );
    Ok::<(), Box<dyn StdError>>(())
  }))
}

#[test]
fn bootstrap_converges_across_planes_and_honors_engine_mask() -> Result<(), Box<dyn StdError>> {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane_a = TenantPlane::new(store.clone())?;
    let plane_b = TenantPlane::new(store.clone())?;
    let (res_a, res_b) = join2(
      plane_a.bootstrap_root(EngineMask::ALL),
      plane_b.bootstrap_root(EngineMask::ALL),
    )
    .await;
    let meta_a = res_a?;
    let meta_b = res_b?;
    assert_eq!(meta_a.tenant_id, 1);
    assert_eq!(meta_b.tenant_id, 1);
    assert_eq!(meta_a.epoch, 1);
    assert_eq!(meta_b.epoch, 1);
    let probe = TenantPlane::new(store)?;
    assert!(probe.is_bootstrap_completed().await?);
    assert_eq!(
      probe.resolve_route_slug("root").await?,
      Some(TenantId::ROOT)
    );
    assert_eq!(
      probe
        .get_principal(TenantId::ROOT, 1)
        .await?
        .ok_or("missing converged root principal")?
        .name,
      "root"
    );
    assert_eq!(
      probe
        .credentials_of(TenantId::ROOT, 1, EngineId::PG)
        .await?
        .len(),
      1
    );

    let pg_only = TenantPlane::new(MemKvStore::new())?;
    let mask = EngineMask::one(EngineId::PG).ok_or("PG bit must fit the engine mask")?;
    let outcome = pg_only
      .bootstrap_root_with_credentials("root", 1, b"pg-only", mask)
      .await?;
    assert_eq!(outcome.tenant.engine_mask, mask.raw());
    assert_eq!(outcome.credentials.len(), 1);
    assert_eq!(outcome.credentials[0].engine_id, EngineId::PG);
    assert_eq!(outcome.credentials[0].credential_id, 1);
    assert_eq!(outcome.credentials[0].access_key, "root");
    assert!(
      pg_only
        .credential_by_key(
          TenantId::ROOT,
          EngineId::S3,
          &format_s3_access_key(TenantId::ROOT, 1)
        )
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn StdError>>(())
  }))
}
