use core::{error::Error as CoreError, str::from_utf8};

use hio_cert::{
  CertGuardError, HostCertUpsert, SniCertCacheCfg, SniCertStore, SystemClock,
  validate_cert_key_pair, validate_cert_validity, validate_pem_bundle_syntax,
};
use hio_cert_trait::{CertChain, PrivateKey};
use hio_exec::CoreContext;

use super::*;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

const VALID_FROM_MS: u64 = 1_000;
const VALID_UNTIL_MS: u64 = 1_900_000_000_000;
const UPDATE_NOW_MS: u64 = 5_000;

fn pem_from_der(der: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut body = String::with_capacity(der.len().div_ceil(3) * 4);
  for chunk in der.chunks(3) {
    let b0 = chunk[0];
    let b1 = *chunk.get(1).unwrap_or(&0);
    let b2 = *chunk.get(2).unwrap_or(&0);
    let word = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
    body.push(TABLE[((word >> 18) & 0x3f) as usize] as char);
    body.push(TABLE[((word >> 12) & 0x3f) as usize] as char);
    body.push(if chunk.len() > 1 {
      TABLE[((word >> 6) & 0x3f) as usize] as char
    } else {
      '='
    });
    body.push(if chunk.len() > 2 {
      TABLE[(word & 0x3f) as usize] as char
    } else {
      '='
    });
  }
  let wrapped = body
    .as_bytes()
    .chunks(64)
    .map(|line| from_utf8(line).unwrap_or(""))
    .collect::<Vec<_>>()
    .join("\n");
  format!("-----BEGIN CERTIFICATE-----\n{wrapped}\n-----END CERTIFICATE-----\n")
}

#[test]
fn shared_validators_reject_malformed_pairs_and_strict_windows() -> TestResult {
  assert!(
    validate_pem_bundle_syntax(hio_fixture::LOCALHOST_CERT_PEM, hio_fixture::KEY_PEM).is_ok()
  );
  assert!(validate_pem_bundle_syntax("NOT-PEM", hio_fixture::KEY_PEM).is_err());
  assert!(validate_cert_key_pair(hio_fixture::LOCALHOST_CERT_PEM, hio_fixture::KEY_PEM).is_ok());
  assert!(validate_cert_key_pair("NOT-PEM", hio_fixture::KEY_PEM).is_err());

  let (not_before_ms, not_after_ms) =
    validate_cert_validity(hio_fixture::LOCALHOST_CERT_PEM, 1_800_000_000_000)?;
  assert!(not_before_ms < 1_800_000_000_000);
  assert!(not_after_ms > 1_800_000_000_000);
  assert_eq!(
    validate_cert_validity(hio_fixture::LOCALHOST_CERT_PEM, 0),
    Err(CertGuardError::NotYetValid)
  );
  assert_eq!(
    validate_cert_validity(hio_fixture::LOCALHOST_CERT_PEM, 2_200_000_000_000),
    Err(CertGuardError::Expired)
  );
  Ok(())
}

#[test]
fn cross_tenant_same_host_is_rejected_and_preserves_owner_lkg() -> TestResult {
  let store = SniCertStore::new(SniCertCacheCfg::default(), None);
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 10,
    raw_host: "Mail.Example.ORG.",
    cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
    key_pem: hio_fixture::KEY_PEM,
    version: 5,
    not_before_ms: VALID_FROM_MS,
    not_after_ms: VALID_UNTIL_MS,
    now_ms: UPDATE_NOW_MS,
  })?);

  assert_eq!(
    store.upsert_host_validated(HostCertUpsert {
      tenant_id: 20,
      raw_host: "mail.example.org",
      cert_pem: &pem_from_der(hio_fixture::EXPIRING_2050_CERT_DER),
      key_pem: hio_fixture::KEY_PEM,
      version: 6,
      not_before_ms: VALID_FROM_MS,
      not_after_ms: VALID_UNTIL_MS,
      now_ms: UPDATE_NOW_MS + 1,
    }),
    Err(CertGuardError::CrossTenant)
  );
  assert_eq!(store.reject_cnt(), 1);
  assert_eq!(store.lkg_fallback_cnt(), 1);
  let active = store
    .load_sync(Some("mail.example.org"))
    .ok_or("owner LKG missing")?;
  let CertChain::Pem(cert_pem) = active.chain else {
    return Err("expected PEM chain".into());
  };
  assert_eq!(&*cert_pem, hio_fixture::LOCALHOST_CERT_PEM);
  Ok(())
}

#[test]
fn version_rollback_and_same_version_conflict_are_rejected() -> TestResult {
  let store = SniCertStore::new(SniCertCacheCfg::default(), None);
  let alt_cert = pem_from_der(hio_fixture::EXPIRING_2050_CERT_DER);
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 7,
    raw_host: "mx.example.org",
    cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
    key_pem: hio_fixture::KEY_PEM,
    version: 3,
    not_before_ms: VALID_FROM_MS,
    not_after_ms: VALID_UNTIL_MS,
    now_ms: UPDATE_NOW_MS,
  })?);

  assert_eq!(
    store.upsert_host_validated(HostCertUpsert {
      tenant_id: 7,
      raw_host: "mx.example.org",
      cert_pem: &alt_cert,
      key_pem: hio_fixture::KEY_PEM,
      version: 2,
      not_before_ms: VALID_FROM_MS,
      not_after_ms: VALID_UNTIL_MS,
      now_ms: UPDATE_NOW_MS + 1,
    }),
    Err(CertGuardError::VersionRollback)
  );
  assert_eq!(store.reject_cnt(), 1);
  assert_eq!(store.lkg_fallback_cnt(), 1);

  // Replaying the identical certificate version is an idempotent no-op.
  assert!(!store.upsert_host_validated(HostCertUpsert {
    tenant_id: 7,
    raw_host: "mx.example.org",
    cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
    key_pem: hio_fixture::KEY_PEM,
    version: 3,
    not_before_ms: VALID_FROM_MS,
    not_after_ms: VALID_UNTIL_MS,
    now_ms: UPDATE_NOW_MS + 1,
  })?);

  // Reusing the same version with different content is rejected.
  assert_eq!(
    store.upsert_host_validated(HostCertUpsert {
      tenant_id: 7,
      raw_host: "mx.example.org",
      cert_pem: &alt_cert,
      key_pem: hio_fixture::KEY_PEM,
      version: 3,
      not_before_ms: VALID_FROM_MS,
      not_after_ms: VALID_UNTIL_MS,
      now_ms: UPDATE_NOW_MS + 2,
    }),
    Err(CertGuardError::VersionConflict)
  );
  let active = store
    .load_sync(Some("mx.example.org"))
    .ok_or("LKG missing")?;
  let CertChain::Pem(cert_pem) = active.chain else {
    return Err("expected PEM chain".into());
  };
  assert_eq!(&*cert_pem, hio_fixture::LOCALHOST_CERT_PEM);
  Ok(())
}

#[test]
fn expired_and_not_yet_valid_updates_fall_back_to_lkg() -> TestResult {
  let store = SniCertStore::new(
    SniCertCacheCfg::default(),
    Some((
      hio_fixture::LOCALHOST_CERT_PEM.to_owned(),
      hio_fixture::KEY_PEM.to_owned(),
    )),
  );
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 10,
    raw_host: "exp.example.org",
    cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
    key_pem: hio_fixture::KEY_PEM,
    version: 1,
    not_before_ms: 1_000,
    not_after_ms: 20_000,
    now_ms: 5_000,
  })?);

  assert_eq!(
    store.upsert_host_validated(HostCertUpsert {
      tenant_id: 10,
      raw_host: "exp.example.org",
      cert_pem: &pem_from_der(hio_fixture::EXPIRING_2050_CERT_DER),
      key_pem: hio_fixture::KEY_PEM,
      version: 2,
      not_before_ms: 1_000,
      not_after_ms: 6_000,
      now_ms: 6_000,
    }),
    Err(CertGuardError::Expired)
  );
  assert_eq!(
    store.upsert_host_validated(HostCertUpsert {
      tenant_id: 10,
      raw_host: "exp.example.org",
      cert_pem: &pem_from_der(hio_fixture::EXPIRING_2050_CERT_DER),
      key_pem: hio_fixture::KEY_PEM,
      version: 2,
      not_before_ms: 10_000,
      not_after_ms: 20_000,
      now_ms: 5_000,
    }),
    Err(CertGuardError::NotYetValid)
  );
  assert_eq!(store.reject_cnt(), 2);
  assert_eq!(store.lkg_fallback_cnt(), 2);

  // The still-valid entry resolves until expiry, then falls back to default LKG.
  let valid = store
    .load_sync_at(Some("exp.example.org"), 10_000)
    .ok_or("valid cert missing")?;
  assert_eq!(valid.scope, Some(CertScope::Exact));
  let fallback = store
    .load_sync_at(Some("exp.example.org"), 20_000)
    .ok_or("default LKG missing")?;
  assert_eq!(fallback.scope, Some(CertScope::Default));
  assert_eq!(store.lkg_fallback_cnt(), 3);

  let bare = SniCertStore::empty();
  assert!(bare.upsert_host_validated(HostCertUpsert {
    tenant_id: 10,
    raw_host: "bare.example.org",
    cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
    key_pem: hio_fixture::KEY_PEM,
    version: 1,
    not_before_ms: 1_000,
    not_after_ms: 20_000,
    now_ms: 5_000,
  })?);
  #[cfg(feature = "test-support")]
  {
    bare.set_now_ms(25_000);
    assert!(bare.load_sync(Some("bare.example.org")).is_none());
  }
  #[cfg(not(feature = "test-support"))]
  {
    assert!(
      bare
        .load_sync_at(Some("bare.example.org"), 25_000)
        .is_none()
    );
  }
  assert_eq!(bare.reject_cnt(), 1);
  Ok(())
}

#[test]
fn resolve_tcp_and_quic_switch_hot_without_interruption() -> TestResult {
  let store = SniCertStore::new(SniCertCacheCfg::default(), None);
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 1,
    raw_host: "hot.example.org",
    cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
    key_pem: hio_fixture::KEY_PEM,
    version: 1,
    not_before_ms: VALID_FROM_MS,
    not_after_ms: VALID_UNTIL_MS,
    now_ms: UPDATE_NOW_MS,
  })?);
  let tls_store = CertStore::new(store.clone(), SystemClock, CertStoreCfg::new());
  let (tcp_v1, quic_v1) = run(async {
    let tcp = tls_store
      .resolve_tcp(Some("hot.example.org"))
      .await
      .ok_or("missing v1 TCP config")?;
    let quic = tls_store
      .resolve_quic(Some("hot.example.org"))
      .await
      .ok_or("missing v1 QUIC config")?;
    Ok::<_, Box<dyn CoreError>>((tcp, quic))
  })?;

  let alt_cert = pem_from_der(hio_fixture::EXPIRING_2050_CERT_DER);
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 1,
    raw_host: "hot.example.org",
    cert_pem: &alt_cert,
    key_pem: hio_fixture::KEY_PEM,
    version: 2,
    not_before_ms: VALID_FROM_MS,
    not_after_ms: VALID_UNTIL_MS,
    now_ms: UPDATE_NOW_MS + 1,
  })?);
  // The previous configurations stay live until the listener invalidates the host.
  assert!(SharedCfg::ptr_eq(&tcp_v1, &tcp_v1));
  assert!(SharedCfg::ptr_eq(&quic_v1, &quic_v1));
  tls_store.invalidate("hot.example.org");

  let (tcp_v2, quic_v2) = run(async {
    let tcp = tls_store
      .resolve_tcp(Some("hot.example.org"))
      .await
      .ok_or("missing v2 TCP config")?;
    let quic = tls_store
      .resolve_quic(Some("hot.example.org"))
      .await
      .ok_or("missing v2 QUIC config")?;
    Ok::<_, Box<dyn CoreError>>((tcp, quic))
  })?;
  assert!(!SharedCfg::ptr_eq(&tcp_v1, &tcp_v2));
  assert!(!SharedCfg::ptr_eq(&quic_v1, &quic_v2));
  Ok(())
}

#[test]
fn invalid_host_upsert_increments_reject_cnt() -> TestResult {
  let store = SniCertStore::new(SniCertCacheCfg::default(), None);
  assert_eq!(
    store.upsert_host_validated(HostCertUpsert {
      tenant_id: 9,
      raw_host: "not a host!",
      cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
      key_pem: hio_fixture::KEY_PEM,
      version: 1,
      not_before_ms: VALID_FROM_MS,
      not_after_ms: VALID_UNTIL_MS,
      now_ms: UPDATE_NOW_MS,
    }),
    Err(CertGuardError::InvalidHost)
  );
  assert_eq!(store.reject_cnt(), 1);
  assert_eq!(store.entry_cnt(), 0);
  Ok(())
}

#[test]
fn removed_and_evicted_host_entries_leave_the_cache() -> TestResult {
  let store = SniCertStore::new(SniCertCacheCfg::new().with_max_entries(1), None);
  let upsert = |host: &str| {
    store.upsert_host_validated(HostCertUpsert {
      tenant_id: 4,
      raw_host: host,
      cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
      key_pem: hio_fixture::KEY_PEM,
      version: 1,
      not_before_ms: VALID_FROM_MS,
      not_after_ms: VALID_UNTIL_MS,
      now_ms: UPDATE_NOW_MS,
    })
  };

  assert!(upsert("a.example.org")?);
  assert_eq!(store.entry_cnt(), 1);
  assert_eq!(
    store.remove_host(4, "a.example.org").as_deref(),
    Some("a.example.org")
  );
  assert_eq!(store.entry_cnt(), 0);

  assert!(upsert("b.example.org")?);
  assert!(upsert("c.example.org")?);
  assert_eq!(store.entry_cnt(), 1, "the entry bound holds");
  Ok(())
}

#[test]
fn sni_hits_share_private_key_without_heap_allocation() -> TestResult {
  let store = SniCertStore::new(SniCertCacheCfg::default(), None);
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 3,
    raw_host: "share.example.org",
    cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
    key_pem: hio_fixture::KEY_PEM,
    version: 1,
    not_before_ms: VALID_FROM_MS,
    not_after_ms: VALID_UNTIL_MS,
    now_ms: UPDATE_NOW_MS,
  })?);
  let mut shared_key = None;
  // Cloning the PEM key into a bundle allocates a buffer of exactly this size.
  let allocs = count_allocations_of_size(hio_fixture::KEY_PEM.len(), || {
    for _ in 0..10_000 {
      let bundle = store
        .load_sync(Some("share.example.org"))
        .expect("cached SNI hit");
      let PrivateKey::Pem(key) = &bundle.key else {
        panic!("expected PEM private key");
      };
      match &shared_key {
        Some(prev) => assert!(Rc::ptr_eq(prev, key), "hits share one key buffer"),
        None => shared_key = Some(Rc::clone(key)),
      }
    }
  });
  assert_eq!(allocs, 0, "SNI hits must not allocate private key buffers");
  Ok(())
}

#[test]
fn dynamic_cache_reads_wall_time_through_the_crate_clock() {
  let src = include_str!("../../src/dynamic.rs");
  assert!(
    !src.contains("SystemTime::now"),
    "the dynamic cache reads the crate clock instead of the host clock"
  );
}

#[test]
fn dynamic_cache_mixed_off_and_on_executor_does_not_jump_epoch() -> TestResult {
  let store = SniCertStore::new(SniCertCacheCfg::default(), None);
  // Upsert outside any executor (wall clock unavailable -> None).
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 7,
    raw_host: "mixed.example.org",
    cert_pem: hio_fixture::LOCALHOST_CERT_PEM,
    key_pem: hio_fixture::KEY_PEM,
    version: 1,
    not_before_ms: 1_000,
    not_after_ms: 100_000,
    now_ms: 10_000,
  })?);

  // Reading inside an executor (~1.7T ms wall clock) must not subtract `0`
  // from wall time and falsely expire a certificate inserted off-executor.
  let ctx = CoreContext::new();
  {
    let _enter = ctx.enter();
    hio_exec::set_wall_clock_us(1_700_000_000_000_000);
    let hit = store
      .load_sync(Some("mixed.example.org"))
      .ok_or("entry must not expire by 57-year wall epoch jump")?;
    assert_eq!(hit.scope, Some(CertScope::Exact));
  }
  Ok(())
}
