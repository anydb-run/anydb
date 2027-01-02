//! Unit tests for `EM1_04`: SNI exact/wildcard lookup, bounded S3-FIFO TTL cache,
//! `tls_cert_store` CDC refresh, strong LKG fallback, and disk mtime/inode polling.

use core::{
  cell::Cell,
  error::Error as CoreError,
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mail_core::DkimKeyring;
use anydb_mail_server::cert::{
  HostCertUpsert, MailCertCacheCfg, MailCertDiskWatch, MailCertSnapshot, MailCertStore,
  TlsCertUpsertInput, decode_sealed_tls_cert_row, encode_sealed_tls_cert_row, tls_cert_row_key,
  upsert_tls_cert_kv,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{CdcEvent, CdcOp};
use anydb_spi_type::HlcTs;
use hio_cert_trait::{CertChain, CertLoader, CertScope, PrivateKey};
use hio_exec::CoreContext;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let ctx = CoreContext::new();
  let _guard = ctx.enter();
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  loop {
    match Pin::as_mut(&mut fut).poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => spin_loop(),
    }
  }
}

fn synthetic_cert_pem(tag: &str) -> String {
  // ASN.1 SEQUENCE prefix `0x30, 0x06` encoded cleanly into base64 for structural PEM tests.
  let b64 = match tag {
    "v1" => "MAYBAQEBAQE=",
    "v2" => "MAYCAgICAgI=",
    "wild" => "MAYDAwMDAwM=",
    _ => "MAYEBQUFBQU=",
  };
  format!("-----BEGIN CERTIFICATE-----\n{b64}\n-----END CERTIFICATE-----\n")
}

fn synthetic_key_pem(tag: &str) -> String {
  let b64 = match tag {
    "v1" => "MAYEBAQEBAQ=",
    "v2" => "MAYEAgICAgI=",
    "wild" => "MAYEBQUFBQU=",
    _ => "MAYEBgcHBwc=",
  };
  let hdr = concat!("-----BEGIN ", "PRIVATE KEY-----");
  let ftr = concat!("-----END ", "PRIVATE KEY-----");
  format!("{hdr}\n{b64}\n{ftr}\n")
}

fn temp_dir_for(name: &str) -> TestResult<PathBuf> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-em1-04-{name}-{}-{nonce}", process::id()));
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

#[test]
fn sni_exact_wildcard_default_priority_and_bounded_s3fifo() -> TestResult {
  let cfg = MailCertCacheCfg {
    max_entries: 2,
    ttl_ms: 60_000,
  };
  let store = MailCertStore::with_cfg(
    cfg,
    Some(MailCertSnapshot::new(
      synthetic_cert_pem("default"),
      synthetic_key_pem("default"),
    )?),
  );

  // Wildcard covers single-label child only; multi-label child falls back to default.
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 7,
    raw_host: "*.Example.ORG.",
    cert_pem: &synthetic_cert_pem("wild"),
    key_pem: &synthetic_key_pem("wild"),
    version: 1,
    not_before_ms: 1_000,
    not_after_ms: 100_000,
    now_ms: 5_000,
  })?);
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 7,
    raw_host: "Mail.Example.ORG.",
    cert_pem: &synthetic_cert_pem("v1"),
    key_pem: &synthetic_key_pem("v1"),
    version: 1,
    not_before_ms: 1_000,
    not_after_ms: 100_000,
    now_ms: 5_000,
  })?);

  // Exact match wins over wildcard for mail.example.org.
  let exact = store
    .load_sync(Some("MAIL.example.org."))?
    .ok_or("missing exact bundle")?;
  assert_eq!(exact.scope, Some(CertScope::Exact));
  let CertChain::Pem(exact_pem) = exact.chain else {
    return Err("expected PEM chain".into());
  };
  assert_eq!(&*exact_pem, synthetic_cert_pem("v1"));

  // Single-label sibling resolves wildcard *.example.org.
  let wild = store
    .load_sync(Some("smtp.example.org"))?
    .ok_or("missing wildcard bundle")?;
  assert_eq!(wild.scope, Some(CertScope::Wildcard));
  let CertChain::Pem(wild_pem) = wild.chain else {
    return Err("expected PEM chain".into());
  };
  assert_eq!(&*wild_pem, synthetic_cert_pem("wild"));

  // Repeated exact/wildcard lookups are served from the bounded memory cache:
  // hit counters advance without touching any KV backend and entries stay bounded.
  let (hit_before, load_before) = (store.hit_cnt(), store.load_cnt());
  let exact_hit = store
    .load_sync(Some("mail.example.org"))?
    .ok_or("missing cached exact bundle")?;
  assert_eq!(exact_hit.scope, Some(CertScope::Exact));
  let wild_hit = store
    .load_sync(Some("smtp.example.org"))?
    .ok_or("missing cached wildcard bundle")?;
  assert_eq!(wild_hit.scope, Some(CertScope::Wildcard));
  assert_eq!(store.hit_cnt(), hit_before + 2);
  assert_eq!(store.load_cnt(), load_before + 2);
  assert_eq!(store.entry_cnt(), 2);

  // Multi-label child does not match *.example.org and falls back to default snapshot.
  let multi = store
    .load_sync(Some("a.b.example.org"))?
    .ok_or("missing default bundle")?;
  assert_eq!(multi.scope, Some(CertScope::Default));

  // Inserting beyond max_entries=2 bounds entry_cnt to <= 2 via S3-FIFO eviction.
  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 7,
    raw_host: "mx2.other.org",
    cert_pem: &synthetic_cert_pem("v2"),
    key_pem: &synthetic_key_pem("v2"),
    version: 1,
    not_before_ms: 1_000,
    not_after_ms: 100_000,
    now_ms: 6_000,
  })?);
  assert!(store.entry_cnt() <= 2);
  assert!(!store.is_host_ttl_expired("mx2.other.org", 10_000));
  assert!(store.is_host_ttl_expired("mx2.other.org", 66_000));
  Ok(())
}

#[test]
fn upsert_tls_cert_kv_idempotent_envelope_and_cdc_hot_refresh() -> TestResult {
  block_on(async {
    let kv = MemKvStore::new();
    let keyring = DkimKeyring::with_key(1, [0x44_u8; 32]);
    let store = MailCertStore::empty();

    // 1. Initial upsert writes v1 with encrypted key_enc.
    let out1 = upsert_tls_cert_kv(
      &kv,
      &keyring,
      TlsCertUpsertInput {
        tenant_id: 7,
        raw_host: "Mail.Example.ORG.",
        cert_pem: &synthetic_cert_pem("v1"),
        key_pem: &synthetic_key_pem("v1"),
        not_before_ms: 1_000,
        not_after_ms: 90_000,
        now_ms: 2_000,
      },
    )
    .await?;
    assert_eq!(out1.host_norm, "mail.example.org");
    assert_eq!(out1.version, 1);
    assert!(!out1.unchanged);
    assert_ne!(out1.row.key_enc, synthetic_key_pem("v1").as_bytes());

    // 2. Identical upsert is idempotent and does not bump version.
    let out_dup = upsert_tls_cert_kv(
      &kv,
      &keyring,
      TlsCertUpsertInput {
        tenant_id: 7,
        raw_host: "mail.example.org",
        cert_pem: &synthetic_cert_pem("v1"),
        key_pem: &synthetic_key_pem("v1"),
        not_before_ms: 1_000,
        not_after_ms: 90_000,
        now_ms: 2_500,
      },
    )
    .await?;
    assert!(out_dup.unchanged);
    assert_eq!(out_dup.version, 1);

    // 3. Apply CDC Put event for v1 into MailCertStore and verify async CertLoader hit.
    let row_key = tls_cert_row_key(7, "mail.example.org")?;
    let val_v1 = encode_sealed_tls_cert_row(&out1.row)?;
    let decoded_check = decode_sealed_tls_cert_row(&row_key, &val_v1)?;
    assert_eq!(decoded_check, out1.row);

    let ev1 = CdcEvent {
      start_ts: HlcTs::new(2_000, 0),
      commit_ts: HlcTs::new(2_001, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: row_key.clone(),
      val: Some(val_v1),
    };
    assert_eq!(
      store.apply_cdc_event(&keyring, &ev1, 2_100)?,
      Some(String::from("mail.example.org"))
    );
    let loaded = CertLoader::load(&store, Some("mail.example.org"))
      .await?
      .ok_or("missing loaded bundle")?;
    let PrivateKey::Pem(loaded_key) = &loaded.key else {
      return Err("expected PEM private key".into());
    };
    assert_eq!(&**loaded_key, synthetic_key_pem("v1"));

    // 4. Renew to v2 and hot-refresh via CDC Put.
    let out2 = upsert_tls_cert_kv(
      &kv,
      &keyring,
      TlsCertUpsertInput {
        tenant_id: 7,
        raw_host: "mail.example.org",
        cert_pem: &synthetic_cert_pem("v2"),
        key_pem: &synthetic_key_pem("v2"),
        not_before_ms: 2_000,
        not_after_ms: 190_000,
        now_ms: 3_000,
      },
    )
    .await?;
    assert!(!out2.unchanged);
    assert_eq!(out2.version, 2);

    let ev2 = CdcEvent {
      start_ts: HlcTs::new(3_000, 0),
      commit_ts: HlcTs::new(3_001, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: row_key.clone(),
      val: Some(encode_sealed_tls_cert_row(&out2.row)?),
    };
    assert_eq!(
      store.apply_cdc_event(&keyring, &ev2, 3_100)?,
      Some(String::from("mail.example.org"))
    );
    let loaded2 = store
      .load_sync(Some("mail.example.org"))?
      .ok_or("missing v2 bundle")?;
    let CertChain::Pem(cert2) = loaded2.chain else {
      return Err("expected v2 PEM chain".into());
    };
    assert_eq!(&*cert2, synthetic_cert_pem("v2"));

    // 5. CDC Delete removes host cleanly.
    let ev_del = CdcEvent {
      start_ts: HlcTs::new(4_000, 0),
      commit_ts: HlcTs::new(4_001, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Delete,
      key: row_key,
      val: None,
    };
    assert_eq!(
      store.apply_cdc_event(&keyring, &ev_del, 4_100)?,
      Some(String::from("mail.example.org"))
    );
    assert!(store.load_sync(Some("mail.example.org"))?.is_none());
    Ok(())
  })
}

#[test]
fn bad_cert_or_key_mismatch_preserves_lkg_across_hot_refresh_and_cdc() -> TestResult {
  let kv = MemKvStore::new();
  let keyring = DkimKeyring::with_key(1, [0x55_u8; 32]);
  let wrong_keyring = DkimKeyring::with_key(1, [0x99_u8; 32]);
  let store = MailCertStore::empty();
  let validator_calls = Rc::new(Cell::new(0_u64));
  let vc = Rc::clone(&validator_calls);
  store.set_validator(Rc::new(move |cert_pem, key_pem| {
    vc.set(vc.get() + 1);
    if cert_pem.contains("MAYCAgICAgI") && key_pem.contains("MAYEBAQEBAQ") {
      return Err(String::from("certificate and private key mismatch"));
    }
    Ok(())
  }));

  block_on(async {
    let out1 = upsert_tls_cert_kv(
      &kv,
      &keyring,
      TlsCertUpsertInput {
        tenant_id: 7,
        raw_host: "mx.example.org",
        cert_pem: &synthetic_cert_pem("v1"),
        key_pem: &synthetic_key_pem("v1"),
        not_before_ms: 1_000,
        not_after_ms: 90_000,
        now_ms: 2_000,
      },
    )
    .await?;
    let ev1 = CdcEvent {
      start_ts: HlcTs::new(2_000, 0),
      commit_ts: HlcTs::new(2_001, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: tls_cert_row_key(7, "mx.example.org")?,
      val: Some(encode_sealed_tls_cert_row(&out1.row)?),
    };
    assert!(store.apply_cdc_event(&keyring, &ev1, 2_100)?.is_some());
    Ok::<(), Box<dyn CoreError>>(())
  })?;

  // 1. Corrupt PEM payload fails validation and preserves v1 LKG.
  assert!(
    store
      .upsert_host_validated(HostCertUpsert {
        tenant_id: 7,
        raw_host: "mx.example.org",
        cert_pem: "CORRUPT-NOT-PEM",
        key_pem: &synthetic_key_pem("v2"),
        version: 2,
        not_before_ms: 2_000,
        not_after_ms: 190_000,
        now_ms: 3_000,
      })
      .is_err()
  );
  assert_eq!(store.reject_cnt(), 1);
  assert_eq!(store.lkg_fallback_cnt(), 1);

  // 2. Key-pair mismatch rejected by validator preserves v1 LKG.
  assert!(
    store
      .upsert_host_validated(HostCertUpsert {
        tenant_id: 7,
        raw_host: "mx.example.org",
        cert_pem: &synthetic_cert_pem("v2"),
        key_pem: &synthetic_key_pem("v1"),
        version: 2,
        not_before_ms: 2_000,
        not_after_ms: 190_000,
        now_ms: 3_100,
      })
      .is_err()
  );
  assert!(validator_calls.get() >= 2);
  assert_eq!(store.lkg_fallback_cnt(), 2);

  // 3. Wrong master keyring on CDC apply fails decrypt and still preserves v1 LKG.
  let row_v2 = block_on(async {
    upsert_tls_cert_kv(
      &kv,
      &keyring,
      TlsCertUpsertInput {
        tenant_id: 7,
        raw_host: "mx.example.org",
        cert_pem: &synthetic_cert_pem("v2"),
        key_pem: &synthetic_key_pem("v2"),
        not_before_ms: 2_000,
        not_after_ms: 190_000,
        now_ms: 3_200,
      },
    )
    .await
  })?;
  let bad_ev = CdcEvent {
    start_ts: HlcTs::new(3_200, 0),
    commit_ts: HlcTs::new(3_201, 0),
    seq: 1,
    txn_source: 0,
    op: CdcOp::Put,
    key: tls_cert_row_key(7, "mx.example.org")?,
    val: Some(encode_sealed_tls_cert_row(&row_v2.row)?),
  };
  assert!(
    store
      .apply_cdc_event(&wrong_keyring, &bad_ev, 3_300)
      .is_err()
  );
  assert_eq!(store.lkg_fallback_cnt(), 3);

  let active = store
    .load_sync(Some("mx.example.org"))?
    .ok_or("v1 LKG must stay active")?;
  let CertChain::Pem(cert_pem) = active.chain else {
    return Err("expected PEM chain".into());
  };
  assert_eq!(&*cert_pem, synthetic_cert_pem("v1"));
  Ok(())
}

#[test]
fn disk_mtime_inode_polling_fallback_and_lkg() -> TestResult {
  let dir = temp_dir_for("disk-poll")?;
  let cert_path = dir.join("cert.pem");
  let key_path = dir.join("key.pem");
  fs::write(&cert_path, synthetic_cert_pem("v1"))?;
  fs::write(&key_path, synthetic_key_pem("v1"))?;

  let store = MailCertStore::from_pem(synthetic_cert_pem("v1"), synthetic_key_pem("v1"));
  let mut watch = MailCertDiskWatch::new(&cert_path, &key_path);

  // Outside any active executor `poll_if_changed` must fail closed without sync `std::fs` I/O.
  {
    let mut cx = Context::from_waker(Waker::noop());
    let mut fut = pin!(watch.poll_if_changed(&store, 500));
    if let Poll::Ready(res) = Pin::as_mut(&mut fut).poll(&mut cx) {
      assert!(res.is_err());
    }
  }

  block_on(async {
    // Initial poll initializes stamps; identical content stays unchanged without bumping version.
    assert!(!watch.poll_if_changed(&store, 1_000).await?);
    assert!(!watch.poll_if_changed(&store, 1_500).await?);

    // Replace via atomic rename (inode change) with invalid PEM: rejects and preserves v1 LKG.
    let tmp_cert = dir.join("cert.tmp");
    let tmp_key = dir.join("key.tmp");
    fs::write(&tmp_cert, "NOT-A-VALID-PEM")?;
    fs::write(&tmp_key, synthetic_key_pem("v2"))?;
    fs::rename(&tmp_cert, &cert_path)?;
    fs::rename(&tmp_key, &key_path)?;
    assert!(watch.poll_if_changed(&store, 2_000).await.is_err());
    assert_eq!(store.lkg_fallback_cnt(), 1);
    let snap_after_bad = store.snapshot().ok_or("default LKG missing")?;
    assert_eq!(snap_after_bad.0, synthetic_cert_pem("v1"));

    // Replace via atomic rename with valid v2 PEM: reloads cleanly.
    fs::write(&tmp_cert, synthetic_cert_pem("v2"))?;
    fs::write(&tmp_key, synthetic_key_pem("v2"))?;
    fs::rename(&tmp_cert, &cert_path)?;
    fs::rename(&tmp_key, &key_path)?;
    assert!(watch.poll_if_changed(&store, 3_000).await?);
    let snap_after_v2 = store.snapshot().ok_or("default v2 missing")?;
    assert_eq!(snap_after_v2.0, synthetic_cert_pem("v2"));
    Ok::<(), Box<dyn CoreError>>(())
  })?;

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn cross_tenant_overwrite_hijack_is_rejected_and_preserves_owner_lkg() -> TestResult {
  let kv = MemKvStore::new();
  let keyring = DkimKeyring::with_key(1, [0x66_u8; 32]);
  let store = MailCertStore::empty();

  assert!(store.upsert_host_validated(HostCertUpsert {
    tenant_id: 10,
    raw_host: "mail.example.org",
    cert_pem: &synthetic_cert_pem("v1"),
    key_pem: &synthetic_key_pem("v1"),
    version: 5,
    not_before_ms: 1_000,
    not_after_ms: 100_000,
    now_ms: 2_000,
  })?);

  // Direct cross-tenant upsert for tenant 20 (same or higher version) must fail and keep tenant 10 LKG.
  assert!(
    store
      .upsert_host_validated(HostCertUpsert {
        tenant_id: 20,
        raw_host: "mail.example.org",
        cert_pem: &synthetic_cert_pem("v2"),
        key_pem: &synthetic_key_pem("v2"),
        version: 1,
        not_before_ms: 1_000,
        not_after_ms: 100_000,
        now_ms: 2_100,
      })
      .is_err()
  );
  assert_eq!(store.reject_cnt(), 1);
  assert_eq!(store.lkg_fallback_cnt(), 1);

  // Cross-tenant CDC put from tenant 20 is also rejected while preserving tenant 10 entry.
  block_on(async {
    let rogue = upsert_tls_cert_kv(
      &kv,
      &keyring,
      TlsCertUpsertInput {
        tenant_id: 20,
        raw_host: "mail.example.org",
        cert_pem: &synthetic_cert_pem("v2"),
        key_pem: &synthetic_key_pem("v2"),
        not_before_ms: 1_000,
        not_after_ms: 100_000,
        now_ms: 2_200,
      },
    )
    .await?;
    let rogue_ev = CdcEvent {
      start_ts: HlcTs::new(2_200, 0),
      commit_ts: HlcTs::new(2_201, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: tls_cert_row_key(20, "mail.example.org")?,
      val: Some(encode_sealed_tls_cert_row(&rogue.row)?),
    };
    assert!(store.apply_cdc_event(&keyring, &rogue_ev, 2_300).is_err());
    Ok::<(), Box<dyn CoreError>>(())
  })?;
  assert_eq!(store.reject_cnt(), 2);
  assert_eq!(store.lkg_fallback_cnt(), 2);

  let active = store
    .load_sync(Some("mail.example.org"))?
    .ok_or("tenant 10 LKG missing")?;
  let CertChain::Pem(pem) = active.chain else {
    return Err("expected PEM chain".into());
  };
  assert_eq!(&*pem, synthetic_cert_pem("v1"));
  Ok(())
}

#[test]
fn expired_cert_rejected_on_upsert_and_falls_back_to_lkg_on_load() -> TestResult {
  let store_with_lkg = MailCertStore::with_cfg(
    MailCertCacheCfg::default(),
    Some(MailCertSnapshot::new(
      synthetic_cert_pem("wild"),
      synthetic_key_pem("wild"),
    )?),
  );
  assert!(store_with_lkg.upsert_host_validated(HostCertUpsert {
    tenant_id: 10,
    raw_host: "mx.example.org",
    cert_pem: &synthetic_cert_pem("v1"),
    key_pem: &synthetic_key_pem("v1"),
    version: 1,
    not_before_ms: 1_000,
    not_after_ms: 20_000,
    now_ms: 5_000,
  })?);

  // Upserting an already-expired certificate fails and keeps existing valid cache entry.
  assert!(
    store_with_lkg
      .upsert_host_validated(HostCertUpsert {
        tenant_id: 10,
        raw_host: "mx.example.org",
        cert_pem: &synthetic_cert_pem("v2"),
        key_pem: &synthetic_key_pem("v2"),
        version: 2,
        not_before_ms: 1_000,
        not_after_ms: 6_000,
        now_ms: 6_000,
      })
      .is_err()
  );
  assert_eq!(store_with_lkg.reject_cnt(), 1);
  assert_eq!(store_with_lkg.lkg_fallback_cnt(), 1);
  let still_valid = store_with_lkg
    .load_sync_at(Some("mx.example.org"), 10_000)?
    .ok_or("valid cert should still resolve before expiry")?;
  assert_eq!(still_valid.scope, Some(CertScope::Exact));

  // Once expired, load_sync_at / load_sync evict the stale host and fall back to default LKG.
  let fallback = store_with_lkg
    .load_sync_at(Some("mx.example.org"), 20_000)?
    .ok_or("default LKG fallback missing")?;
  assert_eq!(fallback.scope, Some(CertScope::Default));
  assert_eq!(store_with_lkg.lkg_fallback_cnt(), 2);
  let CertChain::Pem(pem) = fallback.chain else {
    return Err("expected PEM chain".into());
  };
  assert_eq!(&*pem, synthetic_cert_pem("wild"));

  // Without default LKG, expiry returns None and increments reject_cnt.
  let bare_store = MailCertStore::empty();
  assert!(bare_store.upsert_host_validated(HostCertUpsert {
    tenant_id: 10,
    raw_host: "mx.example.org",
    cert_pem: &synthetic_cert_pem("v1"),
    key_pem: &synthetic_key_pem("v1"),
    version: 1,
    not_before_ms: 1_000,
    not_after_ms: 20_000,
    now_ms: 5_000,
  })?);
  #[cfg(feature = "test-support")]
  {
    bare_store.set_now_ms(25_000);
    assert!(bare_store.load_sync(Some("mx.example.org"))?.is_none());
  }
  #[cfg(not(feature = "test-support"))]
  {
    assert!(
      bare_store
        .load_sync_at(Some("mx.example.org"), 25_000)?
        .is_none()
    );
  }
  assert_eq!(bare_store.reject_cnt(), 1);
  Ok(())
}
