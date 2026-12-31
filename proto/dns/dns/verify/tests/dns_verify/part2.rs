use std::{
  env, fs,
  process::{self, Command},
  time::{SystemTime, UNIX_EPOCH},
};

use super::*;

#[test]
fn node_patrol_updates_only_v6_ptr_ready() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    let cfg = VerifyConfig {
      node_host_li: vec![1],
      node_sample_cnt: 2,
      dkim_keyring: fx.keyring.clone(),
      ..VerifyConfig::default()
    };
    let report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify");
    assert_eq!(report.check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(report.check.recv_verify_state, VERIFY_VERIFIED);

    let prefix = Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]);
    let mut txn = fx
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostIpRow::TABLE,
      )
      .await
      .expect("begin host");
    TestHostIpRow::put(
      &mut txn,
      &TestHostIpRow {
        host_id: 1,
        tenant_id: TenantId::ROOT.get(),
        host_name: "c-us-01".to_owned(),
        role_mask: 0b11,
        ipv4_raw: vec![198, 51, 100, 10],
        v6_prefix: Some(prefix.octets().to_vec()),
        v6_ptr_delegated: true,
        weight: 100,
        reported_ms: 1,
      },
    )
    .await
    .expect("put host");
    txn.commit().await.expect("commit host");

    let mut addr_li = Vec::new();
    for sample in 0..2_u64 {
      let iid = v6pool::derive_iid(1, sample + 1);
      let addr = prefix.compose(iid);
      addr_li.push(addr);
      let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
      let arpa = v6pool::encode_ip6_arpa(addr, &mut buf).to_owned();
      fx.lookup.add_ptr(&arpa, "ptr.example.com");
    }
    for addr in &addr_li {
      fx.lookup.add_aaaa("ptr.example.com", *addr);
    }

    let out = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 200)
      .await
      .expect("patrol");
    assert_eq!(out, vec![(1, true)]);

    let rtxn = fx
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostHealthRow::TABLE,
      )
      .await
      .expect("read health");
    let health = TestHostHealthRow::get(
      &rtxn,
      &TestHostHealthRowKey {
        tenant_id: TenantId::ROOT.get(),
        host_id: 1,
      },
    )
    .await
    .expect("health")
    .expect("health exists");
    assert!(health.v6_ptr_ready);
    assert_eq!(health.last_ptr_check_ms, 200);
    drop(rtxn);

    fx.lookup.clear_ptr();
    let out = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 300)
      .await
      .expect("patrol fail");
    assert_eq!(out, vec![(1, false)]);

    let rtxn = fx
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostHealthRow::TABLE,
      )
      .await
      .expect("read health 2");
    let health = TestHostHealthRow::get(
      &rtxn,
      &TestHostHealthRowKey {
        tenant_id: TenantId::ROOT.get(),
        host_id: 1,
      },
    )
    .await
    .expect("health")
    .expect("health exists");
    assert!(!health.v6_ptr_ready);
    drop(rtxn);

    // Malformed PTR labels must be rejected while valid uppercase trailing-dot PTR names pass.
    for addr in &addr_li {
      let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
      let arpa = v6pool::encode_ip6_arpa(*addr, &mut buf).to_owned();
      fx.lookup.add_ptr(&arpa, "bad..ptr.example");
    }
    let invalid_ptr = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 350)
      .await
      .expect("patrol invalid ptr syntax");
    assert_eq!(invalid_ptr, vec![(1, false)]);

    fx.lookup.clear_ptr();
    for addr in &addr_li {
      let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
      let arpa = v6pool::encode_ip6_arpa(*addr, &mut buf).to_owned();
      fx.lookup.add_ptr(&arpa, "PTR.EXAMPLE.COM.");
    }
    let normalized_ptr = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 400)
      .await
      .expect("patrol normalized ptr");
    assert_eq!(normalized_ptr, vec![(1, true)]);

    let ctxn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestDomainCheckRow::TABLE,
      )
      .await
      .expect("read check");
    let check = TestDomainCheckRow::get(
      &ctxn,
      &TestDomainCheckRowKey {
        tenant_id: fx.tenant_id.get(),
        domain_id: fx.domain_id,
      },
    )
    .await
    .expect("check")
    .expect("check exists");
    assert_eq!(check.send_verify_state, VERIFY_VERIFIED);
    assert!(check.send_gate_ok);
    assert_eq!(check.recv_verify_state, VERIFY_VERIFIED);
    assert!(check.recv_gate_ok);
    let _: VerifyDomainCheck = VerifyDomainCheck {
      domain_id: check.domain_id,
      ..VerifyDomainCheck::default()
    };
  }));
}

#[test]
fn if173_global_claim_conflict_and_recover_rollback_atomicity() {
  block_on(Box::pin(async {
    // 1. Cross-tenant global_name ownership conflict inside same RelTxn must fail ownership,
    //    keep state at VERIFY_PENDING, emit 0 events, and leave rival GlobalNameRow intact.
    let fx_conflict = fixture().await;
    let rival_tenant = TenantId::new(99).expect("rival");
    let mut gtxn = fx_conflict
      .rel
      .begin(
        rival_tenant,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin rival");
    GlobalNameRow::put(
      &mut gtxn,
      &GlobalNameRow {
        kind: 1,
        engine_id: EngineId::MAIL.get(),
        name: "example.com".to_owned(),
        tenant_id: rival_tenant.get(),
        subject_id: 777,
      },
    )
    .await
    .expect("put rival global name");
    gtxn.commit().await.expect("commit rival");

    let emitter_conflict = exact_degraded_emitter(fx_conflict.tenant_id, "sys/mail/example.com#*");
    let cfg = VerifyConfig {
      grace_ms: 1000,
      max_fail_cnt: 2,
      degraded_recheck_ms: 500,
      verified_recheck_ms: 6000,
      dkim_keyring: fx_conflict.keyring.clone(),
      ..VerifyConfig::default()
    };
    let conflict_rep = verify_domain(
      &fx_conflict.rel,
      &fx_conflict.cols,
      &fx_conflict.lookup,
      &emitter_conflict,
      &cfg,
      VerifyReq {
        tenant_id: fx_conflict.tenant_id,
        domain_id: fx_conflict.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify conflict");
    assert_eq!(conflict_rep.check.send_verify_state, VERIFY_PENDING);
    assert_eq!(conflict_rep.check.recv_verify_state, VERIFY_PENDING);
    assert!(!conflict_rep.check.ownership_ok);
    assert!(!conflict_rep.check.recv_gate_ok);
    assert!(!conflict_rep.check.send_gate_ok);
    assert!(conflict_rep.event_kind.is_none());
    assert_eq!(emitter_conflict.envelope_li().len(), 0);
    assert_eq!(count_persisted_outbox_keys(&fx_conflict.kv).await, 0);

    // 2. VERIFY_SUSPENDED -> VERIFY_VERIFIED (`dns_recovered`) atomicity + rollback on pre-commit StaleEpoch.
    let fx = fixture().await;
    let cfg = VerifyConfig {
      dkim_keyring: fx.keyring.clone(),
      ..cfg
    };
    let emitter = exact_degraded_emitter(fx.tenant_id, "sys/mail/example.com#dns_recovered");
    let ok1 = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("initial verify");
    assert_eq!(ok1.check.send_verify_state, VERIFY_VERIFIED);

    fx.lookup.set_txt("dkim-key.example.com", &["v=DKIM1; p="]);
    let deg = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("degrade");
    assert_eq!(deg.event_kind, Some("dns_degraded"));
    let susp = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1300,
      },
    )
    .await
    .expect("suspend");
    assert_eq!(susp.check.send_verify_state, VERIFY_SUSPENDED);
    assert_eq!(susp.event_kind, Some("send_suspended"));
    // Neither dns_degraded nor send_suspended matched `#dns_recovered`.
    assert_eq!(emitter.envelope_li().len(), 0);
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // Steady Suspended recheck emits 0 events.
    let steady_susp = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1350,
      },
    )
    .await
    .expect("steady suspend");
    assert_eq!(steady_susp.check.send_verify_state, VERIFY_SUSPENDED);
    assert!(steady_susp.event_kind.is_none());
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // Recover DNS, but bump epoch right after staging `dns_recovered` -> atomic rollback.
    fx.lookup.set_txt("dkim-key.example.com", &[&fx.dkim_txt]);
    let fence_emitter = EpochBumpEmitter {
      inner: exact_degraded_emitter(fx.tenant_id, "sys/mail/example.com#dns_recovered"),
      kv: fx.kv.clone(),
      bump_to: Cell::new(Some(2)),
    };
    let rb_err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &fence_emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1400,
      },
    )
    .await
    .expect_err("epoch bump must abort recover txn");
    assert!(rb_err.to_string().contains("stale epoch"));
    assert_eq!(
      read_persisted_state(&fx.rel, fx.tenant_id, fx.domain_id).await,
      Some(VERIFY_SUSPENDED)
    );
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // Retry cleanly -> both VERIFY_VERIFIED and `dns_recovered` outbox row commit together.
    let rec = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1500,
      },
    )
    .await
    .expect("recover commit");
    assert_eq!(rec.check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(rec.event_kind, Some("dns_recovered"));
    assert_eq!(
      read_persisted_state(&fx.rel, fx.tenant_id, fx.domain_id).await,
      Some(VERIFY_VERIFIED)
    );
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 1);
    assert_eq!(emitter.envelope_li()[0].source_path, "sys/mail/example.com");
  }));
}

#[test]
fn dkim_verify_rejects_missing_keyring_and_tamper_and_supports_rotation() {
  use common::{TestDkimKeyRow, TestDkimKeyRowKey};
  block_on(Box::pin(async {
    let mut fx = fixture().await;
    let err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default(),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect_err("empty keyring must fail closed");
    assert!(matches!(err, Error::Crypto));

    let wrong_ver = DkimKeyring::with_key(2, [0x66_u8; 32]);
    let err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default().with_dkim_keyring(wrong_ver),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 101,
      },
    )
    .await
    .expect_err("missing key version must fail closed");
    assert!(matches!(err, Error::Crypto));

    // Rotating keyring to v2 continues reading v1 ciphertext by enc_key_ver.
    fx.keyring.insert(2, [0x77_u8; 32]);
    let report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default().with_dkim_keyring(fx.keyring.clone()),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 102,
      },
    )
    .await
    .expect("rotated keyring reads v1");
    assert!(report.check.dkim_s1_ok);

    // 1-bit tamper on stored enc_secret must fail AEAD authentication with Error::Crypto.
    let mut txn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestDkimKeyRow::TABLE,
      )
      .await
      .expect("begin dkim");
    let mut row = TestDkimKeyRow::get(
      &txn,
      &TestDkimKeyRowKey {
        tenant_id: fx.tenant_id.get(),
        domain_id: fx.domain_id,
        slot: 0,
      },
    )
    .await
    .expect("get dkim")
    .expect("dkim exists");
    let last = row.enc_secret.len() - 1;
    row.enc_secret[last] ^= 0x01;
    TestDkimKeyRow::put(&mut txn, &row)
      .await
      .expect("put tampered dkim");
    txn.commit().await.expect("commit tampered");

    let err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default().with_dkim_keyring(fx.keyring),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 103,
      },
    )
    .await
    .expect_err("1-bit tamper must fail closed");
    assert!(matches!(err, Error::Crypto));
  }));
}

#[test]
fn ml15_verify_domain_rejects_multiple_dmarc_txt_and_allows_unrelated_txt() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    let cfg = VerifyConfig::default().with_dkim_keyring(fx.keyring.clone());

    // Unrelated TXT alongside a single valid v=DMARC1 record must still pass.
    fx.lookup
      .add_txt("_dmarc.example.com", "v=unrelated; note=ok");
    let ok_report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("single valid dmarc plus unrelated txt passes");
    assert!(ok_report.check.dmarc_ok);
    assert_eq!(ok_report.check.send_verify_state, VERIFY_VERIFIED);

    // Adding a second v=DMARC1 record violates RFC 7489 section 6.6.3 and must fail DMARC check.
    fx.lookup
      .add_txt("_dmarc.example.com", "v=DMARC1; p=reject");
    let multi_report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("duplicate dmarc returns degraded check report");
    assert!(!multi_report.check.dmarc_ok);
    assert_ne!(multi_report.check.last_check_code & DIAG_DMARC, 0);
    assert_eq!(multi_report.check.send_verify_state, VERIFY_DEGRADED);

    // Even when the second v=DMARC1 TXT is malformed alongside one valid record, reject both.
    let fx_mal = fixture().await;
    let cfg_mal = VerifyConfig::default().with_dkim_keyring(fx_mal.keyring.clone());
    fx_mal
      .lookup
      .add_txt("_dmarc.example.com", "v=DMARC1; bogus");
    let mal_report = verify_domain(
      &fx_mal.rel,
      &fx_mal.cols,
      &fx_mal.lookup,
      &NoopVerifyEmitter,
      &cfg_mal,
      VerifyReq {
        tenant_id: fx_mal.tenant_id,
        domain_id: fx_mal.domain_id,
        now_ms: 300,
      },
    )
    .await
    .expect("valid + malformed multiple dmarc returns failed check");
    assert!(!mal_report.check.dmarc_ok);
    assert_ne!(mal_report.check.last_check_code & DIAG_DMARC, 0);
    assert_eq!(mal_report.check.send_verify_state, VERIFY_PENDING);
  }));
}

#[test]
fn card01_delegated_cname_enforces_anydb_v1_token_and_base_targets() {
  use common::{FakeLookup, TestCnameBaseRow, TestMailDomainRow, TestMailDomainRowKey};
  block_on(Box::pin(async {
    let fx = fixture().await;
    let slug = anydb_spi_type::cname_slug(fx.domain_id);
    let base_id = 5_u64;

    let mut txn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestCnameBaseRow::TABLE,
      )
      .await
      .expect("begin cname base");
    TestCnameBaseRow::put(
      &mut txn,
      &TestCnameBaseRow {
        base_id,
        tenant_id: fx.tenant_id.get(),
        base_domain_norm: "base.example".to_owned(),
        scope: 0,
        is_root_ptr_base: false,
        ns_verified: true,
        created_ms: 1,
        updated_ms: 1,
      },
    )
    .await
    .expect("put cname base");
    let mut domain = TestMailDomainRow::get(
      &txn,
      &TestMailDomainRowKey {
        tenant_id: fx.tenant_id.get(),
        domain_id: fx.domain_id,
      },
    )
    .await
    .expect("get domain")
    .expect("domain exists");
    domain.cname_base_id = base_id;
    TestMailDomainRow::put(&mut txn, &domain)
      .await
      .expect("put delegated domain");
    txn.commit().await.expect("commit delegation");

    // Delegated contract: prefixed ownership token, CNAME targets under mail_cname_base,
    // SPF include:_spf.<base> and MX mx.<base>.
    let lookup = FakeLookup::new();
    lookup.add_txt(
      "_anydb-verify.example.com",
      &format!("AnyDB-V1={}", fx.token_hex.to_ascii_uppercase()),
    );
    let dkim_host = format!("s1.{slug}.dkim.base.example");
    lookup.add_cname("s1._domainkey.example.com", &dkim_host);
    lookup.add_txt(&dkim_host, &fx.dkim_txt);
    lookup.add_cname("b.example.com", &format!("{slug}.rp.base.example"));
    lookup.add_txt("_spf.example.com", "v=spf1 include:_spf.base.example -all");
    lookup.add_txt("_spf.base.example", "v=spf1 ip4:198.51.100.10 -all");
    lookup.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
    lookup.add_mx("example.com", "mx.base.example");

    let cfg = VerifyConfig::default().with_dkim_keyring(fx.keyring.clone());
    let report = verify_domain(
      &fx.rel,
      &fx.cols,
      &lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("delegated verify");
    assert_eq!(report.check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(report.check.recv_verify_state, VERIFY_VERIFIED);
    assert_eq!(report.check.last_check_code, 0);
    assert!(report.check.ownership_ok);
    assert!(report.check.dkim_s1_ok);
    assert!(report.check.rp_ok);
    assert!(report.check.spf_ok);
    assert!(report.check.mx_ok);

    // Any CNAME target or base reference outside mail_cname_base must fail its check.
    let broken = FakeLookup::new();
    broken.add_txt("_anydb-verify.example.com", &fx.token_hex);
    broken.add_cname("s1._domainkey.example.com", "s1.wrong.example");
    broken.add_txt("s1.wrong.example", &fx.dkim_txt);
    broken.add_cname("b.example.com", "wrong.rp.example");
    broken.add_txt("_spf.example.com", "v=spf1 -all");
    broken.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
    broken.add_mx("example.com", "mx.wrong.example");

    let broken_report = verify_domain(
      &fx.rel,
      &fx.cols,
      &broken,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("broken delegated verify");
    assert_eq!(broken_report.check.send_verify_state, VERIFY_DEGRADED);
    assert_eq!(broken_report.check.recv_verify_state, VERIFY_DEGRADED);
    assert!(broken_report.check.ownership_ok);
    assert!(broken_report.check.dmarc_ok);
    assert!(!broken_report.check.dkim_s1_ok);
    assert!(!broken_report.check.rp_ok);
    assert!(!broken_report.check.spf_ok);
    assert!(!broken_report.check.mx_ok);
    assert_ne!(
      broken_report.check.last_check_code & anydb_dns_verify::DIAG_DKIM,
      0
    );
    assert_ne!(
      broken_report.check.last_check_code & anydb_dns_verify::DIAG_RP,
      0
    );
    assert_ne!(broken_report.check.last_check_code & DIAG_SPF, 0);
    assert_ne!(
      broken_report.check.last_check_code & anydb_dns_verify::DIAG_MX,
      0
    );
  }));
}

#[test]
fn cli_accepts_config_flag_and_positional_path_and_rejects_missing_explicit_file() {
  let stamp = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or(0);
  let dir = env::temp_dir().join(format!("anydb-dns-verify-cli-{}-{stamp}", process::id()));
  fs::create_dir_all(&dir).expect("create temp dir");

  let valid_path = dir.join("dns-verify.nt");
  fs::write(&valid_path, "max_fail_cnt: 5\n").expect("write valid config");

  let bad_path = dir.join("invalid.nt");
  fs::write(&bad_path, "max_fail_cnt: 0\n").expect("write invalid config");

  let missing_path = dir.join("missing.nt");
  let bin = env!("CARGO_BIN_EXE_anydb-dns-verify");
  let eq_flag = format!("--config={}", valid_path.display());

  for args in [
    vec![String::from("--config"), valid_path.display().to_string()],
    vec![eq_flag],
    vec![valid_path.display().to_string()],
  ] {
    let out = Command::new(bin).args(&args).output().expect("run cli");
    assert!(
      out.status.success(),
      "expected success for {args:?}, stderr: {}",
      String::from_utf8_lossy(&out.stderr)
    );
  }

  for args in [
    vec![String::from("--config"), missing_path.display().to_string()],
    vec![missing_path.display().to_string()],
    vec![String::from("--config"), bad_path.display().to_string()],
    vec![String::from("--config")],
    vec![String::from("--unknown")],
  ] {
    let out = Command::new(bin).args(&args).output().expect("run bad cli");
    assert!(
      !out.status.success(),
      "expected failure for {args:?}, got success"
    );
    assert!(
      !out.stderr.is_empty(),
      "expected error diagnostic on stderr for {args:?}"
    );
  }

  let _ = fs::remove_dir_all(&dir);
}
