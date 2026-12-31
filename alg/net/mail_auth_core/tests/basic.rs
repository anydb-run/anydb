#[cfg(all(feature = "send", feature = "verify"))]
mod dkim_test {
  use mail_auth_core::{
    DkimAlg, DkimCanon, DkimKey, DkimPublicKey, DkimSignature, DkimSigner, Error, RSA_PQ_LEN,
    RsaKeyPair, ed25519_from_seed, rsa_pq_from_bytes, rsa_pq_to_bytes, verify_dkim_msg,
    verify_dkim_raw, verify_dkim_signature, verify_dkim_txt,
  };

  const SAMPLE_MSG: &[u8] = b"From: alice@example.com\r\n\
To: bob@example.org\r\n\
Subject: Greeting  \t  World\r\n\
Date: Mon, 22 Dec 2026 06:00:00 +0000\r\n\
\r\n\
Hello   DKIM!   \r\n\
\r\n\r\n";

  #[test]
  fn rsa_pq_roundtrip_sign_and_verify() {
    let key_a = RsaKeyPair::from_seed([11u8; 32]).unwrap();
    let key_b = RsaKeyPair::from_seed([11u8; 32]).unwrap();
    let pq_a = rsa_pq_to_bytes(&key_a).unwrap();
    let pq_b = rsa_pq_to_bytes(&key_b).unwrap();
    assert_eq!(pq_a.len(), RSA_PQ_LEN);
    assert_eq!(pq_a, pq_b, "seeded RSA keygen must be deterministic");

    let restored = rsa_pq_from_bytes(&pq_a).unwrap();
    let spki_der = restored.public_key_der().unwrap();
    let txt = restored.dkim_txt_value().unwrap();
    assert!(txt.starts_with("v=DKIM1; k=rsa; p="));
    assert_eq!(txt, key_a.dkim_txt_value().unwrap());

    let signer = DkimSigner::new("example.com", "sel1", DkimKey::Rsa(restored))
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed)
      .with_timestamp(1_766_383_200);
    let sig_hdr = signer.sign(SAMPLE_MSG).unwrap();

    let mut signed_msg = format!("{sig_hdr}\r\n").into_bytes();
    signed_msg.extend_from_slice(SAMPLE_MSG);

    let parsed = DkimSignature::parse(&sig_hdr).unwrap();
    assert_eq!(parsed.alg, DkimAlg::Rsa2048Sha256);
    assert_eq!(parsed.domain, "example.com");
    assert_eq!(parsed.selector, "sel1");
    assert_eq!(parsed.timestamp, Some(1_766_383_200));

    verify_dkim_msg(&signed_msg, &txt).unwrap();
    verify_dkim_txt(&signed_msg, &parsed, &txt).unwrap();
    verify_dkim_raw(&signed_msg, &parsed, &spki_der).unwrap();

    // Tampered body must fail body hash check.
    let mut bad_body = signed_msg.clone();
    bad_body.extend_from_slice(b"tampered\r\n");
    assert_eq!(
      verify_dkim_msg(&bad_body, &txt),
      Err(Error::BodyHashMismatch)
    );

    // Tampered header must fail signature verification.
    let bad_hdr = String::from_utf8(signed_msg)
      .unwrap()
      .replace("Greeting", "Forged");
    assert_eq!(
      verify_dkim_msg(bad_hdr.as_bytes(), &txt),
      Err(Error::SignatureMismatch)
    );
  }

  #[test]
  fn rsa_pq_rejects_invalid_primes() {
    let mut zero = [0u8; RSA_PQ_LEN];
    assert_eq!(
      rsa_pq_from_bytes(&zero).unwrap_err(),
      Error::InvalidRsaPrime
    );

    // Even primes are rejected immediately.
    zero[0] = 0x80;
    zero[128] = 0x80;
    assert_eq!(
      rsa_pq_from_bytes(&zero).unwrap_err(),
      Error::InvalidRsaPrime
    );

    // Equal odd primes are rejected.
    let mut eq_prime = [0u8; RSA_PQ_LEN];
    eq_prime[0] = 0xc0;
    eq_prime[127] = 1;
    eq_prime[128] = 0xc0;
    eq_prime[255] = 1;
    assert_eq!(
      rsa_pq_from_bytes(&eq_prime).unwrap_err(),
      Error::InvalidRsaPrime
    );
  }

  #[test]
  fn ed25519_sign_and_verify_roundtrip() {
    let seed = [99u8; 32];
    let key = ed25519_from_seed(&seed);
    assert_eq!(key.to_seed(), seed);
    let raw_pk = key.public_key_bytes();
    let txt = key.dkim_txt_value();
    assert!(txt.starts_with("v=DKIM1; k=ed25519; p="));

    let signer = DkimSigner::new("example.org", "ed25519", DkimKey::Ed25519(key))
      .with_canon(DkimCanon::Simple, DkimCanon::Simple);
    let sig_hdr = signer.sign(SAMPLE_MSG).unwrap();

    let mut signed_msg = format!("{sig_hdr}\r\n").into_bytes();
    signed_msg.extend_from_slice(SAMPLE_MSG);

    let parsed = DkimSignature::parse(&sig_hdr).unwrap();
    assert_eq!(parsed.alg, DkimAlg::Ed25519Sha256);
    assert_eq!(parsed.header_canon, DkimCanon::Simple);
    assert_eq!(parsed.body_canon, DkimCanon::Simple);

    let pk = DkimPublicKey::parse_txt(&txt).unwrap();
    verify_dkim_signature(&signed_msg, &parsed, &pk).unwrap();
    verify_dkim_raw(&signed_msg, &parsed, &raw_pk).unwrap();

    // Wrong Ed25519 key must fail signature verification.
    let other_txt = ed25519_from_seed(&[1u8; 32]).dkim_txt_value();
    assert_eq!(
      verify_dkim_txt(&signed_msg, &parsed, &other_txt),
      Err(Error::SignatureMismatch)
    );
  }

  #[test]
  fn dkim_folded_header_and_duplicate_header_selection() {
    let msg = b"From: alice@example.com\r\n\
Subject: First\r\n\
Subject: Second\r\n\
\r\n\
Body\r\n";
    let key = ed25519_from_seed(&[5u8; 32]);
    let txt = key.dkim_txt_value();
    let signer = DkimSigner::new("example.com", "s2", DkimKey::Ed25519(key))
      .with_header_li(["from", "subject", "subject"]);
    let sig_hdr = signer.sign(msg).unwrap();

    // Fold the DKIM-Signature header across lines as MTAs commonly do.
    let folded = sig_hdr.replace("; bh=", ";\r\n bh=");
    let mut full = format!("{folded}\r\n").into_bytes();
    full.extend_from_slice(msg);

    let parsed = DkimSignature::parse(&folded).unwrap();
    verify_dkim_txt(&full, &parsed, &txt).unwrap();
    verify_dkim_msg(&full, &txt).unwrap();

    // Revoked key (`p=`) must be rejected.
    assert_eq!(
      DkimPublicKey::parse_txt("v=DKIM1; k=ed25519; p=").unwrap_err(),
      Error::InvalidPublicKey
    );

    // Duplicate tag must be rejected.
    assert_eq!(
      DkimSignature::parse(
        "DKIM-Signature: v=1; v=1; a=ed25519-sha256; d=a; s=b; h=from; bh=AA==; b=AA=="
      )
      .unwrap_err(),
      Error::InvalidDkimTag
    );
  }
}

#[cfg(feature = "verify")]
mod spf_dmarc_test {
  use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

  use mail_auth_core::{
    DmarcAlignMode, DmarcPolicy, DmarcPolicyAction, Error, SpfDnsAnswer, SpfEval, SpfOutcome,
    SpfQueryKind, SpfStep, check_domain_align, fallback_org_domain,
  };

  fn run_spf(
    ip: IpAddr,
    domain: &str,
    resolver: impl Fn(SpfQueryKind, &str) -> SpfDnsAnswer,
  ) -> SpfOutcome {
    let mut eval = SpfEval::new(ip, domain);
    loop {
      match eval.step() {
        SpfStep::NeedDns { qtype, name } => {
          eval.feed_dns(resolver(qtype, &name));
        }
        SpfStep::Done(outcome) => return outcome,
      }
    }
  }

  #[test]
  fn spf_eleventh_include_returns_perm_error() {
    let ip = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1));
    let outcome = run_spf(ip, "root.example", |qtype, name| {
      assert_eq!(qtype, SpfQueryKind::Txt);
      if name == "root.example" {
        SpfDnsAnswer::Txt(vec![
          "v=spf1 include:i1.ex include:i2.ex include:i3.ex include:i4.ex include:i5.ex \
           include:i6.ex include:i7.ex include:i8.ex include:i9.ex include:i10.ex \
           include:i11.ex -all"
            .to_owned(),
        ])
      } else {
        SpfDnsAnswer::Txt(vec!["v=spf1 ip4:198.51.100.1".to_owned()])
      }
    });
    assert_eq!(outcome, SpfOutcome::PermError);
  }

  #[test]
  fn spf_void_lookup_limit_and_mechanisms() {
    let ip_v4 = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 5));
    let outcome = run_spf(ip_v4, "void.example", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "void.example") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 a:v1.ex a:v2.ex a:v3.ex -all".to_owned()])
      }
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(outcome, SpfOutcome::PermError);

    // Dual-CIDR `a`, `mx`, `ip6`, and `exists` with `%{d}` macro.
    let ip_v6 = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0x42));
    let ok_v6 = run_spf(ip_v6, "v6.example", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "v6.example") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 ip6:2001:db8::/32 -all".to_owned()])
      }
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(ok_v6, SpfOutcome::Pass);

    let mx_pass = run_spf(ip_v4, "mx.example", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "mx.example") => SpfDnsAnswer::Txt(vec!["v=spf1 mx/24 -all".to_owned()]),
      (SpfQueryKind::Mx, "mx.example") => SpfDnsAnswer::MxList(vec!["m1.example".to_owned()]),
      (SpfQueryKind::A, "m1.example") => {
        SpfDnsAnswer::AddrList(vec![IpAddr::V4(Ipv4Addr::new(192, 0, 2, 99))])
      }
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(mx_pass, SpfOutcome::Pass);

    let exists_pass = run_spf(ip_v4, "ex.example", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "ex.example") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 exists:ok.%{d} -all".to_owned()])
      }
      (SpfQueryKind::A, "ok.ex.example") => {
        SpfDnsAnswer::AddrList(vec![IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))])
      }
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(exists_pass, SpfOutcome::Pass);

    let redirect_fail = run_spf(ip_v4, "rd.example", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "rd.example") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 redirect=target.example".to_owned()])
      }
      (SpfQueryKind::Txt, "target.example") => SpfDnsAnswer::Txt(vec!["v=spf1 ~all".to_owned()]),
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(redirect_fail, SpfOutcome::SoftFail);

    let none_res = run_spf(ip_v4, "missing.example", |_, _| SpfDnsAnswer::NotFound);
    assert_eq!(none_res, SpfOutcome::None);

    let dup_res = run_spf(ip_v4, "dup.example", |_, _| {
      SpfDnsAnswer::Txt(vec!["v=spf1 -all".to_owned(), "v=spf1 +all".to_owned()])
    });
    assert_eq!(dup_res, SpfOutcome::PermError);
  }

  #[test]
  fn dmarc_alignment_and_malformed_rejection() {
    let policy = DmarcPolicy::parse(
      "v=DMARC1; p=reject; sp=quarantine; adkim=s; aspf=r; pct=50; \
       rua=mailto:a@example.com,mailto:b@example.com; ruf=mailto:f@example.com",
    )
    .unwrap();
    assert_eq!(policy.policy, DmarcPolicyAction::Reject);
    assert_eq!(policy.subdomain_policy, Some(DmarcPolicyAction::Quarantine));
    assert_eq!(policy.adkim, DmarcAlignMode::Strict);
    assert_eq!(policy.aspf, DmarcAlignMode::Relaxed);
    assert_eq!(policy.pct, 50);
    assert_eq!(policy.rua_li.len(), 2);
    assert_eq!(policy.ruf_li.len(), 1);
    assert!(policy.should_apply_pct(49));
    assert!(!policy.should_apply_pct(50));

    // Strict DKIM fails for parent domain vs subdomain, relaxed SPF passes.
    let res = policy.evaluate_default(
      "mail.example.com",
      &["example.com"],
      Some("sub.example.com"),
      true,
    );
    assert!(!res.dkim_aligned);
    assert!(res.spf_aligned);
    assert!(res.pass);
    assert_eq!(res.disposition, DmarcPolicyAction::None);

    // Neither aligned on subdomain -> apply `sp=quarantine`.
    let fail_sub =
      policy.evaluate_default("mail.example.com", &["other.org"], Some("other.org"), true);
    assert!(!fail_sub.pass);
    assert_eq!(fail_sub.disposition, DmarcPolicyAction::Quarantine);

    // Custom org domain extractor (e.g. multi-label ccTLD `.co.uk`).
    fn custom_org(d: &str) -> &str {
      if d.ends_with(".co.uk") {
        let parts: Vec<&str> = d.split('.').collect();
        let skip = parts.len().saturating_sub(3);
        let prefix_len: usize = parts[..skip].iter().map(|p| p.len() + 1).sum();
        &d[prefix_len..]
      } else {
        fallback_org_domain(d)
      }
    }
    assert!(check_domain_align(
      "a.corp.co.uk",
      "b.corp.co.uk",
      DmarcAlignMode::Relaxed,
      custom_org
    ));
    assert!(!check_domain_align(
      "a.corp.co.uk",
      "b.other.co.uk",
      DmarcAlignMode::Relaxed,
      custom_org
    ));

    // Malformed DMARC records must be rejected.
    assert_eq!(
      DmarcPolicy::parse("").unwrap_err(),
      Error::DmarcInvalidVersion
    );
    assert_eq!(
      DmarcPolicy::parse("p=reject; v=DMARC1").unwrap_err(),
      Error::DmarcInvalidVersion
    );
    assert_eq!(
      DmarcPolicy::parse("v=DMARC2; p=reject").unwrap_err(),
      Error::DmarcInvalidVersion
    );
    assert_eq!(
      DmarcPolicy::parse("v=DMARC1; adkim=r").unwrap_err(),
      Error::DmarcMissingTag
    );
    assert_eq!(
      DmarcPolicy::parse("v=DMARC1; p=reject; p=none").unwrap_err(),
      Error::DmarcDuplicateTag
    );
    assert_eq!(
      DmarcPolicy::parse("v=DMARC1; p=reject; pct=101").unwrap_err(),
      Error::DmarcInvalidValue
    );
    assert_eq!(
      DmarcPolicy::parse("v=DMARC1; p=drop").unwrap_err(),
      Error::DmarcInvalidValue
    );
  }
}
