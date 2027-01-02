//! Integration tests covering ML20 (DMARC RFC 9989 tree walk, DKIM hardening &
//! dual-signing, SPF macro expansion, RFC 8601 Authentication-Results) and
//! ML21 (RFC 8617 ARC chain signing/verification and SRS0/SRS1 rewriting).

#[cfg(all(feature = "send", feature = "verify"))]
mod auth_suite {
  use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

  use mail_auth_core::{
    ArcChainStatus, ArcSealer, AuthResEntry, AuthResMethod, AuthResStatus, DMARC_MAX_TREE_WALK,
    DkimAlg, DkimKey, DkimPublicKey, DkimSignature, DkimSigner, DkimTxtRecord, DkimVerifyOpts,
    DmarcDnsAnswer, DmarcEval, DmarcEvalOutcome, DmarcPolicy, DmarcPolicyAction, DmarcPsd,
    DmarcStep, Error, RsaKeyPair, SpfDnsAnswer, SpfEval, SpfOutcome, SpfQueryKind, SpfStep,
    SrsCodec, ed25519_from_seed, format_auth_results_header, format_pvalue, select_dmarc_txt,
    verify_arc, verify_dkim_all, verify_dkim_msg, verify_dkim_with_opts,
  };
  use rsa::{PrivateKey, pkcs8::EncodePublicKey};

  const MSG: &[u8] = b"From: alice@example.com\r\n\
To: bob@example.org\r\n\
Subject: Dual Auth Test\r\n\
Date: Fri, 25 Dec 2026 02:00:00 +0000\r\n\
\r\n\
Hello world payload.\r\n";

  #[test]
  fn dmarc_rfc9989_tree_walk_psd_np_pct_uri_and_multi_record() {
    // select_dmarc_txt ignores non-DMARC records and rejects duplicates.
    assert_eq!(select_dmarc_txt(&["v=spf1 -all"]).unwrap(), None);
    assert_eq!(
      select_dmarc_txt(&["other", "v=DMARC1; p=reject"]).unwrap(),
      Some("v=DMARC1; p=reject")
    );
    assert_eq!(
      select_dmarc_txt(&["v=DMARC1; p=none", "v=DMARC1; p=reject"]).unwrap_err(),
      Error::DmarcMultipleRecords
    );

    // Invalid URIs rejected; valid mailto with !size accepted.
    assert_eq!(
      DmarcPolicy::parse("v=DMARC1; p=reject; rua=https://evil.test/rep").unwrap_err(),
      Error::DmarcInvalidValue
    );
    assert_eq!(
      DmarcPolicy::parse("v=DMARC1; p=reject; rua=mailto:bad-no-at!10m").unwrap_err(),
      Error::DmarcInvalidValue
    );
    assert_eq!(
      DmarcPolicy::parse("v=DMARC1; p=reject; rua=mailto:dmarc@example.com!0m").unwrap_err(),
      Error::DmarcInvalidValue
    );
    let pol = DmarcPolicy::parse(
      "v=DMARC1; p=reject; sp=quarantine; np=reject; psd=n; t=n; pct=25; \
       rua=mailto:rep@example.com!10m; ruf=mailto:forensic@example.com!512k",
    )
    .unwrap();
    assert_eq!(pol.np_policy, Some(DmarcPolicyAction::Reject));
    assert_eq!(pol.psd, DmarcPsd::No);
    assert!(!pol.testing);
    assert_eq!(pol.rua_li, vec!["mailto:rep@example.com!10m"]);

    // Tree walk across `.co.uk` PSD boundary must NOT align `evil.co.uk` with `victim.co.uk`.
    let mut eval = DmarcEval::new("mail.victim.co.uk", &["evil.co.uk"], None);
    let mut queries = Vec::new();
    let outcome = loop {
      match eval.step() {
        DmarcStep::NeedDns { name } => {
          queries.push(name.clone());
          let ans = match name.as_str() {
            "_dmarc.victim.co.uk" => {
              DmarcDnsAnswer::Txt(vec!["v=DMARC1; p=reject; sp=quarantine;".to_owned()])
            }
            "_dmarc.co.uk" => DmarcDnsAnswer::Txt(vec!["v=DMARC1; p=none; psd=y;".to_owned()]),
            _ => DmarcDnsAnswer::NotFound,
          };
          eval.feed_dns(ans);
        }
        DmarcStep::Done(res) => break res,
      }
    };
    assert_eq!(
      queries,
      vec![
        "_dmarc.mail.victim.co.uk",
        "_dmarc.victim.co.uk",
        "_dmarc.co.uk"
      ]
    );
    match outcome {
      DmarcEvalOutcome::Policy {
        policy_domain,
        org_domain,
        result,
        ..
      } => {
        assert_eq!(policy_domain, "victim.co.uk");
        assert_eq!(org_domain, "victim.co.uk");
        assert!(!result.dkim_aligned);
        assert!(!result.pass);
        assert_eq!(result.disposition, DmarcPolicyAction::Quarantine);
      }
      other => panic!("unexpected outcome: {other:?}"),
    }

    // Valid aligned DKIM under `victim.co.uk` passes.
    let mut eval_ok = DmarcEval::new("mail.victim.co.uk", &["bounce.victim.co.uk"], None);
    let ok_out = loop {
      match eval_ok.step() {
        DmarcStep::NeedDns { name } => {
          let ans = match name.as_str() {
            "_dmarc.victim.co.uk" => DmarcDnsAnswer::Txt(vec!["v=DMARC1; p=reject;".to_owned()]),
            "_dmarc.co.uk" => DmarcDnsAnswer::Txt(vec!["v=DMARC1; p=none; psd=y;".to_owned()]),
            _ => DmarcDnsAnswer::NotFound,
          };
          eval_ok.feed_dns(ans);
        }
        DmarcStep::Done(res) => break res,
      }
    };
    match ok_out {
      DmarcEvalOutcome::Policy { result, .. } => {
        assert!(result.dkim_aligned);
        assert!(result.pass);
        assert_eq!(result.disposition, DmarcPolicyAction::None);
      }
      other => panic!("unexpected outcome: {other:?}"),
    }

    // Tree walk lookup cap is bounded at DMARC_MAX_TREE_WALK (8) queries.
    let deep = "a.b.c.d.e.f.g.h.i.j.example.com";
    let mut deep_eval = DmarcEval::new(deep, &[], None);
    let mut count = 0usize;
    loop {
      match deep_eval.step() {
        DmarcStep::NeedDns { .. } => {
          count += 1;
          deep_eval.feed_dns(DmarcDnsAnswer::NotFound);
        }
        DmarcStep::Done(out) => {
          assert_eq!(out, DmarcEvalOutcome::NoPolicy);
          break;
        }
      }
    }
    assert_eq!(count, DMARC_MAX_TREE_WALK);

    // `np=`, `t=y`, and `pct=` sampling enforcement.
    let mut nx_eval = DmarcEval::new("missing.example.com", &[], None)
      .with_nxdomain(true)
      .with_pct_bucket(24);
    let nx_out = loop {
      match nx_eval.step() {
        DmarcStep::NeedDns { name } => {
          let ans = if name == "_dmarc.example.com" {
            DmarcDnsAnswer::Txt(vec!["v=DMARC1; p=none; np=reject; pct=25;".to_owned()])
          } else {
            DmarcDnsAnswer::NotFound
          };
          nx_eval.feed_dns(ans);
        }
        DmarcStep::Done(out) => break out,
      }
    };
    match nx_out {
      DmarcEvalOutcome::Policy { result, .. } => {
        assert_eq!(result.disposition, DmarcPolicyAction::Reject);
      }
      other => panic!("unexpected outcome: {other:?}"),
    }

    let mut pct_skip = DmarcEval::new("missing.example.com", &[], None)
      .with_nxdomain(true)
      .with_pct_bucket(25);
    let skip_out = loop {
      match pct_skip.step() {
        DmarcStep::NeedDns { name } => {
          let ans = if name == "_dmarc.example.com" {
            DmarcDnsAnswer::Txt(vec!["v=DMARC1; p=none; np=reject; pct=25;".to_owned()])
          } else {
            DmarcDnsAnswer::NotFound
          };
          pct_skip.feed_dns(ans);
        }
        DmarcStep::Done(out) => break out,
      }
    };
    match skip_out {
      DmarcEvalOutcome::Policy { result, .. } => {
        assert_eq!(result.disposition, DmarcPolicyAction::None);
      }
      other => panic!("unexpected outcome: {other:?}"),
    }

    // Invalid local DMARC record stops immediately without falling back to parent domain.
    let mut invalid_eval = DmarcEval::new("sub.example.com", &[], None);
    let mut invalid_queries = Vec::new();
    let invalid_out = loop {
      match invalid_eval.step() {
        DmarcStep::NeedDns { name } => {
          invalid_queries.push(name.clone());
          let ans = match name.as_str() {
            "_dmarc.sub.example.com" => {
              DmarcDnsAnswer::Txt(vec!["v=DMARC1; p=invalid_action".to_owned()])
            }
            "_dmarc.example.com" => DmarcDnsAnswer::Txt(vec!["v=DMARC1; p=reject".to_owned()]),
            _ => DmarcDnsAnswer::NotFound,
          };
          invalid_eval.feed_dns(ans);
        }
        DmarcStep::Done(out) => break out,
      }
    };
    assert_eq!(invalid_queries, vec!["_dmarc.sub.example.com"]);
    assert_eq!(
      invalid_out,
      DmarcEvalOutcome::InvalidRecord(Error::DmarcInvalidValue)
    );
  }

  #[test]
  fn dkim_hardening_dual_signing_fold_oversign_weak_key_and_tag_checks() {
    let rsa_key = RsaKeyPair::from_seed([7u8; 32]).unwrap();
    let rsa_txt = rsa_key.dkim_txt_value().unwrap();
    let ed_key = ed25519_from_seed(&[9u8; 32]);
    let ed_txt = ed_key.dkim_txt_value();

    let rsa_sig_hdr = DkimSigner::new("example.com", "rsa1", DkimKey::Rsa(rsa_key))
      .with_timestamp(1_700_000_000)
      .with_expire(1_700_086_400)
      .sign(MSG)
      .unwrap();
    let ed_sig_hdr = DkimSigner::new("example.com", "ed1", DkimKey::Ed25519(ed_key))
      .with_timestamp(1_700_000_000)
      .with_expire(1_700_086_400)
      .sign(MSG)
      .unwrap();

    // Every emitted DKIM-Signature physical line must stay <= 78 octets.
    for hdr in [&rsa_sig_hdr, &ed_sig_hdr] {
      for line in hdr.split("\r\n") {
        assert!(
          line.len() <= 78,
          "line exceeds 78 bytes ({}): {line}",
          line.len()
        );
      }
    }

    let mut dual_msg = format!("{ed_sig_hdr}\r\n{rsa_sig_hdr}\r\n").into_bytes();
    dual_msg.extend_from_slice(MSG);

    let opts = DkimVerifyOpts {
      now_unix_sec: Some(1_700_000_100),
      ..DkimVerifyOpts::default()
    };
    let checks = verify_dkim_all(&dual_msg, &opts, |dom, sel| {
      assert_eq!(dom, "example.com");
      match sel {
        "rsa1" => Ok(rsa_txt.clone()),
        "ed1" => Ok(ed_txt.clone()),
        _ => Err(Error::InvalidPublicKey),
      }
    });
    assert_eq!(checks.len(), 2);
    assert!(checks.iter().all(|c| c.result.is_ok() && !c.testing));

    // Public key TXT record with `t=y` surfaces `testing == true` on DkimSigCheck.
    let testing_checks = verify_dkim_all(&dual_msg, &opts, |dom, sel| {
      assert_eq!(dom, "example.com");
      match sel {
        "rsa1" => Ok(format!("{rsa_txt}; t=y")),
        "ed1" => Ok(ed_txt.clone()),
        _ => Err(Error::InvalidPublicKey),
      }
    });
    assert_eq!(testing_checks.len(), 2);
    assert!(testing_checks.iter().all(|c| c.result.is_ok()));
    assert!(!testing_checks[0].testing);
    assert!(testing_checks[1].testing);

    // Oversigning From: injecting a second From: header breaks verification.
    let mut injected_from = format!("{ed_sig_hdr}\r\nFrom: attacker@evil.com\r\n").into_bytes();
    injected_from.extend_from_slice(MSG);
    assert_eq!(
      verify_dkim_msg(&injected_from, &ed_txt),
      Err(Error::SignatureMismatch)
    );

    // Expired signature (`now > x`) must fail.
    let expired_opts = DkimVerifyOpts {
      now_unix_sec: Some(1_700_086_401),
      ..DkimVerifyOpts::default()
    };
    let parsed_ed = DkimSignature::parse(&ed_sig_hdr).unwrap();
    let rec_ed = DkimTxtRecord::parse_txt(&ed_txt).unwrap();
    assert_eq!(
      verify_dkim_with_opts(&dual_msg, &parsed_ed, &rec_ed, &expired_opts),
      Err(Error::SignatureExpired)
    );

    // `v=1` must appear first.
    assert_eq!(
      DkimSignature::parse(
        "DKIM-Signature: a=ed25519-sha256; v=1; d=example.com; s=ed1; h=from; bh=AA==; b=AA=="
      )
      .unwrap_err(),
      Error::InvalidDkimTag
    );

    // Duplicate TXT tag rejected.
    assert_eq!(
      DkimTxtRecord::parse_txt("v=DKIM1; k=ed25519; k=rsa; p=AAAA").unwrap_err(),
      Error::InvalidPublicKey
    );

    // `l=` truncation and over-length checks.
    let body_trunc_hdr = DkimSigner::new(
      "example.com",
      "ed1",
      DkimKey::Ed25519(ed25519_from_seed(&[9u8; 32])),
    )
    .with_body_limit(5)
    .sign(MSG)
    .unwrap();
    let mut trunc_msg = format!("{body_trunc_hdr}\r\n").into_bytes();
    trunc_msg.extend_from_slice(MSG);
    let parsed_trunc = DkimSignature::parse(&body_trunc_hdr).unwrap();
    assert_eq!(
      verify_dkim_with_opts(&trunc_msg, &parsed_trunc, &rec_ed, &opts),
      Ok(())
    );
    let strict_opts = DkimVerifyOpts {
      reject_body_truncation: true,
      ..opts
    };
    assert_eq!(
      verify_dkim_with_opts(&trunc_msg, &parsed_trunc, &rec_ed, &strict_opts),
      Err(Error::BodyLimitInvalid)
    );
    // `l=` larger than actual body must always fail.
    let mut shortened_msg = format!("{body_trunc_hdr}\r\n").into_bytes();
    shortened_msg.extend_from_slice(b"From: alice@example.com\r\n\r\nhi");
    assert_eq!(
      verify_dkim_with_opts(&shortened_msg, &parsed_trunc, &rec_ed, &opts),
      Err(Error::BodyLimitInvalid)
    );

    // `i=` vs `d=` and `t=s` strict alignment check.
    let mut custom_hdr =
      ed_sig_hdr.replace("; d=example.com;", "; d=example.com; i=u@sub.example.com;");
    // Re-sign manually using canon is skipped if only checking pre-crypto tag constraint:
    let parsed_i = DkimSignature::parse(&custom_hdr).unwrap();
    let strict_rec = DkimTxtRecord::parse_txt(&format!("{ed_txt}; t=s")).unwrap();
    assert_eq!(
      verify_dkim_with_opts(&dual_msg, &parsed_i, &strict_rec, &opts),
      Err(Error::IdentityMismatch)
    );
    custom_hdr = ed_sig_hdr.replace("; d=example.com;", "; d=example.com; i=u@other.org;");
    let parsed_other_i = DkimSignature::parse(&custom_hdr).unwrap();
    assert_eq!(
      verify_dkim_with_opts(&dual_msg, &parsed_other_i, &rec_ed, &opts),
      Err(Error::IdentityMismatch)
    );

    // Weak RSA-512 SPKI DER rejected during parsing (`rsa` rejects < 1024-bit modulus).
    let mut weak_512_der = vec![
      0x30, 0x5c, 0x30, 0x0d, 0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01,
      0x05, 0x00, 0x03, 0x4b, 0x00, 0x30, 0x48, 0x02, 0x41, 0x00,
    ];
    let mut n_512 = [0xa5u8; 64];
    n_512[0] |= 0x80;
    n_512[63] |= 0x01;
    weak_512_der.extend_from_slice(&n_512);
    weak_512_der.extend_from_slice(&[0x02, 0x03, 0x01, 0x00, 0x01]);
    assert!(matches!(
      DkimPublicKey::from_raw(DkimAlg::Rsa2048Sha256, &weak_512_der),
      Err(Error::WeakKey | Error::InvalidPublicKey)
    ));

    // Weak RSA-1024 key rejected when `min_rsa_bits = 2048` (default strict policy).
    use rand_chacha::{ChaCha20Rng, rand_core::SeedableRng};
    let mut rng = ChaCha20Rng::from_seed([3u8; 32]);
    let weak_1024 = PrivateKey::new(&mut rng, 1024).unwrap();
    let weak_1024_der = weak_1024.to_public_key().to_public_key_der().unwrap();
    let pk_1024 =
      DkimPublicKey::from_raw(DkimAlg::Rsa2048Sha256, weak_1024_der.as_bytes()).unwrap();
    let parsed_rsa = DkimSignature::parse(&rsa_sig_hdr).unwrap();
    assert_eq!(
      verify_dkim_with_opts(
        &dual_msg,
        &parsed_rsa,
        &DkimTxtRecord {
          pub_key: pk_1024,
          testing: false,
          strict_domain: false,
        },
        &opts
      ),
      Err(Error::WeakKey)
    );
  }

  #[test]
  fn spf_macro_ir_and_digit_truncation_expand_per_rfc7208() {
    let ip4 = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 3));
    let mut spf = SpfEval::new(ip4, "mail.example.org")
      .with_helo("mta.example.org")
      .with_sender("alice@mail.example.org");
    let first = spf.step();
    assert_eq!(
      first,
      SpfStep::NeedDns {
        qtype: SpfQueryKind::Txt,
        name: "mail.example.org".to_owned(),
      }
    );
    spf.feed_dns(SpfDnsAnswer::Txt(vec![
      "v=spf1 exists:%{ir}.%{v}._spf.%{d2} exists:%{i2}.%{d2r}._spf.test -all".to_owned(),
    ]));
    assert_eq!(
      spf.step(),
      SpfStep::NeedDns {
        qtype: SpfQueryKind::A,
        name: "3.2.0.192.in-addr._spf.example.org".to_owned(),
      }
    );
    spf.feed_dns(SpfDnsAnswer::NotFound);
    assert_eq!(
      spf.step(),
      SpfStep::NeedDns {
        qtype: SpfQueryKind::A,
        name: "2.3.example.mail._spf.test".to_owned(),
      }
    );
    spf.feed_dns(SpfDnsAnswer::AddrList(vec![IpAddr::V4(
      Ipv4Addr::LOCALHOST,
    )]));
    assert_eq!(spf.step(), SpfStep::Done(SpfOutcome::Pass));

    // IPv6 nibble expansion for `%{ir}.%{v}`.
    let ip6 = IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 1));
    let mut spf6 = SpfEval::new(ip6, "example.org");
    let _ = spf6.step();
    spf6.feed_dns(SpfDnsAnswer::Txt(vec![
      "v=spf1 exists:%{i2r}.%{v}._spf.example.org -all".to_owned(),
    ]));
    assert_eq!(
      spf6.step(),
      SpfStep::NeedDns {
        qtype: SpfQueryKind::A,
        // Last two reversed nibbles of `2001:...` after reversing 32 nibbles are `0.2`.
        name: "0.2.ip6._spf.example.org".to_owned(),
      }
    );
  }

  #[test]
  fn auth_results_rfc8601_escapes_pvalues_and_strips_crlf() {
    assert_eq!(format_pvalue("example.com"), "example.com");
    assert_eq!(format_pvalue("alice@example.com"), "\"alice@example.com\"");
    assert_eq!(
      format_pvalue("bad\";\r\nSubject: injected\\"),
      "\"bad\\\";Subject: injected\\\\\""
    );

    let hdr = format_auth_results_header(
      "mx1.example.org",
      &[
        AuthResEntry::new(AuthResMethod::Spf, AuthResStatus::Pass).with_prop(
          "smtp",
          "mailfrom",
          "alice@example.com",
        ),
        AuthResEntry::new(AuthResMethod::Dkim, AuthResStatus::Pass)
          .with_prop("header", "d", "example.com")
          .with_prop("header", "s", "ed1"),
        AuthResEntry::new(AuthResMethod::Dmarc, AuthResStatus::Pass)
          .with_reason("aligned \"strict\"\\ok")
          .with_prop("header", "from", "example.com"),
      ],
    );
    assert!(hdr.starts_with("Authentication-Results: mx1.example.org;"));
    assert!(hdr.contains("spf=pass smtp.mailfrom=\"alice@example.com\""));
    assert!(hdr.contains("reason=\"aligned \\\"strict\\\"\\\\ok\""));
  }

  #[test]
  fn arc_multi_hop_chain_passes_and_detects_breakage() {
    let rsa_k1 = RsaKeyPair::from_seed([11u8; 32]).unwrap();
    let rsa_txt1 = rsa_k1.dkim_txt_value().unwrap();
    let ed_k2 = ed25519_from_seed(&[22u8; 32]);
    let ed_txt2 = ed_k2.dkim_txt_value();
    let rsa_k3 = RsaKeyPair::from_seed([33u8; 32]).unwrap();
    let rsa_txt3 = rsa_k3.dkim_txt_value().unwrap();

    let resolver = |dom: &str, sel: &str| match (dom, sel) {
      ("hop1.example", "s1") => Ok(rsa_txt1.clone()),
      ("hop2.example", "s2") => Ok(ed_txt2.clone()),
      ("hop3.example", "s3") => Ok(rsa_txt3.clone()),
      _ => Err(Error::InvalidPublicKey),
    };

    // Unsealed message yields `None`.
    assert_eq!(verify_arc(MSG, resolver).unwrap(), ArcChainStatus::None);

    // Hop 1 (RSA-2048) -> cv=none.
    let s1 = ArcSealer::new("hop1.example", "s1", DkimKey::Rsa(rsa_k1))
      .with_timestamp(1_700_000_001)
      .seal(
        MSG,
        "mx1.hop1.example",
        &[AuthResEntry::new(AuthResMethod::Spf, AuthResStatus::Pass)],
        ArcChainStatus::None,
      )
      .unwrap();
    assert_eq!(s1.instance, 1);
    assert!(s1.seal.contains("cv=none"));
    let msg1 = s1.prepend_to(MSG);
    assert_eq!(verify_arc(&msg1, resolver).unwrap(), ArcChainStatus::Pass);

    // Hop 2 (Ed25519) -> cv=pass.
    let st2 = verify_arc(&msg1, resolver).unwrap();
    let s2 = ArcSealer::new("hop2.example", "s2", DkimKey::Ed25519(ed_k2))
      .with_timestamp(1_700_000_002)
      .seal(
        &msg1,
        "mx2.hop2.example",
        &[AuthResEntry::new(AuthResMethod::Arc, AuthResStatus::Pass)],
        st2,
      )
      .unwrap();
    assert_eq!(s2.instance, 2);
    assert!(s2.seal.contains("cv=pass"));
    let msg2 = s2.prepend_to(&msg1);
    assert_eq!(verify_arc(&msg2, resolver).unwrap(), ArcChainStatus::Pass);

    // Hop 3 (RSA-2048) -> cv=pass.
    let st3 = verify_arc(&msg2, resolver).unwrap();
    let s3 = ArcSealer::new("hop3.example", "s3", DkimKey::Rsa(rsa_k3.clone()))
      .with_timestamp(1_700_000_003)
      .seal(
        &msg2,
        "mx3.hop3.example",
        &[AuthResEntry::new(AuthResMethod::Arc, AuthResStatus::Pass)],
        st3,
      )
      .unwrap();
    assert_eq!(s3.instance, 3);
    let msg3 = s3.prepend_to(&msg2);
    assert_eq!(verify_arc(&msg3, resolver).unwrap(), ArcChainStatus::Pass);

    // Tamper body -> latest AMS fails -> verify_arc returns Fail.
    let mut bad_body = msg3.clone();
    bad_body.extend_from_slice(b"Injected footer.\r\n");
    assert_eq!(
      verify_arc(&bad_body, resolver).unwrap(),
      ArcChainStatus::Fail
    );

    // Sealing after broken chain records cv=fail and keeps chain status Fail.
    let st_broken = verify_arc(&bad_body, resolver).unwrap();
    assert_eq!(st_broken, ArcChainStatus::Fail);
    let s4 = ArcSealer::new("hop3.example", "s3", DkimKey::Rsa(rsa_k3))
      .seal(
        &bad_body,
        "mx3.hop3.example",
        &[AuthResEntry::new(AuthResMethod::Arc, AuthResStatus::Fail)],
        st_broken,
      )
      .unwrap();
    assert!(s4.seal.contains("cv=fail"));
    let msg4 = s4.prepend_to(&bad_body);
    assert_eq!(verify_arc(&msg4, resolver).unwrap(), ArcChainStatus::Fail);
  }

  #[test]
  fn srs0_and_srs1_roundtrip_tamper_expiry_and_length_bounds() {
    let day = 86_400u64;
    let now = 20_500 * day;
    let codec = SrsCodec::new(b"primary-srs-secret-32-bytes-key!").unwrap();

    // Non-SRS bounce returns Ok(None).
    assert_eq!(codec.reverse("alice@example.com", now, 21).unwrap(), None);

    // SRS0 forward + reverse.
    let srs0 = codec.forward("alice@example.com", "fwd1.org", now).unwrap();
    assert!(srs0.starts_with("SRS0="));
    assert!(srs0.ends_with("@fwd1.org"));
    assert_eq!(
      codec.reverse(&srs0, now + 5 * day, 21).unwrap(),
      Some("alice@example.com".to_owned())
    );

    // Tampered hash rejected.
    let mut bytes = srs0.clone().into_bytes();
    bytes[5] = if bytes[5] == b'A' { b'B' } else { b'A' };
    let tampered = String::from_utf8(bytes).unwrap();
    assert!(matches!(
      codec.reverse(&tampered, now, 21),
      Err(Error::SrsInvalid(_))
    ));

    // Expired timestamp rejected.
    assert!(matches!(
      codec.reverse(&srs0, now + 22 * day, 21),
      Err(Error::SrsInvalid(_))
    ));

    // SRS1 second-hop rewrite and reverse back to hop1 SRS0.
    let codec2 = SrsCodec::new(b"hop2-secret-key-0000000000000000").unwrap();
    let srs1 = codec2.forward(&srs0, "fwd2.net", now).unwrap();
    assert!(srs1.starts_with("SRS1="));
    assert!(srs1.ends_with("@fwd2.net"));
    assert_eq!(codec2.reverse(&srs1, now, 21).unwrap(), Some(srs0.clone()));

    // Key rotation supports reversing older tags using previous secret.
    let rotated = SrsCodec::new(b"new-rotated-secret-0000000000000")
      .unwrap()
      .with_previous_secrets(&[b"primary-srs-secret-32-bytes-key!"]);
    assert_eq!(
      rotated.reverse(&srs0, now + day, 21).unwrap(),
      Some("alice@example.com".to_owned())
    );

    // RFC 5321 64-octet local-part limit enforced.
    let long_sender = format!("{}@verylongdomainname.example.org", "x".repeat(40));
    assert!(matches!(
      codec.forward(&long_sender, "fwd1.org", now),
      Err(Error::SrsInvalid(_))
    ));
  }

  #[test]
  fn gv6_16_spf_mx_limit_and_macro_bounds() {
    let ip = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10));

    // > 10 MX hosts must fail with PermError per RFC 7208 section 4.6.4.
    let mut spf_over = SpfEval::new(ip, "example.com");
    assert_eq!(
      spf_over.step(),
      SpfStep::NeedDns {
        qtype: SpfQueryKind::Txt,
        name: "example.com".to_owned(),
      }
    );
    spf_over.feed_dns(SpfDnsAnswer::Txt(vec!["v=spf1 mx -all".to_owned()]));
    assert_eq!(
      spf_over.step(),
      SpfStep::NeedDns {
        qtype: SpfQueryKind::Mx,
        name: "example.com".to_owned(),
      }
    );
    let mx_11: Vec<String> = (1..=11).map(|i| format!("mx{i}.example.com")).collect();
    spf_over.feed_dns(SpfDnsAnswer::MxList(mx_11));
    assert_eq!(spf_over.step(), SpfStep::Done(SpfOutcome::PermError));

    // Exactly 10 MX hosts must proceed cleanly to A/AAAA lookup and Pass on match.
    let mut spf_10 = SpfEval::new(ip, "example.com");
    assert_eq!(
      spf_10.step(),
      SpfStep::NeedDns {
        qtype: SpfQueryKind::Txt,
        name: "example.com".to_owned(),
      }
    );
    spf_10.feed_dns(SpfDnsAnswer::Txt(vec!["v=spf1 mx -all".to_owned()]));
    assert_eq!(
      spf_10.step(),
      SpfStep::NeedDns {
        qtype: SpfQueryKind::Mx,
        name: "example.com".to_owned(),
      }
    );
    let mx_10: Vec<String> = (1..=10).map(|i| format!("mx{i}.example.com")).collect();
    spf_10.feed_dns(SpfDnsAnswer::MxList(mx_10));
    for i in 1..=9 {
      assert_eq!(
        spf_10.step(),
        SpfStep::NeedDns {
          qtype: SpfQueryKind::A,
          name: format!("mx{i}.example.com"),
        }
      );
      // Return a non-matching non-empty A record so RFC 7208 void-lookup limit (2) is not tripped.
      let other_ip = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 100 + i as u8));
      spf_10.feed_dns(SpfDnsAnswer::AddrList(vec![other_ip]));
    }
    assert_eq!(
      spf_10.step(),
      SpfStep::NeedDns {
        qtype: SpfQueryKind::A,
        name: "mx10.example.com".to_owned(),
      }
    );
    spf_10.feed_dns(SpfDnsAnswer::AddrList(vec![ip]));
    assert_eq!(spf_10.step(), SpfStep::Done(SpfOutcome::Pass));

    // Zero macro digit count (e.g. %{d0} or %{i0}) must return PermError, not all labels.
    for bad_macro in [
      "v=spf1 exists:%{d0}._spf.example.com -all",
      "v=spf1 a:%{i0}._spf.example.com -all",
    ] {
      let mut spf_zero = SpfEval::new(ip, "example.com");
      assert!(matches!(spf_zero.step(), SpfStep::NeedDns { .. }));
      spf_zero.feed_dns(SpfDnsAnswer::Txt(vec![bad_macro.to_owned()]));
      assert_eq!(spf_zero.step(), SpfStep::Done(SpfOutcome::PermError));
    }

    // Macro expansion exceeding RFC 1035 255-byte domain limit must return PermError.
    let long_helo = format!("{}.{}.example.com", "a".repeat(60), "b".repeat(60));
    let mut spf_long = SpfEval::new(ip, "example.com").with_helo(long_helo);
    assert!(matches!(spf_long.step(), SpfStep::NeedDns { .. }));
    spf_long.feed_dns(SpfDnsAnswer::Txt(vec![
      "v=spf1 exists:%{h}.%{h}._spf.example.com -all".to_owned(),
    ]));
    assert_eq!(spf_long.step(), SpfStep::Done(SpfOutcome::PermError));
  }

  #[test]
  fn gv6_53_dkim_fold_before_b_handles_utf8_boundaries_without_panic() {
    // Place a 3-byte UTF-8 character straddling byte offset 77 (DKIM_FOLD_COLS - 1).
    let long_utf8_domain = format!("{}测试测试.example", "a".repeat(74));
    let signer = DkimSigner::new(
      long_utf8_domain,
      "sel1",
      DkimKey::Ed25519(ed25519_from_seed(&[9u8; 32])),
    );
    let signed = signer.sign(MSG).unwrap();
    assert!(signed.starts_with("DKIM-Signature:"));
    assert!(signed.contains("\r\n\t测试测试.example"));
    assert!(signed.contains(";\r\n\tb="));
  }
}
