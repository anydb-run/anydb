//! Regression tests for RV21_01 (non-ASCII UTF-8 boundary slicing panics),
//! RV21_02 (ARC weak RSA rejection, duplicate tag rejection, missing `from` in `h=`,
//! and O(N) 50-hop chain verification), and RV21_03 (SRS1 domain validation and >64B HMAC keys).

use mail_auth_core::{Error, SrsCodec};

#[test]
fn rv21_01_srs_non_ascii_prefix_no_panic_and_ascii_ci() {
  let day = 86_400u64;
  let now = 20_500 * day;
  let codec = SrsCodec::new(b"srs-utf8-regression-key-00000000").unwrap();

  for addr in ["abc\u{00E9}x@example.com", "ab\u{00E9}cd@example.com"] {
    assert_eq!(codec.reverse(addr, now, 21).unwrap(), None);
    let forwarded = codec.forward(addr, "fwd.example.org", now).unwrap();
    assert!(forwarded.starts_with("SRS0="));
    assert_eq!(
      codec.reverse(&forwarded, now, 21).unwrap(),
      Some(addr.to_owned())
    );
  }

  // Case-insensitive ASCII `srs0=` / `srs1=` prefixes still work.
  let srs0_upper = codec.forward("alice@example.com", "fwd1.org", now).unwrap();
  let srs0_lower = srs0_upper.replacen("SRS0=", "srs0=", 1);
  assert_eq!(
    codec.reverse(&srs0_lower, now, 21).unwrap(),
    Some("alice@example.com".to_owned())
  );

  let codec2 = SrsCodec::new(b"hop2-utf8-regression-key-0000000").unwrap();
  let srs1_upper = codec2.forward(&srs0_upper, "fwd2.net", now).unwrap();
  let srs1_lower = srs1_upper.replacen("SRS1=", "srs1=", 1);
  assert_eq!(
    codec2.reverse(&srs1_lower, now, 21).unwrap(),
    Some(srs0_upper)
  );
}

#[test]
fn rv21_03_srs1_rejects_invalid_first_hop_and_supports_long_hmac_keys() {
  let day = 86_400u64;
  let now = 20_500 * day;
  // Key longer than SHA-256 block size (64 bytes) exercises RFC 2104 key hashing branch.
  let long_key = vec![0xaa; 131];
  let codec = SrsCodec::new(&long_key).unwrap();

  let srs0 = codec.forward("Alice@Example.COM", "Fwd1.ORG", now).unwrap();
  assert_eq!(
    codec.reverse(&srs0, now, 21).unwrap(),
    Some("Alice@Example.COM".to_owned())
  );

  // `SRS1=` with invalid `first_hop` must fail domain/address validation (not merely HMAC mismatch).
  let bad_space = "SRS1=AAAAAAAA=bad host.org==TAG=AA=example.com=alice@fwd2.net";
  assert_eq!(
    codec.reverse(bad_space, now, 21),
    Err(Error::SrsInvalid("invalid domain"))
  );

  let bad_slash = "SRS1=AAAAAAAA=bad/host.org==TAG=AA=example.com=alice@fwd2.net";
  assert_eq!(
    codec.reverse(bad_slash, now, 21),
    Err(Error::SrsInvalid("invalid domain"))
  );

  let bad_at = "SRS1=AAAAAAAA=bad@host.org==TAG=AA=example.com=alice@fwd2.net";
  assert_eq!(
    codec.reverse(bad_at, now, 21),
    Err(Error::SrsInvalid("invalid email address"))
  );

  let long_hop = format!(
    "SRS1=AAAAAAAA={}==TAG=AA=example.com=alice@fwd2.net",
    "a".repeat(260)
  );
  assert_eq!(
    codec.reverse(&long_hop, now, 21),
    Err(Error::SrsInvalid("local part exceeds 64 octets"))
  );

  // GV10_13: empty labels, leading/trailing hyphen labels, and >63B labels must be rejected.
  for bad_dom in [
    "a..b.com",
    "-a.com",
    "a-.com",
    &format!("{}.com", "a".repeat(64)),
  ] {
    assert_eq!(
      codec.forward("alice@example.com", bad_dom, now),
      Err(Error::SrsInvalid("invalid domain"))
    );
    assert_eq!(
      codec.forward(&format!("alice@{bad_dom}"), "fwd1.org", now),
      Err(Error::SrsInvalid("invalid domain"))
    );
  }
}

#[cfg(feature = "verify")]
mod verify_suite {
  use std::net::{IpAddr, Ipv4Addr};

  use mail_auth_core::{
    DkimSignature, DkimTxtRecord, DkimVerifyOpts, DmarcDnsAnswer, DmarcEval, DmarcEvalOutcome,
    DmarcPolicy, DmarcStep, Error, SpfDnsAnswer, SpfEval, SpfOutcome, SpfStep, ed25519_from_seed,
    verify_dkim_with_opts,
  };

  #[test]
  fn rv21_01_dkim_dmarc_spf_non_ascii_domains_no_panic() {
    let ed_txt = ed25519_from_seed(&[1u8; 32]).dkim_txt_value();
    let rec = DkimTxtRecord::parse_txt(&ed_txt).unwrap();
    let sig_hdr = "DKIM-Signature: v=1; a=ed25519-sha256; d=example.com; s=ed1; \
                   i=u@x\u{00E9}xample.com; h=from; bh=AA==; b=AA==";
    let sig = DkimSignature::parse(sig_hdr).unwrap();
    let msg = b"From: u@example.com\r\n\r\nhi\r\n";
    assert_eq!(
      verify_dkim_with_opts(msg, &sig, &rec, &DkimVerifyOpts::default()),
      Err(Error::IdentityMismatch)
    );

    // Subdomain ASCII alignment still works case-insensitively.
    let aligned_hdr = "DKIM-Signature: v=1; a=ed25519-sha256; d=example.com; s=ed1; \
                       i=u@mail.EXAMPLE.com; h=from; bh=AA==; b=AA==";
    let aligned_sig = DkimSignature::parse(aligned_hdr).unwrap();
    // Fails on body hash, proving identity constraint passed without panic.
    assert_eq!(
      verify_dkim_with_opts(msg, &aligned_sig, &rec, &DkimVerifyOpts::default()),
      Err(Error::BodyHashMismatch)
    );

    // DMARC tree walk with non-ASCII DKIM `d=` domain must not panic.
    let mut eval = DmarcEval::new("example.com", &["x\u{00E9}xample.com"], None);
    let outcome = loop {
      match eval.step() {
        DmarcStep::NeedDns { name } => {
          let ans = if name == "_dmarc.example.com" {
            DmarcDnsAnswer::Txt(vec!["v=DMARC1; p=reject;".to_owned()])
          } else {
            DmarcDnsAnswer::NotFound
          };
          eval.feed_dns(ans);
        }
        DmarcStep::Done(out) => break out,
      }
    };
    match outcome {
      DmarcEvalOutcome::Policy { result, .. } => {
        assert!(!result.dkim_aligned);
        assert!(!result.pass);
      }
      other => panic!("unexpected DMARC outcome: {other:?}"),
    }

    // DMARC `mailto` URI and SPF prefix parsing with non-ASCII near slice boundary must not panic.
    assert_eq!(
      DmarcPolicy::parse("v=DMARC1; p=reject; rua=mailto\u{00E9}@example.com").unwrap_err(),
      Error::DmarcInvalidValue
    );

    let ip = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
    let mut spf = SpfEval::new(ip, "example.com");
    let _ = spf.step();
    spf.feed_dns(SpfDnsAnswer::Txt(vec![
      "v=spf\u{00E9}x".to_owned(),
      "v=spf1 a\u{00E9} mx\u{00E9} -all".to_owned(),
    ]));
    assert!(matches!(
      spf.step(),
      SpfStep::Done(SpfOutcome::PermError | SpfOutcome::None)
    ));
  }
}

#[cfg(all(feature = "send", feature = "verify"))]
mod arc_hardening_suite {
  use base64::{Engine as _, engine::general_purpose::STANDARD};
  use ed25519_dalek::{Signer as _, SigningKey};
  use mail_auth_core::{
    ARC_MAX_INSTANCE, ArcChainStatus, ArcSealer, AuthResEntry, AuthResMethod, AuthResStatus,
    DkimKey, Error, ed25519_from_seed, verify_arc,
  };
  use rand_chacha::{ChaCha20Rng, rand_core::SeedableRng};
  use rsa::{
    PrivateKey,
    pkcs8::EncodePublicKey,
    traits::{PrivateKeyParts, PublicKeyParts},
  };

  const MSG: &[u8] = b"From: alice@example.com\r\n\
To: bob@example.org\r\n\
Subject: ARC Hardening\r\n\
Date: Fri, 25 Dec 2026 04:00:00 +0000\r\n\
\r\n\
ARC body.\r\n";

  fn sign_rsa_1024_sha256(priv_key: &PrivateKey, digest: &[u8; 32]) -> String {
    use num_bigint_dig::{BigUint, ModInverse, Sign};
    const SHA256_DIGEST_INFO: [u8; 19] = [
      0x30, 0x31, 0x30, 0x0d, 0x06, 0x09, 0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x02, 0x01,
      0x05, 0x00, 0x04, 0x20,
    ];
    let n = BigUint::from_bytes_be(&priv_key.n_bytes());
    let d = BigUint::from_bytes_be(&priv_key.d().to_be_bytes_trimmed_vartime());
    let primes = priv_key.primes();
    let p = BigUint::from_bytes_be(&primes[0].to_be_bytes_trimmed_vartime());
    let q = BigUint::from_bytes_be(&primes[1].to_be_bytes_trimmed_vartime());
    let k = n.bits().div_ceil(8);
    let t_len = SHA256_DIGEST_INFO.len() + digest.len();
    let mut em = vec![0xffu8; k];
    em[0] = 0x00;
    em[1] = 0x01;
    em[k - t_len - 1] = 0x00;
    em[k - t_len..k - digest.len()].copy_from_slice(&SHA256_DIGEST_INFO);
    em[k - digest.len()..k].copy_from_slice(digest);
    let m = BigUint::from_bytes_be(&em);
    let one = BigUint::from(1u32);
    let dp = &d % (&p - &one);
    let dq = &d % (&q - &one);
    let qinv_int = (&q).mod_inverse(&p).unwrap();
    let (sign, mag) = qinv_int.to_bytes_be();
    let rem = BigUint::from_bytes_be(&mag) % &p;
    let qinv = if matches!(sign, Sign::Minus) && rem != BigUint::from(0u32) {
      &p - rem
    } else {
      rem
    };
    let m1 = m.modpow(&dp, &p);
    let m2 = m.modpow(&dq, &q);
    let m2_mod_p = &m2 % &p;
    let diff = if m1 >= m2_mod_p {
      m1 - m2_mod_p
    } else {
      &p + m1 - m2_mod_p
    };
    let h = (&qinv * diff) % &p;
    let s = m2 + h * &q;
    let mut sig = vec![0u8; k];
    let s_be = s.to_bytes_be();
    sig[k - s_be.len()..].copy_from_slice(&s_be);
    STANDARD.encode(sig)
  }

  fn canon_relaxed_line(line: &[u8], with_crlf: bool) -> Vec<u8> {
    let colon = line.iter().position(|&b| b == b':').unwrap();
    let mut name_end = colon;
    while name_end > 0 && (line[name_end - 1] == b' ' || line[name_end - 1] == b'\t') {
      name_end -= 1;
    }
    let mut out = Vec::new();
    for &b in &line[..name_end] {
      out.push(b.to_ascii_lowercase());
    }
    out.push(b':');
    let mut started = false;
    let mut pending_wsp = false;
    for &b in &line[colon + 1..] {
      if b == b'\r' || b == b'\n' {
        continue;
      }
      if b == b' ' || b == b'\t' {
        if started {
          pending_wsp = true;
        }
      } else {
        if pending_wsp {
          out.push(b' ');
          pending_wsp = false;
        }
        out.push(b);
        started = true;
      }
    }
    if with_crlf {
      out.extend_from_slice(b"\r\n");
    }
    out
  }

  fn sha256(data: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(data).into()
  }

  #[test]
  fn rv21_02_arc_rejects_weak_1024_rsa_keys() {
    let mut rng = ChaCha20Rng::from_seed([5u8; 32]);
    let weak_1024 = PrivateKey::new(&mut rng, 1024).unwrap();
    let weak_der = weak_1024.to_public_key().to_public_key_der().unwrap();
    let weak_txt = format!("v=DKIM1; k=rsa; p={}", STANDARD.encode(weak_der.as_bytes()));

    let aar = "ARC-Authentication-Results: i=1; mx1.weak.example; spf=pass";
    let bh = STANDARD.encode(sha256(b"ARC body.\r\n"));
    let ams_prefix = format!(
      "ARC-Message-Signature: i=1; a=rsa-sha256; c=relaxed/relaxed; d=weak.example; s=s1; h=from; bh={bh}; b="
    );
    let mut ams_input = canon_relaxed_line(b"From: alice@example.com", true);
    ams_input.extend_from_slice(&canon_relaxed_line(ams_prefix.as_bytes(), false));
    let ams_b64 = sign_rsa_1024_sha256(&weak_1024, &sha256(&ams_input));
    let ams = format!("{ams_prefix}{ams_b64}");

    let seal_prefix = "ARC-Seal: i=1; a=rsa-sha256; cv=none; d=weak.example; s=s1; b=";
    let mut seal_input = canon_relaxed_line(aar.as_bytes(), true);
    seal_input.extend_from_slice(&canon_relaxed_line(ams.as_bytes(), true));
    seal_input.extend_from_slice(&canon_relaxed_line(seal_prefix.as_bytes(), false));
    let seal_b64 = sign_rsa_1024_sha256(&weak_1024, &sha256(&seal_input));
    let seal = format!("{seal_prefix}{seal_b64}");

    let mut msg = format!("{seal}\r\n{ams}\r\n{aar}\r\n").into_bytes();
    msg.extend_from_slice(MSG);

    let res = verify_arc(&msg, |dom, sel| {
      assert_eq!((dom, sel), ("weak.example", "s1"));
      Ok(weak_txt.clone())
    })
    .unwrap();
    assert_eq!(res, ArcChainStatus::Fail);
  }

  #[test]
  fn rv21_02_arc_rejects_duplicate_tags_and_missing_from_header() {
    let ed_key = ed25519_from_seed(&[17u8; 32]);
    let ed_txt = ed_key.dkim_txt_value();
    let resolver = |_: &str, _: &str| Ok(ed_txt.clone());

    let set1 = ArcSealer::new("hop1.example", "s1", DkimKey::Ed25519(ed_key))
      .with_timestamp(1_700_000_001)
      .seal(
        MSG,
        "mx1.hop1.example",
        &[AuthResEntry::new(AuthResMethod::Spf, AuthResStatus::Pass)],
        ArcChainStatus::None,
      )
      .unwrap();
    let valid_msg = set1.prepend_to(MSG);
    assert_eq!(
      verify_arc(&valid_msg, resolver).unwrap(),
      ArcChainStatus::Pass
    );

    let valid_str = String::from_utf8(valid_msg).unwrap();

    // Duplicate tags inside ARC-Seal (`i=`, `cv=`, `d=`, `b=`).
    for replacement in [
      "ARC-Seal: i=1; i=2;",
      "ARC-Seal: i=1; cv=pass;",
      "ARC-Seal: i=1; d=evil.example;",
      "ARC-Seal: i=1; b=AAAA;",
      "ARC-Seal: i=1; l=5;",
    ] {
      let mut dup_seal = valid_str.replacen("ARC-Seal: i=1;", replacement, 1);
      if replacement == "ARC-Seal: i=1; cv=pass;" {
        // Keep `cv=none` later in the line so last-wins would have accepted it without dedup.
        dup_seal = valid_str.replacen("ARC-Seal: i=1;", "ARC-Seal: i=1; cv=pass;", 1);
      }
      assert_eq!(
        verify_arc(dup_seal.as_bytes(), resolver).unwrap(),
        ArcChainStatus::Fail,
        "expected Fail for {replacement}"
      );
    }

    // Duplicate `i=` inside ARC-Authentication-Results and ARC-Message-Signature.
    let dup_aar = valid_str.replacen(
      "ARC-Authentication-Results: i=1;",
      "ARC-Authentication-Results: i=1; i=2;",
      1,
    );
    assert_eq!(
      verify_arc(dup_aar.as_bytes(), resolver).unwrap(),
      ArcChainStatus::Fail
    );

    let dup_ams = valid_str.replacen(
      "ARC-Message-Signature: i=1;",
      "ARC-Message-Signature: i=1; i=2;",
      1,
    );
    assert_eq!(
      verify_arc(dup_ams.as_bytes(), resolver).unwrap(),
      ArcChainStatus::Fail
    );

    // `h=` without `from` in ARC-Message-Signature must be rejected even with a valid signature.
    let sk = SigningKey::from_bytes(&[17u8; 32]);
    let aar = "ARC-Authentication-Results: i=1; mx1.hop1.example; spf=pass";
    let bh = STANDARD.encode(sha256(b"ARC body.\r\n"));
    let ams_prefix = format!(
      "ARC-Message-Signature: i=1; a=ed25519-sha256; c=relaxed/relaxed; d=hop1.example; s=s1; h=subject; bh={bh}; b="
    );
    let mut ams_input = canon_relaxed_line(b"Subject: ARC Hardening", true);
    ams_input.extend_from_slice(&canon_relaxed_line(ams_prefix.as_bytes(), false));
    let ams_sig = STANDARD.encode(sk.sign(&sha256(&ams_input)).to_bytes());
    let ams = format!("{ams_prefix}{ams_sig}");

    let seal_prefix = "ARC-Seal: i=1; a=ed25519-sha256; cv=none; d=hop1.example; s=s1; b=";
    let mut seal_input = canon_relaxed_line(aar.as_bytes(), true);
    seal_input.extend_from_slice(&canon_relaxed_line(ams.as_bytes(), true));
    seal_input.extend_from_slice(&canon_relaxed_line(seal_prefix.as_bytes(), false));
    let seal_sig = STANDARD.encode(sk.sign(&sha256(&seal_input)).to_bytes());
    let seal = format!("{seal_prefix}{seal_sig}");

    let mut no_from_msg = format!("{seal}\r\n{ams}\r\n{aar}\r\n").into_bytes();
    no_from_msg.extend_from_slice(MSG);
    assert_eq!(
      verify_arc(&no_from_msg, resolver).unwrap(),
      ArcChainStatus::Fail
    );
  }

  #[test]
  fn rv21_02_arc_50_hop_chain_passes_linearly() {
    let ed_key = ed25519_from_seed(&[88u8; 32]);
    let ed_txt = ed_key.dkim_txt_value();
    let sealer = ArcSealer::new("hop.example", "ed", DkimKey::Ed25519(ed_key));

    let mut cur_msg = MSG.to_vec();
    for hop in 1..=ARC_MAX_INSTANCE {
      let (chain_st, auth_st) = if hop == 1 {
        (ArcChainStatus::None, AuthResStatus::None)
      } else {
        (ArcChainStatus::Pass, AuthResStatus::Pass)
      };
      let set = sealer
        .seal(
          &cur_msg,
          "mx.hop.example",
          &[AuthResEntry::new(AuthResMethod::Arc, auth_st)],
          chain_st,
        )
        .unwrap();
      assert_eq!(set.instance, hop);
      cur_msg = set.prepend_to(&cur_msg);
    }

    // 51st seal must exceed ARC_MAX_INSTANCE (50).
    assert!(matches!(
      sealer.seal(&cur_msg, "mx.hop.example", &[], ArcChainStatus::Pass),
      Err(Error::ArcInvalid(_))
    ));

    let mut lookup_cnt = 0usize;
    let status = verify_arc(&cur_msg, |dom, sel| {
      assert_eq!((dom, sel), ("hop.example", "ed"));
      lookup_cnt += 1;
      Ok(ed_txt.clone())
    })
    .unwrap();
    assert_eq!(status, ArcChainStatus::Pass);
    assert_eq!(lookup_cnt, usize::from(ARC_MAX_INSTANCE) + 1);
  }

  #[test]
  fn rv31_03_dkim_default_helpers_reject_weak_1024_rsa_while_explicit_opts_allow() {
    use mail_auth_core::{
      DkimAlg, DkimPublicKey, DkimSignature, DkimVerifyOpts, verify_dkim_msg, verify_dkim_raw,
      verify_dkim_signature, verify_dkim_signature_with_opts, verify_dkim_txt,
    };

    let mut rng = ChaCha20Rng::from_seed([9u8; 32]);
    let weak_1024 = PrivateKey::new(&mut rng, 1024).unwrap();
    let weak_der = weak_1024.to_public_key().to_public_key_der().unwrap();
    let weak_txt = format!("v=DKIM1; k=rsa; p={}", STANDARD.encode(weak_der.as_bytes()));
    let pub_key = DkimPublicKey::from_raw(DkimAlg::Rsa2048Sha256, weak_der.as_bytes()).unwrap();

    let bh = STANDARD.encode(sha256(b"ARC body.\r\n"));
    let dkim_prefix = format!(
      "DKIM-Signature: v=1; a=rsa-sha256; c=relaxed/relaxed; d=weak.example; s=s1; h=from; bh={bh}; b="
    );
    let mut input = canon_relaxed_line(b"From: alice@example.com", true);
    input.extend_from_slice(&canon_relaxed_line(dkim_prefix.as_bytes(), false));
    let b64_sig = sign_rsa_1024_sha256(&weak_1024, &sha256(&input));
    let dkim_hdr = format!("{dkim_prefix}{b64_sig}");
    let mut msg = format!("{dkim_hdr}\r\n").into_bytes();
    msg.extend_from_slice(MSG);
    let parsed = DkimSignature::parse(&dkim_hdr).unwrap();

    assert_eq!(
      verify_dkim_signature(&msg, &parsed, &pub_key),
      Err(Error::WeakKey)
    );
    assert_eq!(
      verify_dkim_txt(&msg, &parsed, &weak_txt),
      Err(Error::WeakKey)
    );
    assert_eq!(
      verify_dkim_raw(&msg, &parsed, weak_der.as_bytes()),
      Err(Error::WeakKey)
    );
    assert_eq!(verify_dkim_msg(&msg, &weak_txt), Err(Error::WeakKey));

    let opt_1024 = DkimVerifyOpts {
      min_rsa_bits: 1024,
      ..DkimVerifyOpts::default()
    };
    verify_dkim_signature_with_opts(&msg, &parsed, &pub_key, &opt_1024).unwrap();
  }

  #[test]
  fn rv31_03_verify_dkim_all_shares_parsed_headers_and_rejects_case_dup_tags() {
    use mail_auth_core::{
      DkimSignature, DkimSigner, DkimTxtRecord, DkimVerifyOpts, DmarcPolicy, verify_dkim_all,
    };

    let k1 = ed25519_from_seed(&[21u8; 32]);
    let k2 = ed25519_from_seed(&[22u8; 32]);
    let txt1 = k1.dkim_txt_value();
    let txt2 = k2.dkim_txt_value();

    let raw = b"Received: from hop2\r\nReceived: from hop1\r\nFrom: alice@example.com\r\nSubject: Multi\r\n\r\nHello\r\n";
    let s1 = DkimSigner::new("d1.example", "s1", DkimKey::Ed25519(k1))
      .with_header_li(["from", "received", "received"])
      .sign(raw)
      .unwrap();
    let s2 = DkimSigner::new("d2.example", "s2", DkimKey::Ed25519(k2))
      .with_header_li(["from", "received", "received", "subject"])
      .sign(raw)
      .unwrap();
    let mut signed = Vec::new();
    signed.extend_from_slice(s1.as_bytes());
    signed.extend_from_slice(b"\r\n");
    signed.extend_from_slice(s2.as_bytes());
    signed.extend_from_slice(b"\r\n");
    signed.extend_from_slice(raw);

    let checks = verify_dkim_all(&signed, &DkimVerifyOpts::default(), |dom, sel| {
      match (dom, sel) {
        ("d1.example", "s1") => Ok(txt1.clone()),
        ("d2.example", "s2") => Ok(txt2.clone()),
        _ => Err(Error::HeaderMissing),
      }
    });
    assert_eq!(checks.len(), 2);
    assert!(checks.iter().all(|c| c.result.is_ok()));

    assert!(DkimSignature::parse(
      "DKIM-Signature: v=1; a=ed25519-sha256; d=a.example; D=b.example; s=s1; h=from; bh=AAAA; b=AAAA"
    ).is_err());
    assert!(DkimTxtRecord::parse_txt("v=DKIM1; K=rsa; k=ed25519; p=AAAA").is_err());
    assert_eq!(
      DmarcPolicy::parse("v=DMARC1; p=reject; P=none"),
      Err(Error::DmarcDuplicateTag)
    );
  }
}
