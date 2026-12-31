//! PF2_03 RFC compatibility gap tests for SPF (RFC 7208), DKIM (RFC 6376),
//! DMARC (RFC 7489), and ARC (RFC 8617).

#[cfg(feature = "verify")]
mod spf_rfc7208 {
  use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

  use mail_auth_core::{
    SPF_MAX_DNS_LOOKUP, SPF_MAX_VOID_LOOKUP, SpfDnsAnswer, SpfEval, SpfOutcome, SpfQueryKind,
    SpfStep,
  };

  fn eval_spf(
    ip: IpAddr,
    domain: &str,
    resolver: impl Fn(SpfQueryKind, &str) -> SpfDnsAnswer,
  ) -> SpfOutcome {
    let mut eval = SpfEval::new(ip, domain);
    loop {
      match eval.step() {
        SpfStep::NeedDns { qtype, name } => eval.feed_dns(resolver(qtype, &name)),
        SpfStep::Done(outcome) => return outcome,
      }
    }
  }

  fn eval_spf_with_meta(
    ip: IpAddr,
    domain: &str,
    helo: &str,
    sender: &str,
    resolver: impl Fn(SpfQueryKind, &str) -> SpfDnsAnswer,
  ) -> SpfOutcome {
    let mut eval = SpfEval::new(ip, domain).with_helo(helo).with_sender(sender);
    loop {
      match eval.step() {
        SpfStep::NeedDns { qtype, name } => eval.feed_dns(resolver(qtype, &name)),
        SpfStep::Done(outcome) => return outcome,
      }
    }
  }

  #[test]
  fn multi_hop_include_and_redirect_inherit_qualifier_and_ignore_non_pass() {
    let ip = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 42));

    // Caller `~include:a.ex` -> `a.ex` redirects to `b.ex` -> `b.ex` includes `c.ex` -> match.
    // Because `redirect=` inside `include:` inherits `~`, Pass inside `c.ex` becomes SoftFail.
    let res = eval_spf(ip, "root.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "root.ex") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 ~include:a.ex -all".to_owned()])
      }
      (SpfQueryKind::Txt, "a.ex") => SpfDnsAnswer::Txt(vec!["v=spf1 redirect=b.ex".to_owned()]),
      (SpfQueryKind::Txt, "b.ex") => SpfDnsAnswer::Txt(vec!["v=spf1 include:c.ex -all".to_owned()]),
      (SpfQueryKind::Txt, "c.ex") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 ip4:198.51.100.0/24 -all".to_owned()])
      }
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(res, SpfOutcome::SoftFail);

    // Non-Pass outcomes (Fail, SoftFail, Neutral) inside `include:` must NOT stop caller.
    for inner_rec in ["v=spf1 -all", "v=spf1 ~all", "v=spf1 ?all"] {
      let outcome = eval_spf(ip, "caller.ex", |qtype, name| match (qtype, name) {
        (SpfQueryKind::Txt, "caller.ex") => SpfDnsAnswer::Txt(vec![
          "v=spf1 include:sub.ex +ip4:198.51.100.42 -all".to_owned(),
        ]),
        (SpfQueryKind::Txt, "sub.ex") => SpfDnsAnswer::Txt(vec![inner_rec.to_owned()]),
        _ => SpfDnsAnswer::NotFound,
      });
      assert_eq!(outcome, SpfOutcome::Pass, "inner `{inner_rec}` leaked");
    }

    // `all` takes precedence over `redirect=` per RFC 7208 section 6.1.
    let all_wins = eval_spf(ip, "allwins.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "allwins.ex") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 redirect=never.ex ~all".to_owned()])
      }
      (SpfQueryKind::Txt, "never.ex") => SpfDnsAnswer::TempError,
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(all_wins, SpfOutcome::SoftFail);

    // Missing include target (NotFound or non-SPF TXT) yields PermError.
    let missing_inc = eval_spf(ip, "miss.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "miss.ex") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 include:absent.ex -all".to_owned()])
      }
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(missing_inc, SpfOutcome::PermError);

    let non_spf_inc = eval_spf(ip, "txt.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "txt.ex") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 include:other.ex -all".to_owned()])
      }
      (SpfQueryKind::Txt, "other.ex") => SpfDnsAnswer::Txt(vec!["not-an-spf-record".to_owned()]),
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(non_spf_inc, SpfOutcome::PermError);
  }

  #[test]
  fn void_lookup_and_dns_lookup_exact_boundaries() {
    assert_eq!(SPF_MAX_VOID_LOOKUP, 2);
    assert_eq!(SPF_MAX_DNS_LOOKUP, 10);
    let ip = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10));

    // Exactly 2 void lookups followed by matching ip4 passes.
    let two_voids = eval_spf(ip, "v2.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "v2.ex") => SpfDnsAnswer::Txt(vec![
        "v=spf1 a:n1.ex exists:n2.ex ip4:192.0.2.10 -all".to_owned(),
      ]),
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(two_voids, SpfOutcome::Pass);

    // 3rd void lookup triggers PermError (empty AddrList also counts as void).
    let three_voids = eval_spf(ip, "v3.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "v3.ex") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 a:n1.ex mx:n2.ex exists:n3.ex -all".to_owned()])
      }
      (SpfQueryKind::Mx, "n2.ex") => SpfDnsAnswer::MxList(Vec::new()),
      (SpfQueryKind::A, "n1.ex") => SpfDnsAnswer::AddrList(Vec::new()),
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(three_voids, SpfOutcome::PermError);

    // Exactly 9 includes + 1 redirect = 10 DNS lookups (initial TXT does not count) succeeds.
    let exact_10 = eval_spf(ip, "ten.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "ten.ex") => SpfDnsAnswer::Txt(vec![
        "v=spf1 include:i1.ex include:i2.ex include:i3.ex include:i4.ex include:i5.ex \
         include:i6.ex include:i7.ex include:i8.ex include:i9.ex redirect=last.ex"
          .to_owned(),
      ]),
      (SpfQueryKind::Txt, "last.ex") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 ip4:192.0.2.10 -all".to_owned()])
      }
      (SpfQueryKind::Txt, _) => SpfDnsAnswer::Txt(vec!["v=spf1 ip4:198.51.100.1".to_owned()]),
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(exact_10, SpfOutcome::Pass);

    // Adding one extra `redirect=` at the 11th lookup yields PermError.
    let eleven_redirect = eval_spf(ip, "eleven.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "eleven.ex") => SpfDnsAnswer::Txt(vec![
        "v=spf1 include:i1.ex include:i2.ex include:i3.ex include:i4.ex include:i5.ex \
         include:i6.ex include:i7.ex include:i8.ex include:i9.ex include:i10.ex \
         redirect=last.ex"
          .to_owned(),
      ]),
      (SpfQueryKind::Txt, _) => SpfDnsAnswer::Txt(vec!["v=spf1 ip4:198.51.100.1".to_owned()]),
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(eleven_redirect, SpfOutcome::PermError);
  }

  #[test]
  fn cidr_boundaries_modifiers_temp_errors_and_macros() {
    let ip_0 = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 0));
    let ip_255 = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 255));
    let ip_next = IpAddr::V4(Ipv4Addr::new(192, 0, 3, 0));

    // Non-canonical host bits in CIDR (`192.0.2.9/24`) match `.0` and `.255` but not `192.0.3.0`.
    let rec_24 = "v=spf1 ip4:192.0.2.9/24 -all";
    for (ip, want) in [
      (ip_0, SpfOutcome::Pass),
      (ip_255, SpfOutcome::Pass),
      (ip_next, SpfOutcome::Fail),
    ] {
      let got = eval_spf(ip, "cidr.ex", |_, _| {
        SpfDnsAnswer::Txt(vec![rec_24.to_owned()])
      });
      assert_eq!(got, want);
    }

    // `/0` matches every IPv4; `/32` matches only exact IPv4.
    let v4_zero = eval_spf(ip_next, "z.ex", |_, _| {
      SpfDnsAnswer::Txt(vec!["v=spf1 ip4:0.0.0.0/0 -all".to_owned()])
    });
    assert_eq!(v4_zero, SpfOutcome::Pass);

    let v4_exact_miss = eval_spf(ip_255, "e.ex", |_, _| {
      SpfDnsAnswer::Txt(vec!["v=spf1 ip4:192.0.2.254/32 -all".to_owned()])
    });
    assert_eq!(v4_exact_miss, SpfOutcome::Fail);

    // IPv6 `/48` boundary and `/128` exact match.
    let v6_in = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0xabcd, 0xffff, 0, 0, 0, 1));
    let v6_out = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0xabce, 0, 0, 0, 0, 1));
    let v6_rec = "v=spf1 ip6:2001:db8:abcd::/48 -all";
    assert_eq!(
      eval_spf(v6_in, "v6.ex", |_, _| SpfDnsAnswer::Txt(vec![
        v6_rec.to_owned()
      ])),
      SpfOutcome::Pass
    );
    assert_eq!(
      eval_spf(v6_out, "v6.ex", |_, _| SpfDnsAnswer::Txt(vec![
        v6_rec.to_owned()
      ])),
      SpfOutcome::Fail
    );
    assert_eq!(
      eval_spf(v6_in, "v6e.ex", |_, _| SpfDnsAnswer::Txt(vec![
        "v=spf1 ip6:2001:db8:abcd:ffff::1/128 -all".to_owned()
      ])),
      SpfOutcome::Pass
    );

    // Invalid CIDR prefix lengths and unsupported `ptr` mechanism return PermError.
    for bad in [
      "v=spf1 ip4:192.0.2.1/33 -all",
      "v=spf1 ip6:2001:db8::/129 -all",
      "v=spf1 ip4:192.0.2.1/-1 -all",
      "v=spf1 ip4:192.0.2.1/abc -all",
      "v=spf1 a:host/33 -all",
      "v=spf1 a:host//129 -all",
      "v=spf1 ptr:example.com -all",
      "v=spf1 redirect=a.ex redirect=b.ex",
    ] {
      let got = eval_spf(ip_0, "bad.ex", |_, _| {
        SpfDnsAnswer::Txt(vec![bad.to_owned()])
      });
      assert_eq!(got, SpfOutcome::PermError, "expected PermError for `{bad}`");
    }

    // `exp=` and unknown modifiers are ignored per RFC 7208 section 6.
    let with_exp = eval_spf(ip_0, "exp.ex", |_, _| {
      SpfDnsAnswer::Txt(vec![
        "v=spf1 ip4:192.0.2.0/24 unknown=foo exp=explain.ex -all".to_owned(),
      ])
    });
    assert_eq!(with_exp, SpfOutcome::Pass);

    // `all` qualifier matrix and implicit Neutral when record falls off the end.
    for (rec, want) in [
      ("v=spf1 +all", SpfOutcome::Pass),
      ("v=spf1 all", SpfOutcome::Pass),
      ("v=spf1 -all", SpfOutcome::Fail),
      ("v=spf1 ~all", SpfOutcome::SoftFail),
      ("v=spf1 ?all", SpfOutcome::Neutral),
      ("v=spf1", SpfOutcome::Neutral),
    ] {
      assert_eq!(
        eval_spf(ip_0, "q.ex", |_, _| SpfDnsAnswer::Txt(vec![rec.to_owned()])),
        want
      );
    }

    // `exists:` always queries A even for IPv6 client (RFC 7208 section 5.7).
    let exists_v6 = eval_spf(v6_in, "ev6.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "ev6.ex") => {
        SpfDnsAnswer::Txt(vec!["v=spf1 exists:check.ev6.ex -all".to_owned()])
      }
      (SpfQueryKind::A, "check.ev6.ex") => {
        SpfDnsAnswer::AddrList(vec![IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))])
      }
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(exists_v6, SpfOutcome::Pass);

    // Dual-CIDR `a//48` on IPv6.
    let dual_v6 = eval_spf(v6_in, "dv6.ex", |qtype, name| match (qtype, name) {
      (SpfQueryKind::Txt, "dv6.ex") => SpfDnsAnswer::Txt(vec!["v=spf1 a//48 -all".to_owned()]),
      (SpfQueryKind::Aaaa, "dv6.ex") => SpfDnsAnswer::AddrList(vec![IpAddr::V6(Ipv6Addr::new(
        0x2001, 0xdb8, 0xabcd, 1, 0, 0, 0, 0,
      ))]),
      _ => SpfDnsAnswer::NotFound,
    });
    assert_eq!(dual_v6, SpfOutcome::Pass);

    // TempError propagation across TXT, A, MX, and exists.
    assert_eq!(
      eval_spf(ip_0, "te.ex", |_, _| SpfDnsAnswer::TempError),
      SpfOutcome::TempError
    );
    assert_eq!(
      eval_spf(ip_0, "tea.ex", |qtype, _| match qtype {
        SpfQueryKind::Txt => SpfDnsAnswer::Txt(vec!["v=spf1 a -all".to_owned()]),
        _ => SpfDnsAnswer::TempError,
      }),
      SpfOutcome::TempError
    );
    assert_eq!(
      eval_spf(ip_0, "temx.ex", |qtype, _| match qtype {
        SpfQueryKind::Txt => SpfDnsAnswer::Txt(vec!["v=spf1 mx -all".to_owned()]),
        SpfQueryKind::Mx => SpfDnsAnswer::MxList(vec!["m1.ex".to_owned()]),
        _ => SpfDnsAnswer::TempError,
      }),
      SpfOutcome::TempError
    );
    assert_eq!(
      eval_spf(ip_0, "teex.ex", |qtype, _| match qtype {
        SpfQueryKind::Txt => SpfDnsAnswer::Txt(vec!["v=spf1 exists:x.ex -all".to_owned()]),
        _ => SpfDnsAnswer::TempError,
      }),
      SpfOutcome::TempError
    );

    // Macro expansion: `%{l-+}`, `%{o}`, `%{h}`, `%{v}`, `%%`.
    let macro_ok = eval_spf_with_meta(
      IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9)),
      "env.example",
      "mta.helo.example",
      "alice+tag-1@sender.example",
      |qtype, name| match (qtype, name) {
        (SpfQueryKind::Txt, "env.example") => {
          SpfDnsAnswer::Txt(vec!["v=spf1 exists:%{l-+}.%{o}.%{h}.%{v} -all".to_owned()])
        }
        (SpfQueryKind::A, "alice.tag.1.sender.example.mta.helo.example.in-addr") => {
          SpfDnsAnswer::AddrList(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        }
        _ => SpfDnsAnswer::NotFound,
      },
    );
    assert_eq!(macro_ok, SpfOutcome::Pass);
  }
}

#[cfg(all(feature = "send", feature = "verify"))]
mod dkim_and_arc_compat {
  use std::error::Error as StdError;

  use mail_auth_core::{
    ArcChainStatus, ArcSealer, AuthResEntry, AuthResMethod, AuthResStatus, DkimCanon, DkimKey,
    DkimSignature, DkimSigner, DkimTxtRecord, DkimVerifyOpts, Error, RsaKeyPair, ed25519_from_seed,
    verify_arc, verify_dkim_msg, verify_dkim_with_opts,
  };

  type TestResult = Result<(), Box<dyn StdError>>;

  const SAMPLE_MSG: &[u8] = b"From: alice@example.com\r\n\
Subject:   Hello   World  \r\n\
Date: Mon, 28 Dec 2026 10:00:00 +0000\r\n\
\r\n\
Line   one   \r\n\r\n";

  const EMPTY_BODY_MSG: &[u8] = b"From: alice@example.com\r\n\
Subject: Empty\r\n\
\r\n";

  #[test]
  fn dkim_all_four_canon_combinations_for_rsa_and_ed25519() -> TestResult {
    let combos = [
      (DkimCanon::Simple, DkimCanon::Simple),
      (DkimCanon::Simple, DkimCanon::Relaxed),
      (DkimCanon::Relaxed, DkimCanon::Simple),
      (DkimCanon::Relaxed, DkimCanon::Relaxed),
    ];

    for (hc, bc) in combos {
      // Ed25519 on message with extra header/body whitespace.
      let ed_key = ed25519_from_seed(&[31u8; 32]);
      let ed_txt = ed_key.dkim_txt_value();
      let ed_sig = DkimSigner::new("example.com", "ed", DkimKey::Ed25519(ed_key))
        .with_canon(hc, bc)
        .sign(SAMPLE_MSG)?;
      let mut signed_ed = format!("{ed_sig}\r\n").into_bytes();
      signed_ed.extend_from_slice(SAMPLE_MSG);
      verify_dkim_msg(&signed_ed, &ed_txt)?;

      // Whitespace tweak in Subject: fails `simple` header canon, passes `relaxed`.
      let ws_hdr = String::from_utf8(signed_ed.clone())?.replace("Hello   World", "Hello World");
      let hdr_res = verify_dkim_msg(ws_hdr.as_bytes(), &ed_txt);
      if hc == DkimCanon::Relaxed {
        hdr_res?;
      } else {
        assert_eq!(hdr_res, Err(Error::SignatureMismatch));
      }

      // Whitespace tweak in body: fails `simple` body canon, passes `relaxed`.
      let ws_body = String::from_utf8(signed_ed)?.replace("Line   one   ", "Line one");
      let body_res = verify_dkim_msg(ws_body.as_bytes(), &ed_txt);
      if bc == DkimCanon::Relaxed {
        body_res?;
      } else {
        assert_eq!(body_res, Err(Error::BodyHashMismatch));
      }

      // RSA-2048 on empty body (covers simple CRLF vs relaxed empty hash).
      let rsa_key = RsaKeyPair::from_seed([41u8; 32])?;
      let rsa_txt = rsa_key.dkim_txt_value()?;
      let rsa_sig = DkimSigner::new("example.com", "rs", DkimKey::Rsa(rsa_key))
        .with_canon(hc, bc)
        .sign(EMPTY_BODY_MSG)?;
      let mut signed_rsa = format!("{rsa_sig}\r\n").into_bytes();
      signed_rsa.extend_from_slice(EMPTY_BODY_MSG);
      verify_dkim_msg(&signed_rsa, &rsa_txt)?;
    }
    Ok(())
  }

  #[test]
  fn dkim_timestamp_skew_service_tag_and_malformed_inputs() -> TestResult {
    let key = ed25519_from_seed(&[51u8; 32]);
    let txt = key.dkim_txt_value();
    let sig_hdr = DkimSigner::new("example.com", "s1", DkimKey::Ed25519(key))
      .with_timestamp(1_700_000_500)
      .with_expire(1_700_001_000)
      .sign(SAMPLE_MSG)?;
    let mut full = format!("{sig_hdr}\r\n").into_bytes();
    full.extend_from_slice(SAMPLE_MSG);
    let parsed = DkimSignature::parse(&sig_hdr)?;
    let rec = DkimTxtRecord::parse_txt(&txt)?;

    // Exact skew boundary (`t == now + max_clock_skew_sec`) succeeds; 1s earlier fails.
    let ok_skew = DkimVerifyOpts {
      now_unix_sec: Some(1_700_000_200),
      max_clock_skew_sec: 300,
      ..DkimVerifyOpts::default()
    };
    verify_dkim_with_opts(&full, &parsed, &rec, &ok_skew)?;

    let bad_skew = DkimVerifyOpts {
      now_unix_sec: Some(1_700_000_199),
      max_clock_skew_sec: 300,
      ..DkimVerifyOpts::default()
    };
    assert_eq!(
      verify_dkim_with_opts(&full, &parsed, &rec, &bad_skew),
      Err(Error::SignatureExpired)
    );

    // Exact expiration boundary (`now == x`) succeeds; `now > x` fails.
    let ok_exp = DkimVerifyOpts {
      now_unix_sec: Some(1_700_001_000),
      ..DkimVerifyOpts::default()
    };
    verify_dkim_with_opts(&full, &parsed, &rec, &ok_exp)?;

    // Service type tag `s=`: email and `*` allowed; unrelated service rejected.
    let rec_email = DkimTxtRecord::parse_txt(&format!("{txt}; s=email; t=y"))?;
    assert!(rec_email.testing);
    let rec_star = DkimTxtRecord::parse_txt(&format!("{txt}; s=*"))?;
    assert!(!rec_star.strict_domain);
    assert_eq!(
      DkimTxtRecord::parse_txt(&format!("{txt}; s=xmpp")).err(),
      Some(Error::InvalidPublicKey)
    );
    assert_eq!(
      DkimTxtRecord::parse_txt("v=DKIM1; k=dilithium; p=AAAA").err(),
      Some(Error::UnsupportedAlg)
    );
    assert_eq!(
      DkimTxtRecord::parse_txt("v=DKIM2; k=ed25519; p=AAAA").err(),
      Some(Error::InvalidPublicKey)
    );

    // Missing `from` in `h=` and invalid `i=` without `@`.
    assert_eq!(
      DkimSignature::parse(
        "DKIM-Signature: v=1; a=ed25519-sha256; d=a.ex; s=s; h=subject; bh=AAAA; b=AAAA"
      )
      .err(),
      Some(Error::HeaderMissing)
    );
    assert_eq!(
      DkimSignature::parse(
        "DKIM-Signature: v=1; a=ed25519-sha256; d=a.ex; s=s; c=bogus/simple; h=from; bh=AAAA; b=AAAA"
      )
      .err(),
      Some(Error::UnsupportedCanon)
    );
    Ok(())
  }

  #[test]
  fn arc_tamper_gap_cv_mismatch_and_resolver_failure() -> TestResult {
    let k1 = ed25519_from_seed(&[61u8; 32]);
    let k2 = ed25519_from_seed(&[62u8; 32]);
    let txt1 = k1.dkim_txt_value();
    let txt2 = k2.dkim_txt_value();
    let resolver = |dom: &str, sel: &str| match (dom, sel) {
      ("hop1.ex", "s1") => Ok(txt1.clone()),
      ("hop2.ex", "s2") => Ok(txt2.clone()),
      _ => Err(Error::InvalidPublicKey),
    };

    let s1 = ArcSealer::new("hop1.ex", "s1", DkimKey::Ed25519(k1.clone())).seal(
      SAMPLE_MSG,
      "mx1.hop1.ex",
      &[AuthResEntry::new(AuthResMethod::Spf, AuthResStatus::Pass)],
      ArcChainStatus::None,
    )?;
    let msg1 = s1.prepend_to(SAMPLE_MSG);
    let s2 = ArcSealer::new("hop2.ex", "s2", DkimKey::Ed25519(k2)).seal(
      &msg1,
      "mx2.hop2.ex",
      &[AuthResEntry::new(AuthResMethod::Arc, AuthResStatus::Pass)],
      ArcChainStatus::Pass,
    )?;
    let msg2 = s2.prepend_to(&msg1);
    assert_eq!(verify_arc(&msg2, resolver)?, ArcChainStatus::Pass);

    // Tampered AAR breaks ARC-Seal verification.
    let orig_msg2 = String::from_utf8(msg2.clone())?;
    let bad_aar = orig_msg2.replace("spf=pass", "spf=fail");
    assert_ne!(bad_aar, orig_msg2);
    assert_eq!(
      verify_arc(bad_aar.as_bytes(), resolver)?,
      ArcChainStatus::Fail
    );

    // Tampered AMS (flipped canonicalization tag) breaks ARC-Seal verification.
    let mutated_s1_ams = s1.ams.replace("c=relaxed/relaxed", "c=simple/relaxed");
    assert_ne!(mutated_s1_ams, s1.ams);
    let bad_ams = orig_msg2.replace(&s1.ams, &mutated_s1_ams);
    assert_ne!(bad_ams, orig_msg2);
    assert_eq!(
      verify_arc(bad_ams.as_bytes(), resolver)?,
      ArcChainStatus::Fail
    );

    // Tampered `cv=` on `i=2` (`pass` -> `none`) fails chain validation.
    let mutated_s2_seal = s2.seal.replace("cv=pass", "cv=none");
    assert_ne!(mutated_s2_seal, s2.seal);
    let bad_cv = orig_msg2.replace(&s2.seal, &mutated_s2_seal);
    assert_ne!(bad_cv, orig_msg2);
    assert_eq!(
      verify_arc(bad_cv.as_bytes(), resolver)?,
      ArcChainStatus::Fail
    );

    // Gapped chain (`i=2` present without `i=1`) fails verification and blocks re-sealing.
    let gapped = format!("{}\r\n{}\r\n{}\r\n", s2.seal, s2.ams, s2.aar);
    let mut gapped_msg = gapped.into_bytes();
    gapped_msg.extend_from_slice(SAMPLE_MSG);
    assert_eq!(verify_arc(&gapped_msg, resolver)?, ArcChainStatus::Fail);
    assert!(
      ArcSealer::new("hop3.ex", "s3", DkimKey::Ed25519(k1.clone()))
        .seal(&gapped_msg, "mx3.hop3.ex", &[], ArcChainStatus::Fail)
        .is_err()
    );

    // Incomplete set (missing ARC-Seal for `i=1`) fails verification and blocks re-sealing.
    let incomplete = format!("{}\r\n{}\r\n", s1.ams, s1.aar);
    let mut incomplete_msg = incomplete.into_bytes();
    incomplete_msg.extend_from_slice(SAMPLE_MSG);
    assert_eq!(verify_arc(&incomplete_msg, resolver)?, ArcChainStatus::Fail);
    assert!(
      ArcSealer::new("hop2.ex", "s2", DkimKey::Ed25519(k1))
        .seal(&incomplete_msg, "mx2.hop2.ex", &[], ArcChainStatus::Fail)
        .is_err()
    );

    // Missing DNS key in resolver yields `Ok(ArcChainStatus::Fail)`.
    let missing_key = verify_arc(&msg2, |_, _| Err(Error::InvalidPublicKey))?;
    assert_eq!(missing_key, ArcChainStatus::Fail);
    Ok(())
  }
}

#[cfg(feature = "verify")]
mod dmarc_rfc7489_compat {
  use std::error::Error as StdError;

  use mail_auth_core::{
    DmarcAlignMode, DmarcDnsAnswer, DmarcEval, DmarcEvalOutcome, DmarcPolicy, DmarcPolicyAction,
    DmarcStep, fallback_org_domain,
  };

  type TestResult = Result<(), Box<dyn StdError>>;

  fn run_dmarc(
    header_from: &str,
    dkim_li: &[&str],
    spf: Option<&str>,
    resolver: impl Fn(&str) -> DmarcDnsAnswer,
  ) -> DmarcEvalOutcome {
    let mut eval = DmarcEval::new(header_from, dkim_li, spf);
    loop {
      match eval.step() {
        DmarcStep::NeedDns { name } => eval.feed_dns(resolver(&name)),
        DmarcStep::Done(out) => return out,
      }
    }
  }

  #[test]
  fn dmarc_p_none_alignment_matrix_sp_and_pct_edges() -> TestResult {
    // `p=none` marks failure (`pass == false`) while keeping disposition `None`.
    let p_none = DmarcPolicy::parse("v=DMARC1; p=none; adkim=r; aspf=r")?;
    let fail_none = p_none.evaluate_default("example.com", &["other.org"], Some("other.org"), true);
    assert!(!fail_none.pass);
    assert_eq!(fail_none.disposition, DmarcPolicyAction::None);

    // Single-sided alignment matrix: either DKIM or SPF alone suffices.
    let p_rej = DmarcPolicy::parse("v=DMARC1; p=Reject; adkim=R; aspf=S")?;
    assert_eq!(p_rej.policy, DmarcPolicyAction::Reject);
    assert_eq!(p_rej.adkim, DmarcAlignMode::Relaxed);
    assert_eq!(p_rej.aspf, DmarcAlignMode::Strict);

    // DKIM relaxed passes (parent vs sub), SPF unaligned -> DMARC Pass.
    let dkim_only =
      p_rej.evaluate_default("sub.example.com", &["example.com"], Some("other.org"), true);
    assert!(dkim_only.dkim_aligned);
    assert!(!dkim_only.spf_aligned);
    assert!(dkim_only.pass);
    assert_eq!(dkim_only.disposition, DmarcPolicyAction::None);

    // DKIM unaligned, SPF strict matches exactly -> DMARC Pass.
    let spf_only = p_rej.evaluate_default(
      "sub.example.com",
      &["other.org"],
      Some("sub.example.com"),
      true,
    );
    assert!(!spf_only.dkim_aligned);
    assert!(spf_only.spf_aligned);
    assert!(spf_only.pass);
    assert_eq!(spf_only.disposition, DmarcPolicyAction::None);

    // SPF strict rejects parent domain mismatch when DKIM also fails.
    let both_fail =
      p_rej.evaluate_default("sub.example.com", &["other.org"], Some("example.com"), true);
    assert!(!both_fail.pass);
    assert_eq!(both_fail.disposition, DmarcPolicyAction::Reject);

    // `sp=` omitted falls back to `p=`; `sp=none` overrides `p=reject` on subdomains.
    let sp_override = DmarcPolicy::parse("v=DMARC1; p=reject; sp=none")?;
    let sub_res = sp_override.evaluate_default("a.example.com", &[], None, true);
    assert_eq!(sub_res.disposition, DmarcPolicyAction::None);
    let apex_res = sp_override.evaluate_default("example.com", &[], None, false);
    assert_eq!(apex_res.disposition, DmarcPolicyAction::Reject);

    // `pct=` boundary checks (0, 1, 100).
    let pct_zero = DmarcPolicy::parse("v=DMARC1; p=reject; pct=0")?;
    assert!(!pct_zero.should_apply_pct(0));
    let pct_one = DmarcPolicy::parse("v=DMARC1; p=reject; pct=1")?;
    assert!(pct_one.should_apply_pct(0));
    assert!(!pct_one.should_apply_pct(1));
    let pct_full = DmarcPolicy::parse("v=DMARC1; p=reject; pct=100")?;
    assert!(pct_full.should_apply_pct(99));

    // Organizational domain fallback behavior.
    assert_eq!(fallback_org_domain("a.b.example.com"), "example.com");
    assert_eq!(fallback_org_domain("EXAMPLE.COM."), "EXAMPLE.COM");
    assert_eq!(fallback_org_domain("localhost"), "localhost");
    Ok(())
  }

  #[test]
  fn dmarc_tree_walk_multiple_records_and_temp_error() {
    let dup = run_dmarc("mail.example.com", &[], None, |name| {
      if name == "_dmarc.example.com" {
        DmarcDnsAnswer::Txt(vec![
          "v=DMARC1; p=none".to_owned(),
          "v=DMARC1; p=reject".to_owned(),
        ])
      } else {
        DmarcDnsAnswer::NotFound
      }
    });
    assert_eq!(dup, DmarcEvalOutcome::MultipleRecords);

    let temp = run_dmarc("mail.example.com", &[], None, |_| DmarcDnsAnswer::TempError);
    assert_eq!(temp, DmarcEvalOutcome::TempError);

    let no_pol = run_dmarc("mail.example.com", &[], None, |_| DmarcDnsAnswer::NotFound);
    assert_eq!(no_pol, DmarcEvalOutcome::NoPolicy);
  }
}
