use core::net::Ipv6Addr;

use aok::{OK, Void};
use v6pool::{
  Error, IP6_ARPA_MAX_LEN, Prefix64, decode_fcrdns, decode_ip6_arpa, derive_iid, encode_fcrdns,
  encode_ip6_arpa, iid_from_seed, is_reserved_iid,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

#[test]
fn prefix64_mask_contains_compose() -> Void {
  let addr: Ipv6Addr = "2001:db8:abcd:0012:dead:beef:1234:5678".parse()?;
  let prefix = Prefix64::from_ipv6(addr);
  assert_eq!(
    prefix.octets(),
    [0x20, 0x01, 0x0d, 0xb8, 0xab, 0xcd, 0x00, 0x12]
  );
  assert_eq!(prefix.network(), "2001:db8:abcd:12::".parse::<Ipv6Addr>()?);
  assert_eq!(Prefix64::from_octets(prefix.octets()), prefix);
  assert!(prefix.contains(addr));
  assert!(prefix.contains(prefix.network()));

  let composed = prefix.compose(0x0102_0304_0506_0708);
  assert_eq!(
    composed,
    "2001:db8:abcd:12:102:304:506:708".parse::<Ipv6Addr>()?
  );
  assert!(prefix.contains(composed));

  let other: Ipv6Addr = "2001:db8:abcd:13::1".parse()?;
  assert!(!prefix.contains(other));
  OK
}

#[test]
fn reserved_iid_boundaries() {
  assert!(is_reserved_iid(0));
  assert!(is_reserved_iid(1));
  assert!(is_reserved_iid(0x1234_5678_0000_0000));
  assert!(is_reserved_iid(0xFDFF_FFFF_FE00_0000));
  assert!(is_reserved_iid(0xFDFF_FFFF_FE12_3456));
  assert!(is_reserved_iid(0xFDFF_FFFF_FEFF_FFFF));
  assert!(is_reserved_iid(0xFDFF_FFFF_FFFF_FF80));
  assert!(is_reserved_iid(0xFDFF_FFFF_FFFF_FFFF));
  assert!(is_reserved_iid(0x0200_5EFF_FE00_0000));
  assert!(is_reserved_iid(0x0200_5EFF_FEFF_FFFF));

  assert!(!is_reserved_iid(2));
  assert!(!is_reserved_iid(0xFDFF_FFFF_FDFF_FFFF));
  assert!(!is_reserved_iid(0xFDFF_FFFF_FF00_0000));
  assert!(!is_reserved_iid(0xFDFF_FFFF_FFFF_FF7F));
  assert!(!is_reserved_iid(0x0200_5EFF_FDFF_FFFF));
  assert!(!is_reserved_iid(0x0123_4567_89AB_CDEF));
}

#[test]
fn iid_derivation_is_deterministic_and_unreserved() {
  let first = derive_iid(100, 0);
  assert_eq!(first, derive_iid(100, 0));
  assert_ne!(first, derive_iid(100, 1));
  assert_ne!(first, derive_iid(101, 0));

  for domain in 0..256u64 {
    let iid = derive_iid(domain, 0);
    assert!(!is_reserved_iid(iid));
  }

  let seed_li = [
    0u64,
    1,
    0xFDFF_FFFF_FE00_0000,
    0xFDFF_FFFF_FFFF_FFFF,
    u64::MAX,
  ];
  for seed in seed_li {
    let iid = iid_from_seed(seed);
    assert!(!is_reserved_iid(iid));
    assert_eq!(iid, iid_from_seed(seed));
  }
}

#[test]
fn ip6_arpa_roundtrip_and_rfc3596_vector() -> Void {
  let rfc_addr: Ipv6Addr = "4321:0:1:2:3:4:567:89ab".parse()?;
  let expected = "b.a.9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip6.arpa.";
  let mut buf = [0u8; IP6_ARPA_MAX_LEN];
  let encoded = encode_ip6_arpa(rfc_addr, &mut buf);
  assert_eq!(encoded.len(), IP6_ARPA_MAX_LEN);
  assert_eq!(encoded, expected);
  assert_eq!(decode_ip6_arpa(encoded), Some(rfc_addr));

  let no_dot = encoded.strip_suffix('.').expect("trailing dot");
  assert_eq!(decode_ip6_arpa(no_dot), Some(rfc_addr));

  let upper = encoded.to_ascii_uppercase();
  assert_eq!(decode_ip6_arpa(&upper), Some(rfc_addr));

  let sample_li: [Ipv6Addr; 4] = [
    "::".parse()?,
    "::1".parse()?,
    "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff".parse()?,
    "2001:db8::abcd:1234".parse()?,
  ];
  for addr in sample_li {
    let arpa = encode_ip6_arpa(addr, &mut buf);
    assert_eq!(decode_ip6_arpa(arpa), Some(addr));
  }
  OK
}

#[test]
fn ip6_arpa_rejects_malformed_input() {
  let bad_li = [
    "",
    ".ip6.arpa.",
    // 31 nibbles
    "a.9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip6.arpa.",
    // 33 nibbles
    "0.b.a.9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip6.arpa.",
    // Non-hex character
    "g.a.9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip6.arpa.",
    // Wrong suffix
    "b.a.9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip4.arpa.",
    // Double trailing dot
    "b.a.9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip6.arpa..",
    // Missing separator dot
    "ba.9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip6.arpa.",
    // Extra leading dot
    ".b.a.9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip6.arpa.",
    // Double separator dot
    "b..9.8.7.6.5.0.4.0.0.0.3.0.0.0.2.0.0.0.1.0.0.0.0.0.0.0.1.2.3.4.ip6.arpa.",
  ];
  for bad in bad_li {
    assert_eq!(decode_ip6_arpa(bad), None, "expected None for {bad:?}");
  }
}

#[test]
fn fcrdns_bijection_and_validation() -> Void {
  let root = "example.com";
  let case_li: [(u64, &str); 5] = [
    (0, "a"),
    (1, "mx-01"),
    (0x0123_4567_89AB_CDEF, "Node-A"),
    (u64::MAX, "edge99"),
    (derive_iid(7, 3), "Relay-2"),
  ];

  for (iid, label) in case_li {
    let fqdn = encode_fcrdns(iid, label, root)?;
    let expected_label = label.to_ascii_lowercase();
    assert_eq!(fqdn, format!("v6-{iid:016x}.{expected_label}.v6.{root}"));
    assert_eq!(
      decode_fcrdns(&fqdn, root),
      Some((expected_label.clone(), iid))
    );
    assert_eq!(
      decode_fcrdns(&fqdn.to_ascii_uppercase(), "EXAMPLE.COM."),
      Some((expected_label.clone(), iid))
    );
    assert_eq!(
      decode_fcrdns(&format!("{fqdn}."), root),
      Some((expected_label, iid))
    );
  }

  let with_dot = encode_fcrdns(42, "mx1", "example.com.")?;
  assert_eq!(with_dot, "v6-000000000000002a.mx1.v6.example.com");

  let long_label = "a".repeat(64);
  for bad_label in ["", "a.b", "-mx", "mx-", "mx_1", "mx 1", &long_label] {
    assert_eq!(
      encode_fcrdns(42, bad_label, root),
      Err(Error::InvalidFcrdns)
    );
  }
  for bad_root in ["", ".", "bad..root", "-bad.com", "bad-.com", "bad_root.com"] {
    assert_eq!(
      encode_fcrdns(42, "mx1", bad_root),
      Err(Error::InvalidFcrdns)
    );
  }

  let bad_fqdn_li = [
    "v6-000000000000002.mx1.v6.example.com",
    "v6-000000000000002a0.mx1.v6.example.com",
    "v6-000000000000002g.mx1.v6.example.com",
    "v4-000000000000002a.mx1.v6.example.com",
    "v6-000000000000002a.mx1.v4.example.com",
    "v6-000000000000002a..v6.example.com",
    "v6-000000000000002a.a.b.v6.example.com",
    "v6-000000000000002a.-mx.v6.example.com",
    "v6-000000000000002a.mx-.v6.example.com",
    "v6-000000000000002a.mx1.v6.notexample.com",
    "v6-000000000000002a.mx1.v6.example.com..",
    "v6-000000000000002a.mx1.v6.a.v6.example.com",
  ];
  for bad in bad_fqdn_li {
    assert_eq!(decode_fcrdns(bad, root), None, "expected None for {bad:?}");
  }
  OK
}
