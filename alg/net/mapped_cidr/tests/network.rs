use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use mapped_cidr::{CidrNet, NetClass, classify_ip, classify_v4, classify_v6};

#[test]
fn cidr_matches_and_normalizes_ipv4_mapped_ipv6() {
  let net = CidrNet::parse("10.0.0.0/8").expect("cidr");
  assert_eq!(net.prefix(), 8);
  assert!(net.contains("10.1.2.3".parse().expect("ip")));
  assert!(!net.contains("11.1.2.3".parse().expect("ip")));

  let mapped = CidrNet::parse("::ffff:10.0.0.0/104").expect("mapped cidr");
  assert_eq!(mapped.prefix(), 8);
  assert!(mapped.contains("10.9.8.7".parse().expect("ip")));
  assert!(mapped.contains("::ffff:10.9.8.7".parse().expect("mapped ip")));

  let v6 = CidrNet::parse("2001:db8::/32").expect("v6 cidr");
  assert!(v6.contains("2001:db8::1".parse().expect("v6 ip")));
  assert!(!v6.contains("2001:db9::1".parse().expect("v6 ip")));
  assert!(CidrNet::parse("10.0.0.0/33").is_none());
  assert!(CidrNet::parse("::ffff:10.0.0.0/95").is_none());
}

#[test]
fn canonical_family_and_boundary() {
  for prefix in 0..=32 {
    let v4 = CidrNet::new("192.0.2.129".parse().unwrap(), prefix).unwrap();
    let mapped = CidrNet::new("::ffff:192.0.2.129".parse().unwrap(), prefix + 96).unwrap();
    assert_eq!(mapped, v4);
    assert!(mapped.contains("::ffff:192.0.2.129".parse().unwrap()));
    assert!(!v4.contains("::1".parse().unwrap()));
  }
  let v6 = CidrNet::parse("::/0").unwrap();
  assert!(v6.contains("::1".parse().unwrap()));
  assert!(!v6.contains("::ffff:192.0.2.1".parse().unwrap()));
  assert_eq!(
    CidrNet::parse("127.0.0.1/0").unwrap().network().to_string(),
    "0.0.0.0"
  );
  assert!(CidrNet::parse("::/129").is_none());
}

#[test]
fn const_constructors_build_static_dual_stack_table() {
  use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};

  const DOC_NETS: [CidrNet; 4] = [
    CidrNet::v4(Ipv4Addr::new(198, 51, 100, 99), 24).expect("RFC 5737 TEST-NET-2"),
    CidrNet::v4(Ipv4Addr::new(203, 0, 113, 42), 24).expect("RFC 5737 TEST-NET-3"),
    CidrNet::v6(Ipv6Addr::new(0x0064, 0xff9b, 0, 0, 0, 0, 0, 0), 96).expect("NAT64 well-known"),
    CidrNet::new(IpAddr::V6(Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 1)), 32).expect("Teredo"),
  ];
  const MAPPED_V4: CidrNet =
    CidrNet::v6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0x0a00, 0x0001), 104).expect("mapped v4");

  assert_eq!(
    DOC_NETS[0].network(),
    IpAddr::V4(Ipv4Addr::new(198, 51, 100, 0))
  );
  assert!(DOC_NETS[0].contains("198.51.100.1".parse().expect("ip")));
  assert!(DOC_NETS[1].contains("203.0.113.254".parse().expect("ip")));
  assert!(DOC_NETS[2].contains("64:ff9b::169.254.169.254".parse().expect("ip")));
  assert!(DOC_NETS[3].contains("2001::1".parse().expect("ip")));
  assert_eq!(
    MAPPED_V4,
    CidrNet::v4(Ipv4Addr::new(10, 0, 0, 0), 8).expect("v4")
  );
  assert!(CidrNet::v4(Ipv4Addr::LOCALHOST, 33).is_none());
  assert!(CidrNet::v6(Ipv6Addr::LOCALHOST, 129).is_none());
  assert!(CidrNet::v6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0x0a00, 0x0001), 95).is_none());
}

#[test]
fn classify_ip_covers_private_cgnat_ula_link_local_loopback_multicast_and_mapped() {
  let parse = |s: &str| -> IpAddr { s.parse().expect("valid ip") };

  // RFC 1918 private blocks + exact boundaries.
  for priv_ip in [
    "10.0.0.0",
    "10.255.255.255",
    "172.16.0.0",
    "172.31.255.255",
    "192.168.0.0",
    "192.168.255.255",
  ] {
    let class = classify_ip(parse(priv_ip));
    assert_eq!(class, NetClass::Private, "{priv_ip}");
    assert!(class.is_private_reach(), "{priv_ip}");
  }
  assert_eq!(classify_ip(parse("172.15.255.255")), NetClass::Public);
  assert_eq!(classify_ip(parse("172.32.0.0")), NetClass::Public);
  assert_eq!(classify_ip(parse("11.0.0.1")), NetClass::Public);

  // CGNAT 100.64.0.0/10 + exact boundaries.
  assert_eq!(classify_ip(parse("100.63.255.255")), NetClass::Public);
  assert_eq!(classify_ip(parse("100.64.0.0")), NetClass::Cgnat);
  assert_eq!(classify_ip(parse("100.127.255.255")), NetClass::Cgnat);
  assert!(NetClass::Cgnat.is_private_reach());
  assert_eq!(classify_ip(parse("100.128.0.0")), NetClass::Public);

  // Link-local 169.254.0.0/16 and fe80::/10 + boundaries.
  assert_eq!(classify_ip(parse("169.254.0.1")), NetClass::LinkLocal);
  assert_eq!(classify_ip(parse("169.253.255.255")), NetClass::Public);
  assert_eq!(classify_ip(parse("fe80::1")), NetClass::LinkLocal);
  assert_eq!(classify_ip(parse("febf:ffff::1")), NetClass::LinkLocal);
  assert_eq!(classify_ip(parse("fec0::1")), NetClass::Public);
  assert!(NetClass::LinkLocal.is_private_reach());

  // EasyTier / ULA fc00::/7 + boundaries.
  assert_eq!(classify_ip(parse("fc00::1")), NetClass::Private);
  assert_eq!(classify_ip(parse("fd12:3456:789a::1")), NetClass::Private);
  assert_eq!(classify_ip(parse("fbff:ffff::1")), NetClass::Public);
  assert_eq!(classify_ip(parse("fe00::1")), NetClass::Public);

  // Loopback, unspecified, multicast, and public.
  assert_eq!(classify_v4(Ipv4Addr::LOCALHOST), NetClass::Loopback);
  assert_eq!(
    classify_v4(Ipv4Addr::new(127, 255, 0, 1)),
    NetClass::Loopback
  );
  assert_eq!(classify_v6(Ipv6Addr::LOCALHOST), NetClass::Loopback);
  assert!(NetClass::Loopback.is_private_reach());

  assert_eq!(classify_v4(Ipv4Addr::UNSPECIFIED), NetClass::Unspecified);
  assert_eq!(classify_v6(Ipv6Addr::UNSPECIFIED), NetClass::Unspecified);
  assert!(!NetClass::Unspecified.is_private_reach());

  assert_eq!(classify_ip(parse("224.0.0.1")), NetClass::Multicast);
  assert_eq!(classify_ip(parse("239.255.255.255")), NetClass::Multicast);
  assert_eq!(classify_ip(parse("ff02::1")), NetClass::Multicast);
  assert!(!NetClass::Multicast.is_private_reach());

  assert_eq!(classify_ip(parse("8.8.8.8")), NetClass::Public);
  assert_eq!(classify_ip(parse("2001:db8::1")), NetClass::Documentation);
  assert!(!NetClass::Public.is_private_reach());

  // IPv4-mapped IPv6 ::ffff:0:0/96 must unwrap to IPv4 class.
  assert_eq!(classify_ip(parse("::ffff:127.0.0.1")), NetClass::Loopback);
  assert_eq!(classify_ip(parse("::ffff:10.0.0.1")), NetClass::Private);
  assert_eq!(
    classify_ip(parse("::ffff:169.254.1.1")),
    NetClass::LinkLocal
  );
  assert_eq!(classify_ip(parse("::ffff:100.64.0.1")), NetClass::Cgnat);
  assert_eq!(classify_ip(parse("::ffff:224.0.0.1")), NetClass::Multicast);
  assert_eq!(classify_ip(parse("::ffff:0.0.0.0")), NetClass::Unspecified);
  assert_eq!(classify_ip(parse("::ffff:8.8.8.8")), NetClass::Public);
  assert_eq!(
    NetClass::classify(parse("::ffff:192.168.1.1")),
    NetClass::Private
  );

  // Adjacent non-mapped ::fffe:0:0/96 stays IPv6 Public.
  assert_eq!(
    classify_v6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xfffe, 0x0a00, 0x0001)),
    NetClass::Public
  );
}

#[test]
fn classify_ip_covers_documentation_benchmark_nat64_reserved_and_public_unicast() {
  let parse = |s: &str| -> IpAddr { s.parse().expect("valid ip") };

  // Documentation IPv4 and IPv6 blocks with exact boundaries.
  for doc_ip in [
    "192.0.2.0",
    "192.0.2.255",
    "198.51.100.0",
    "198.51.100.255",
    "203.0.113.0",
    "203.0.113.255",
    "2001:db8::",
    "2001:db8:ffff:ffff:ffff:ffff:ffff:ffff",
  ] {
    let class = classify_ip(parse(doc_ip));
    assert_eq!(class, NetClass::Documentation, "{doc_ip}");
    assert!(!class.is_private_reach(), "{doc_ip}");
    assert!(!class.is_public_unicast(), "{doc_ip}");
  }
  assert_eq!(classify_ip(parse("192.0.1.255")), NetClass::Public);
  assert_eq!(classify_ip(parse("192.0.3.0")), NetClass::Public);
  assert_eq!(classify_ip(parse("198.51.99.255")), NetClass::Public);
  assert_eq!(classify_ip(parse("198.51.101.0")), NetClass::Public);
  assert_eq!(classify_ip(parse("203.0.112.255")), NetClass::Public);
  assert_eq!(classify_ip(parse("203.0.114.0")), NetClass::Public);
  assert_eq!(classify_ip(parse("2001:db7::1")), NetClass::Public);
  assert_eq!(classify_ip(parse("2001:db9::1")), NetClass::Public);

  // Benchmarking IPv4 198.18.0.0/15 and IPv6 2001:2::/48 with boundaries.
  for bench_ip in [
    "198.18.0.0",
    "198.18.255.255",
    "198.19.0.0",
    "198.19.255.255",
    "2001:2::",
    "2001:2:0:ffff:ffff:ffff:ffff:ffff",
  ] {
    let class = classify_ip(parse(bench_ip));
    assert_eq!(class, NetClass::Benchmark, "{bench_ip}");
    assert!(!class.is_private_reach(), "{bench_ip}");
    assert!(!class.is_public_unicast(), "{bench_ip}");
  }
  assert_eq!(classify_ip(parse("198.17.255.255")), NetClass::Public);
  assert_eq!(classify_ip(parse("198.20.0.0")), NetClass::Public);
  assert_eq!(classify_ip(parse("2001:1:ffff::1")), NetClass::Public);
  assert_eq!(classify_ip(parse("2001:3::1")), NetClass::Public);

  // NAT64 well-known 64:ff9b::/96 and local-use 64:ff9b:1::/48.
  for nat64_ip in [
    "64:ff9b::169.254.169.254",
    "64:ff9b::8.8.8.8",
    "64:ff9b::ffff:ffff",
    "64:ff9b:1::10.0.0.1",
    "64:ff9b:1:ffff:ffff:ffff:ffff:ffff",
  ] {
    let class = classify_ip(parse(nat64_ip));
    assert_eq!(class, NetClass::Nat64, "{nat64_ip}");
    assert!(!class.is_private_reach(), "{nat64_ip}");
    assert!(!class.is_public_unicast(), "{nat64_ip}");
  }
  assert_eq!(classify_ip(parse("64:ff9a:ffff::1")), NetClass::Public);
  assert_eq!(classify_ip(parse("64:ff9b:2::1")), NetClass::Public);
  assert_eq!(classify_ip(parse("64:ff9b:0:1::1")), NetClass::Public);

  // Reserved, deprecated, and non-routable blocks.
  for reserved_ip in [
    "0.0.0.1",
    "0.255.255.255",
    "192.0.0.1",
    "192.0.0.255",
    "240.0.0.1",
    "255.255.255.255",
    "::2",
    "::127.0.0.1",
    "::169.254.169.254",
    "100::1",
    "2001::1",
    "2001:0:ffff:ffff:ffff:ffff:ffff:ffff",
    "2002:a9fe:a9fe::1",
    "2002:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
  ] {
    let class = classify_ip(parse(reserved_ip));
    assert_eq!(class, NetClass::Reserved, "{reserved_ip}");
    assert!(!class.is_private_reach(), "{reserved_ip}");
    assert!(!class.is_public_unicast(), "{reserved_ip}");
  }
  assert_eq!(classify_ip(parse("2001:1:ffff::1")), NetClass::Public);
  assert_eq!(classify_ip(parse("2003::1")), NetClass::Public);

  // `is_public_unicast` is true only for globally routable unicast addresses.
  for public_ip in [
    "8.8.8.8",
    "93.184.216.34",
    "2606:4700:4700::1111",
    "2001:4860:4860::8888",
    "::ffff:8.8.8.8",
  ] {
    let class = classify_ip(parse(public_ip));
    assert_eq!(class, NetClass::Public, "{public_ip}");
    assert!(class.is_public_unicast(), "{public_ip}");
  }
  for non_public in [
    NetClass::Loopback,
    NetClass::LinkLocal,
    NetClass::Private,
    NetClass::Cgnat,
    NetClass::Multicast,
    NetClass::Documentation,
    NetClass::Benchmark,
    NetClass::Nat64,
    NetClass::Reserved,
    NetClass::Unspecified,
  ] {
    assert!(!non_public.is_public_unicast(), "{non_public:?}");
  }
  assert_eq!(
    classify_ip(parse("::ffff:198.51.100.1")),
    NetClass::Documentation
  );
}
