//! Pre-compiled host matcher, CIDR normalization and SQL LIKE matching.

use anydb_base::{CidrNet, HostMatcher, glob_match, host_match, sql_like_match_ascii_ci};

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
fn host_matcher_handles_cidr_and_ascii_ci_globs() {
  let cidr = HostMatcher::new("192.168.0.0/16");
  assert!(cidr.matches("192.168.5.5"));
  assert!(!cidr.matches("not-an-ip"));

  let glob = HostMatcher::new("LOCAL%");
  assert!(glob.matches("localhost"));
  assert!(glob.matches("LocalHOST"));
  assert!(!glob.matches("remotehost"));

  let escaped = HostMatcher::new("a\\%b");
  assert!(escaped.matches("a%b"));
  assert!(!escaped.matches("axb"));

  // A malformed CIDR keeps the glob path instead of rejecting the host.
  assert!(host_match("a/b", "a/b"));
  assert!(host_match("_", "x"));
}

#[test]
fn sql_like_folds_only_ascii_case() {
  assert!(sql_like_match_ascii_ci(b"abc%", b"ABCdef"));
  assert!(sql_like_match_ascii_ci(b"_bc", b"Abc"));
  assert!(!sql_like_match_ascii_ci(b"abc", b"abd"));
  assert!(sql_like_match_ascii_ci(b"a\\_c", b"a_c"));
  assert!(!sql_like_match_ascii_ci(b"a\\_c", b"abc"));
}

#[test]
fn byte_glob_stays_case_sensitive() {
  assert!(glob_match(b"a*", b"abc"));
  assert!(!glob_match(b"A*", b"abc"));
}
