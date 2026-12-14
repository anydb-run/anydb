//! Host glob, escape and CIDR matching tests.

use anydb_mariadb_server::host_match;

#[test]
fn wildcards_match_any_sequence_and_one_byte() {
  assert!(host_match("%", "127.0.0.1"));
  assert!(host_match("127.0.0.%", "127.0.0.42"));
  assert!(host_match("127.0.0._", "127.0.0.1"));
  assert!(!host_match("127.0.0._", "127.0.0.10"));
  assert!(host_match("%.db.local", "acme.db.local"));
}

#[test]
fn backslash_escapes_match_literal_wildcard_bytes() {
  assert!(host_match(r"100\%", "100%"));
  assert!(!host_match(r"100\%", "1000"));
  assert!(host_match(r"a\_b", "a_b"));
  assert!(!host_match(r"a\_b", "axb"));
  assert!(host_match(r"a\\b", r"a\b"));
}

#[test]
fn ipv4_cidr_masks_match_the_network_prefix() {
  assert!(host_match("10.0.0.0/8", "10.20.30.40"));
  assert!(!host_match("10.0.0.0/8", "11.20.30.40"));
  assert!(host_match("192.168.1.0/24", "192.168.1.7"));
  assert!(!host_match("192.168.1.0/24", "192.168.2.7"));
  assert!(host_match("0.0.0.0/0", "203.0.113.9"));
}

#[test]
fn ipv6_cidr_masks_match_the_network_prefix() {
  assert!(host_match("2001:db8::/32", "2001:db8:1::1"));
  assert!(!host_match("2001:db8::/32", "2001:db9::1"));
  assert!(host_match("::1/128", "::1"));
  assert!(!host_match("::1/128", "::2"));
}

#[test]
fn malformed_cidr_falls_back_to_glob_matching() {
  assert!(host_match("not-an-ip/8", "not-an-ip/8"));
  assert!(!host_match("10.0.0.0/99", "10.0.0.1"));
  assert!(host_match("10.0.0.0/8", "10.0.0.1"));
}
