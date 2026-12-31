//! Regression tests for IPv4-mapped IPv6 SPF CIDR matching.

#![cfg(feature = "verify")]

use std::net::{IpAddr, Ipv4Addr};

use mail_auth_core::{SpfDnsAnswer, SpfEval, SpfOutcome, SpfQueryKind, SpfStep};

fn run_spf(ip: IpAddr, record: &str) -> SpfOutcome {
  let mut eval = SpfEval::new(ip, "example.test");
  loop {
    match eval.step() {
      SpfStep::NeedDns { qtype, .. } => match qtype {
        SpfQueryKind::Txt => {
          eval.feed_dns(SpfDnsAnswer::Txt(vec![record.to_owned()]));
        }
        SpfQueryKind::A | SpfQueryKind::Aaaa => {
          eval.feed_dns(SpfDnsAnswer::AddrList(vec![IpAddr::V4(Ipv4Addr::new(
            10, 0, 0, 1,
          ))]));
        }
        SpfQueryKind::Mx => {
          eval.feed_dns(SpfDnsAnswer::NotFound);
        }
      },
      SpfStep::Done(outcome) => return outcome,
    }
  }
}

#[test]
fn spf_ip4_and_a_match_fold_ipv4_mapped_ipv6_clients() {
  let mapped_private: IpAddr = "::ffff:10.0.0.1".parse().expect("valid ip");
  let mapped_loopback: IpAddr = "::ffff:127.0.0.1".parse().expect("valid ip");

  assert_eq!(
    run_spf(mapped_private, "v=spf1 ip4:10.0.0.0/8 -all"),
    SpfOutcome::Pass
  );
  assert_eq!(
    run_spf(mapped_loopback, "v=spf1 ip4:127.0.0.0/8 -all"),
    SpfOutcome::Pass
  );
  assert_eq!(
    run_spf(mapped_private, "v=spf1 ip4:192.168.0.0/16 -all"),
    SpfOutcome::Fail
  );
  assert_eq!(run_spf(mapped_private, "v=spf1 a -all"), SpfOutcome::Pass);
  assert_eq!(
    run_spf(
      IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
      "v=spf1 ip4:10.0.0.0/8 -all"
    ),
    SpfOutcome::Pass
  );
}
