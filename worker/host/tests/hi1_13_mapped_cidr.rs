//! Regression tests for IPv4-mapped IPv6 egress SSRF classification.

use std::net::IpAddr;

use anydb_spi_worker::WorkerErr;
use anydb_worker_host::EgressPolicy;

#[test]
fn egress_classifies_ipv4_mapped_addresses_like_native_ipv4() {
  let parse = |text: &str| -> IpAddr { text.parse().expect("valid ip") };
  let strict = EgressPolicy::strict();
  for denied in [
    "::ffff:127.0.0.1",
    "::ffff:10.0.0.1",
    "::ffff:169.254.169.254",
    "::ffff:100.64.0.1",
    "::ffff:198.51.100.1",
  ] {
    assert!(
      matches!(
        strict.check_ip(parse(denied)),
        Err(WorkerErr::EgressDenied(_))
      ),
      "expected EgressDenied for {denied}"
    );
  }
  assert_eq!(strict.check_ip(parse("::ffff:8.8.8.8")), Ok(()));

  let loopback = EgressPolicy::loopback_only();
  assert_eq!(loopback.check_ip(parse("::ffff:127.0.0.1")), Ok(()));
  assert!(matches!(
    loopback.check_ip(parse("::ffff:10.0.0.1")),
    Err(WorkerErr::EgressDenied(_))
  ));

  let private = EgressPolicy {
    allow_private: true,
    ..EgressPolicy::default()
  };
  assert_eq!(private.check_ip(parse("::ffff:10.0.0.1")), Ok(()));
  assert!(matches!(
    private.check_ip(parse("::ffff:127.0.0.1")),
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    private.check_ip(parse("::ffff:169.254.169.254")),
    Err(WorkerErr::EgressDenied(_))
  ));
}
