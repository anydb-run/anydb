//! Regression coverage for the monotonic cancel rate limiter.

use std::{
  net::{IpAddr, Ipv4Addr},
  time::{Duration, Instant},
};

use anydb_pg_server::CancelRateLimiter;

fn ip_from_idx(idx: u32) -> IpAddr {
  let octets = idx.to_be_bytes();
  IpAddr::V4(Ipv4Addr::new(10, octets[1], octets[2], octets[3]))
}

#[test]
fn cancel_rate_limiter_sheds_new_sources_until_window_expires() {
  let mut limiter = CancelRateLimiter::default();
  let t0 = Instant::now();
  for idx in 0_u32..4096 {
    assert!(limiter.allow(ip_from_idx(idx), t0));
  }
  let extra = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 7));
  assert!(!limiter.allow(extra, t0));
  assert!(!limiter.allow(extra, t0 + Duration::from_secs(9)));
  assert!(limiter.allow(extra, t0 + Duration::from_secs(10)));
}

#[test]
fn cancel_rate_limiter_keeps_existing_source_counts_when_saturated() {
  let mut limiter = CancelRateLimiter::default();
  let t0 = Instant::now();
  for idx in 0_u32..4096 {
    assert!(limiter.allow(ip_from_idx(idx), t0));
  }
  let existing = ip_from_idx(17);
  for _ in 0..31 {
    assert!(limiter.allow(existing, t0));
  }
  assert!(!limiter.allow(existing, t0));
  assert!(!limiter.allow(ip_from_idx(5000), t0));
}
