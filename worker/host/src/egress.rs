//! Outbound network policy and SSRF guard for worker `fetch` and `connect`.

use std::{
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  time::{Duration, Instant},
};

use anydb_spi_worker::{WorkerErr, WorkerResult};
use hio::dns::{AddrList, AddrQType};
use hio_exec::timeout;

/// Monotonic deadline shared by every step of one outbound operation.
#[derive(Debug, Clone, Copy)]
pub struct EgressDeadline {
  deadline: Instant,
}

impl EgressDeadline {
  /// Starts a new budget that expires after `total`.
  pub fn new(total: Duration) -> Self {
    Self {
      deadline: Instant::now() + total,
    }
  }

  /// Returns the remaining duration, or [`WorkerErr::Timeout`] once expired.
  pub fn remaining(&self) -> WorkerResult<Duration> {
    match self.deadline.checked_duration_since(Instant::now()) {
      Some(remain) if !remain.is_zero() => Ok(remain),
      _ => Err(WorkerErr::Timeout),
    }
  }
}

/// Default-deny-private egress policy with optional host allowlist.
#[derive(Debug, Clone, Default)]
pub struct EgressPolicy {
  /// When non-empty, only hosts matching an entry (exact or `.suffix`) are allowed.
  pub allow_host_li: Vec<Box<str>>,
  /// Allows loopback addresses (`127.0.0.0/8`, `::1`), intended for local tests.
  pub allow_loopback: bool,
  /// Allows RFC1918 / ULA private ranges.
  pub allow_private: bool,
}

impl EgressPolicy {
  /// Creates a strict policy blocking loopback, private, link-local, and metadata IPs.
  pub fn strict() -> Self {
    Self::default()
  }

  /// Creates a policy that permits loopback addresses for offline tests.
  pub fn loopback_only() -> Self {
    Self {
      allow_host_li: vec![
        Box::from("127.0.0.1"),
        Box::from("::1"),
        Box::from("localhost"),
      ],
      allow_loopback: true,
      allow_private: false,
    }
  }

  /// Adds an exact hostname or suffix pattern (e.g. `.aliyuncs.com`).
  pub fn with_allow_host(mut self, host: impl Into<Box<str>>) -> Self {
    self.allow_host_li.push(host.into());
    self
  }

  /// Validates a target host (DNS name or IP literal) against allowlist and SSRF rules.
  pub fn check_host(&self, host: &str) -> WorkerResult<()> {
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    if trimmed.is_empty() {
      return Err(WorkerErr::EgressDenied(Box::from("empty host")));
    }
    if !self.allow_host_li.is_empty() && !matches_allowlist(trimmed, &self.allow_host_li) {
      return Err(WorkerErr::EgressDenied(
        format!("host `{trimmed}` not in allowlist").into(),
      ));
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
      return self.check_ip(ip);
    }
    let lower = trimmed.to_ascii_lowercase();
    if !self.allow_loopback && (lower == "localhost" || lower.ends_with(".localhost")) {
      return Err(WorkerErr::EgressDenied(
        format!("loopback host `{trimmed}` denied").into(),
      ));
    }
    if lower == "metadata.google.internal" {
      return Err(WorkerErr::EgressDenied(Box::from("metadata host denied")));
    }
    Ok(())
  }

  /// Validates a resolved IP address against SSRF blocks.
  pub fn check_ip(&self, ip: IpAddr) -> WorkerResult<()> {
    match ip {
      IpAddr::V4(v4) => self.check_v4(v4),
      IpAddr::V6(v6) => self.check_v6(v6),
    }
  }

  /// Validates a host and every resolved address before any socket dial occurs.
  pub fn check_resolved(&self, host: &str, addr_li: &[IpAddr]) -> WorkerResult<()> {
    self.check_host(host)?;
    if addr_li.is_empty() {
      return Err(WorkerErr::EgressDenied(
        format!("host `{host}` resolved to no address").into(),
      ));
    }
    for addr in addr_li {
      self.check_ip(*addr)?;
    }
    Ok(())
  }

  fn check_v4(&self, ip: Ipv4Addr) -> WorkerResult<()> {
    if ip.is_unspecified() || ip.is_multicast() || ip.is_broadcast() {
      return Err(WorkerErr::EgressDenied(format!("ip `{ip}` denied").into()));
    }
    // Always block cloud metadata / link-local (169.254.0.0/16).
    if ip.is_link_local() {
      return Err(WorkerErr::EgressDenied(
        format!("link-local/metadata ip `{ip}` denied").into(),
      ));
    }
    if ip.is_loopback() && !self.allow_loopback {
      return Err(WorkerErr::EgressDenied(
        format!("loopback ip `{ip}` denied").into(),
      ));
    }
    if ip.is_private() && !self.allow_private {
      return Err(WorkerErr::EgressDenied(
        format!("private ip `{ip}` denied").into(),
      ));
    }
    let octet = ip.octets();
    // Block carrier-grade NAT, benchmark, reserved, and documentation ranges.
    if (octet[0] == 100 && (octet[1] & 0xc0) == 64)
      || (octet[0] == 198 && (octet[1] & 0xfe) == 18)
      || (octet[0] == 192 && octet[1] == 0 && octet[2] == 0)
      || (octet[0] == 192 && octet[1] == 0 && octet[2] == 2)
      || octet[0] >= 240
    {
      return Err(WorkerErr::EgressDenied(
        format!("reserved ip `{ip}` denied").into(),
      ));
    }
    Ok(())
  }

  fn check_v6(&self, ip: Ipv6Addr) -> WorkerResult<()> {
    if let Some(v4) = ip.to_ipv4_mapped() {
      return self.check_v4(v4);
    }
    if ip.is_unspecified() || ip.is_multicast() {
      return Err(WorkerErr::EgressDenied(format!("ip `{ip}` denied").into()));
    }
    if ip.is_unicast_link_local() {
      return Err(WorkerErr::EgressDenied(
        format!("link-local ip `{ip}` denied").into(),
      ));
    }
    if ip.is_loopback() && !self.allow_loopback {
      return Err(WorkerErr::EgressDenied(
        format!("loopback ip `{ip}` denied").into(),
      ));
    }
    if ip.is_unique_local() && !self.allow_private {
      return Err(WorkerErr::EgressDenied(
        format!("private ULA ip `{ip}` denied").into(),
      ));
    }
    if ip.segments()[0] == 0x2001 && ip.segments()[1] == 0x0db8 {
      return Err(WorkerErr::EgressDenied(
        format!("documentation ip `{ip}` denied").into(),
      ));
    }
    Ok(())
  }
}

fn matches_allowlist(host: &str, allow_li: &[Box<str>]) -> bool {
  let lower = host.to_ascii_lowercase();
  for pat in allow_li {
    let p = pat.to_ascii_lowercase();
    if let Some(suffix) = p.strip_prefix('.') {
      if lower == suffix || lower.ends_with(&p) {
        return true;
      }
    } else if lower == p {
      return true;
    }
  }
  false
}

/// Resolves and validates `host` against `egress` within `deadline` before any outbound connect.
///
/// Serves as the single DNS resolution and SSRF check entrypoint shared by `fetch` and `connect`.
pub(crate) async fn approve_egress_host(
  egress: &EgressPolicy,
  host: &str,
  deadline: EgressDeadline,
) -> WorkerResult<AddrList> {
  egress.check_host(host)?;
  let bare = host.trim_start_matches('[').trim_end_matches(']');
  if let Ok(ip) = bare.parse::<IpAddr>() {
    egress.check_ip(ip)?;
    let mut addr_li = AddrList::new();
    addr_li.push(ip);
    return Ok(addr_li);
  }
  let resolver = hio::current_resolver();
  let mut addr_li = AddrList::new();
  let mut last_err = None;
  for qtype in [AddrQType::A, AddrQType::Aaaa] {
    let remain = deadline.remaining()?;
    let out = timeout(remain, resolver.resolve(host, qtype))
      .await
      .map_err(|_| WorkerErr::Timeout)?;
    match out {
      Ok(found) => {
        for ip in found {
          if !addr_li.contains(&ip) {
            addr_li.push(ip);
          }
        }
        if !addr_li.is_empty() {
          break;
        }
      }
      Err(err) => last_err = Some(err),
    }
  }
  if addr_li.is_empty() {
    let msg = last_err
      .map(|err| err.to_string())
      .unwrap_or_else(|| String::from("no resolved address"));
    return Err(WorkerErr::Io(
      format!("resolve `{host}` failed: {msg}").into(),
    ));
  }
  egress.check_resolved(host, &addr_li)?;
  Ok(addr_li)
}
