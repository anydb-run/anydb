//! Outbound network policy and SSRF guard for worker `fetch` and `connect`.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use anydb_worker_spi::{WorkerErr, WorkerResult};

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
