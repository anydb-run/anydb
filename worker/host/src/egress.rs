//! Outbound network policy and SSRF guard for worker `fetch` and `connect`.

use std::{net::IpAddr, time::Duration};

use anydb_spi_worker::{WorkerErr, WorkerResult};
use hio_dns::{AddrList, AddrQType};
use hio_exec::{now_ns, timeout};
use hio_trait::{Clock, DeadlineNs};
use mapped_cidr::NetClass;

use crate::rt::try_current_resolver;

/// Monotonic deadline shared by every step of one outbound operation.
#[derive(Debug, Clone, Copy)]
pub struct EgressDeadline {
  deadline: DeadlineNs,
}

impl EgressDeadline {
  /// Starts a new budget that expires after `total`.
  pub fn new(total: Duration) -> Self {
    Self::from_deadline_ns(now_ns().saturating_add(duration_ns(total)))
  }

  /// Starts a new budget from `clock`'s current reading.
  pub fn from_timeout_at(clock: &impl Clock, total: Duration) -> Self {
    Self::from_deadline_ns(clock.now_ns().saturating_add(duration_ns(total)))
  }

  /// Anchors a budget at an explicit monotonic nanosecond deadline.
  pub const fn from_deadline_ns(deadline_ns: u64) -> Self {
    Self {
      deadline: DeadlineNs::at(deadline_ns),
    }
  }

  /// Returns the remaining duration, or [`WorkerErr::Timeout`] once expired.
  pub fn remaining(&self) -> WorkerResult<Duration> {
    self.remaining_at_ns(now_ns())
  }

  /// Returns the remaining duration at `clock`'s reading, or [`WorkerErr::Timeout`] once expired.
  pub fn remaining_at(&self, clock: &impl Clock) -> WorkerResult<Duration> {
    self.remaining_at_ns(clock.now_ns())
  }

  fn remaining_at_ns(&self, now_ns: u64) -> WorkerResult<Duration> {
    match self.deadline.remaining_ns(now_ns) {
      Some(remain) if remain > 0 => Ok(Duration::from_nanos(remain)),
      _ => Err(WorkerErr::Timeout),
    }
  }
}

#[inline]
fn duration_ns(dur: Duration) -> u64 {
  u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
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
    let class = NetClass::classify(ip);
    if class == NetClass::Loopback {
      if self.allow_loopback {
        return Ok(());
      }
      return Err(WorkerErr::EgressDenied(
        format!("loopback ip `{ip}` denied").into(),
      ));
    }
    if class == NetClass::Private {
      if self.allow_private {
        return Ok(());
      }
      return Err(WorkerErr::EgressDenied(
        format!("private ip `{ip}` denied").into(),
      ));
    }
    if class.is_public_unicast() {
      return Ok(());
    }
    Err(WorkerErr::EgressDenied(
      format!("reserved ip `{ip}` denied").into(),
    ))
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
  let resolver = try_current_resolver()?;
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
