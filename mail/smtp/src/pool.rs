//! Per-core bounded outbound SMTP connection pool, `EHLO` capability cache,
//! and short-lived opportunistic TLS negative cache.

use core::{net::IpAddr, time::Duration};

use hio_trait::{AsKtlsFd, TcpDriver};
use ihash::{HashMap, HashMapExt};

use crate::{io::BufferedConn, proto::EhloCaps};

/// Maximum cached `EHLO` capability entries per core.
const MAX_EHLO_CACHE: usize = 512;
/// Maximum cached broken-TLS host entries per core.
const MAX_TLS_NEG_CACHE: usize = 512;
/// Time-to-live for cached `EHLO` capabilities (5 minutes).
const EHLO_CACHE_TTL_NS: u64 = 300 * 1_000_000_000;

/// Effective TLS posture used as part of the connection pool key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum PoolTlsMode {
  /// Opportunistic `STARTTLS` without WebPKI/DANE pinning failure fatality.
  Opportunistic,
  /// Mandatory `STARTTLS` with WebPKI certificate verification.
  RequireTls,
  /// Mandatory `STARTTLS` verified against DNSSEC-signed `TLSA` records.
  Dane,
}

/// Normalizes an MX hostname into canonical lowercase without trailing dot.
#[inline]
pub(crate) fn norm_host(host: &str) -> String {
  host.trim().trim_end_matches('.').to_ascii_lowercase()
}

#[inline]
fn duration_to_ns(dur: Duration) -> u64 {
  u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

/// Key partitioning pooled outbound SMTP connections.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct PoolKey {
  pub(crate) mx_host: String,
  pub(crate) port: u16,
  pub(crate) src_ip: Option<IpAddr>,
  pub(crate) tls_mode: PoolTlsMode,
}

impl PoolKey {
  #[inline]
  pub(crate) fn new(
    mx_host: &str,
    port: u16,
    src_ip: Option<IpAddr>,
    tls_mode: PoolTlsMode,
  ) -> Self {
    Self {
      mx_host: norm_host(mx_host),
      port,
      src_ip,
      tls_mode,
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct EhloKey {
  mx_host: String,
  port: u16,
  tls_active: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TlsNegKey {
  mx_host: String,
  port: u16,
}

/// Idle SMTP session retained in the per-core connection pool.
pub(crate) struct PooledConn<D: TcpDriver>
where
  D::Sock: AsKtlsFd,
{
  pub(crate) conn: BufferedConn<D>,
  pub(crate) local_src_ip: Option<IpAddr>,
  pub(crate) caps: EhloCaps,
  pub(crate) delivery_cnt: u16,
  pub(crate) last_used_ns: u64,
}

/// Per-core `!Send` outbound connection pool, `EHLO` cache, and TLS negative cache.
pub(crate) struct ClientPool<D: TcpDriver>
where
  D::Sock: AsKtlsFd,
{
  conns: HashMap<PoolKey, Vec<PooledConn<D>>>,
  total_conns: usize,
  max_conns: usize,
  idle_ns: u64,
  tls_neg_ttl_ns: u64,
  ehlo_caps: HashMap<EhloKey, (EhloCaps, u64)>,
  tls_neg: HashMap<TlsNegKey, u64>,
}

impl<D: TcpDriver> ClientPool<D>
where
  D::Sock: AsKtlsFd,
{
  pub(crate) fn new(max_conns: usize, idle_timeout: Duration, tls_neg_ttl: Duration) -> Self {
    Self {
      conns: HashMap::new(),
      total_conns: 0,
      max_conns,
      idle_ns: duration_to_ns(idle_timeout),
      tls_neg_ttl_ns: duration_to_ns(tls_neg_ttl),
      ehlo_caps: HashMap::new(),
      tls_neg: HashMap::new(),
    }
  }

  /// Returns the number of idle connections currently cached.
  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.total_conns
  }

  /// Evicts all idle connections whose idle age reached `idle_ns` at `now_ns`.
  pub(crate) fn evict_expired(&mut self, now_ns: u64) -> usize {
    let mut evicted = 0usize;
    let idle_ns = self.idle_ns;
    self.conns.retain(|_, list| {
      let before = list.len();
      list.retain(|entry| now_ns.saturating_sub(entry.last_used_ns) < idle_ns);
      let removed = before - list.len();
      evicted += removed;
      !list.is_empty()
    });
    self.total_conns = self.total_conns.saturating_sub(evicted);
    self.ehlo_caps.retain(|_, (_, exp)| now_ns < *exp);
    self.tls_neg.retain(|_, exp| now_ns < *exp);
    evicted
  }

  /// Pops the most recently used non-expired connection matching `key`.
  pub(crate) fn take(&mut self, key: &PoolKey, now_ns: u64) -> Option<PooledConn<D>> {
    if self.idle_ns == 0 {
      if let Some(removed) = self.conns.remove(key) {
        self.total_conns = self.total_conns.saturating_sub(removed.len());
      }
      return None;
    }
    let list = self.conns.get_mut(key)?;
    let mut picked = None;
    while let Some(entry) = list.pop() {
      self.total_conns = self.total_conns.saturating_sub(1);
      if now_ns.saturating_sub(entry.last_used_ns) < self.idle_ns {
        picked = Some(entry);
        break;
      }
    }
    if list.is_empty() {
      self.conns.remove(key);
    }
    picked
  }

  /// Returns a clean connection into the pool, evicting expired or oldest entries if full.
  pub(crate) fn put(&mut self, key: PoolKey, mut entry: PooledConn<D>, now_ns: u64) {
    if self.max_conns == 0 || self.idle_ns == 0 {
      return;
    }
    entry.last_used_ns = now_ns;
    if self.total_conns >= self.max_conns {
      self.evict_expired(now_ns);
    }
    while self.total_conns >= self.max_conns {
      if !self.evict_oldest() {
        return;
      }
    }
    self.conns.entry(key).or_default().push(entry);
    self.total_conns += 1;
  }

  fn evict_oldest(&mut self) -> bool {
    let mut oldest: Option<(PoolKey, usize, u64)> = None;
    for (k, list) in &self.conns {
      for (idx, item) in list.iter().enumerate() {
        if oldest
          .as_ref()
          .is_none_or(|(_, _, ts)| item.last_used_ns < *ts)
        {
          oldest = Some((k.clone(), idx, item.last_used_ns));
        }
      }
    }
    let Some((k, idx, _)) = oldest else {
      return false;
    };
    if let Some(list) = self.conns.get_mut(&k) {
      list.remove(idx);
      self.total_conns = self.total_conns.saturating_sub(1);
      if list.is_empty() {
        self.conns.remove(&k);
      }
      return true;
    }
    false
  }

  /// Records parsed `EHLO` capabilities for `(mx_host, port, tls_active)`.
  pub(crate) fn record_ehlo(
    &mut self,
    mx_host: &str,
    port: u16,
    tls_active: bool,
    caps: EhloCaps,
    now_ns: u64,
  ) {
    let key = EhloKey {
      mx_host: norm_host(mx_host),
      port,
      tls_active,
    };
    if self.ehlo_caps.len() >= MAX_EHLO_CACHE && !self.ehlo_caps.contains_key(&key) {
      self.ehlo_caps.retain(|_, (_, exp)| now_ns < *exp);
      if self.ehlo_caps.len() >= MAX_EHLO_CACHE
        && let Some(oldest_key) = self
          .ehlo_caps
          .iter()
          .min_by_key(|(_, (_, exp))| *exp)
          .map(|(k, _)| k.clone())
      {
        self.ehlo_caps.remove(&oldest_key);
      }
    }
    self
      .ehlo_caps
      .insert(key, (caps, now_ns.saturating_add(EHLO_CACHE_TTL_NS)));
  }

  /// Looks up non-expired `EHLO` capabilities for `(mx_host, port, tls_active)`.
  pub(crate) fn cached_ehlo(
    &mut self,
    mx_host: &str,
    port: u16,
    tls_active: bool,
    now_ns: u64,
  ) -> Option<EhloCaps> {
    let key = EhloKey {
      mx_host: norm_host(mx_host),
      port,
      tls_active,
    };
    let &(caps, exp) = self.ehlo_caps.get(&key)?;
    if now_ns < exp {
      Some(caps)
    } else {
      self.ehlo_caps.remove(&key);
      None
    }
  }

  /// Marks `(mx_host, port)` as having broken opportunistic `STARTTLS` until `now_ns + ttl`.
  pub(crate) fn mark_tls_broken(&mut self, mx_host: &str, port: u16, now_ns: u64) {
    if self.tls_neg_ttl_ns == 0 {
      return;
    }
    let key = TlsNegKey {
      mx_host: norm_host(mx_host),
      port,
    };
    if self.tls_neg.len() >= MAX_TLS_NEG_CACHE && !self.tls_neg.contains_key(&key) {
      self.tls_neg.retain(|_, exp| now_ns < *exp);
      if self.tls_neg.len() >= MAX_TLS_NEG_CACHE
        && let Some(oldest_key) = self
          .tls_neg
          .iter()
          .min_by_key(|(_, exp)| **exp)
          .map(|(k, _)| k.clone())
      {
        self.tls_neg.remove(&oldest_key);
      }
    }
    self
      .tls_neg
      .insert(key, now_ns.saturating_add(self.tls_neg_ttl_ns));
  }

  /// Returns whether `(mx_host, port)` is currently within the broken-TLS negative-cache window.
  pub(crate) fn is_tls_broken(&mut self, mx_host: &str, port: u16, now_ns: u64) -> bool {
    let key = TlsNegKey {
      mx_host: norm_host(mx_host),
      port,
    };
    let Some(&exp) = self.tls_neg.get(&key) else {
      return false;
    };
    if now_ns < exp {
      true
    } else {
      self.tls_neg.remove(&key);
      false
    }
  }
}
