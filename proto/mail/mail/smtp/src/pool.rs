//! Per-core bounded outbound SMTP connection pool, `EHLO` capability cache,
//! and short-lived opportunistic TLS negative cache.

use core::{net::IpAddr, time::Duration};

use hio_trait::{AsKtlsFd, TcpDriver};
use ihash::{HashMap, HashMapExt};
use wsieve::WSieve;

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
  conns: HashMap<PoolKey, Vec<u64>>,
  conn_sieve: WSieve<u64, (PoolKey, PooledConn<D>)>,
  next_seq: u64,
  max_conns: usize,
  idle_ns: u64,
  tls_neg_ttl_ns: u64,
  ehlo_caps: WSieve<EhloKey, (EhloCaps, u64)>,
  tls_neg: WSieve<TlsNegKey, u64>,
}

impl<D: TcpDriver> ClientPool<D>
where
  D::Sock: AsKtlsFd,
{
  pub(crate) fn new(max_conns: usize, idle_timeout: Duration, tls_neg_ttl: Duration) -> Self {
    Self {
      conns: HashMap::new(),
      conn_sieve: WSieve::with_capacity_clamped(max_conns),
      next_seq: 1,
      max_conns,
      idle_ns: duration_to_ns(idle_timeout),
      tls_neg_ttl_ns: duration_to_ns(tls_neg_ttl),
      ehlo_caps: WSieve::with_capacity_clamped(MAX_EHLO_CACHE),
      tls_neg: WSieve::with_capacity_clamped(MAX_TLS_NEG_CACHE),
    }
  }

  /// Returns the number of idle connections currently cached.
  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.conn_sieve.len()
  }

  fn remove_seq_from_bucket(&mut self, key: &PoolKey, seq: u64) {
    if let Some(list) = self.conns.get_mut(key) {
      if let Some(pos) = list.iter().position(|&id| id == seq) {
        list.swap_remove(pos);
      }
      if list.is_empty() {
        self.conns.remove(key);
      }
    }
  }

  /// Evicts all idle connections whose idle age reached `idle_ns` at `now_ns`.
  pub(crate) fn evict_expired(&mut self, now_ns: u64) -> usize {
    let idle_ns = self.idle_ns;
    let expired = self
      .conn_sieve
      .remove_where(|_, (_, entry)| now_ns.saturating_sub(entry.last_used_ns) >= idle_ns);
    let evicted = expired.len();
    for (seq, (key, _), _) in expired {
      self.remove_seq_from_bucket(&key, seq);
    }
    let _ = self.ehlo_caps.remove_where(|_, (_, exp)| now_ns >= *exp);
    let _ = self.tls_neg.remove_where(|_, exp| now_ns >= *exp);
    evicted
  }

  /// Pops the most recently used non-expired connection matching `key`.
  pub(crate) fn take(&mut self, key: &PoolKey, now_ns: u64) -> Option<PooledConn<D>> {
    if self.idle_ns == 0 {
      if let Some(removed) = self.conns.remove(key) {
        for seq in removed {
          let _ = self.conn_sieve.remove(&seq);
        }
      }
      return None;
    }
    let mut picked = None;
    let mut empty = false;
    if let Some(list) = self.conns.get_mut(key) {
      while let Some(seq) = list.pop() {
        if let Some((_, (_, entry), _)) = self.conn_sieve.remove(&seq)
          && now_ns.saturating_sub(entry.last_used_ns) < self.idle_ns
        {
          picked = Some(entry);
          break;
        }
      }
      empty = list.is_empty();
    }
    if empty {
      self.conns.remove(key);
    }
    picked
  }

  /// Returns a clean connection into the pool, evicting expired or SIEVE victims if full.
  pub(crate) fn put(&mut self, key: PoolKey, mut entry: PooledConn<D>, now_ns: u64) {
    if self.max_conns == 0 || self.idle_ns == 0 {
      return;
    }
    entry.last_used_ns = now_ns;
    if self.conn_sieve.len() >= self.max_conns {
      self.evict_expired(now_ns);
    }
    let seq = self.next_seq;
    self.next_seq = self.next_seq.wrapping_add(1);
    let Ok(out) = self.conn_sieve.insert(seq, (key.clone(), entry), 1) else {
      return;
    };
    for (ev_seq, (ev_key, _), _) in out.evicted_li {
      self.remove_seq_from_bucket(&ev_key, ev_seq);
    }
    if let Some((rep_seq, (rep_key, _), _)) = out.replaced {
      self.remove_seq_from_bucket(&rep_key, rep_seq);
    }
    self.conns.entry(key).or_default().push(seq);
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
    if self.ehlo_caps.len() >= MAX_EHLO_CACHE && !self.ehlo_caps.contains(&key) {
      let _ = self.ehlo_caps.remove_where(|_, (_, exp)| now_ns >= *exp);
    }
    let _ = self
      .ehlo_caps
      .insert(key, (caps, now_ns.saturating_add(EHLO_CACHE_TTL_NS)), 1);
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
      let _ = self.ehlo_caps.remove(&key);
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
    if self.tls_neg.len() >= MAX_TLS_NEG_CACHE && !self.tls_neg.contains(&key) {
      let _ = self.tls_neg.remove_where(|_, exp| now_ns >= *exp);
    }
    let _ = self
      .tls_neg
      .insert(key, now_ns.saturating_add(self.tls_neg_ttl_ns), 1);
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
      let _ = self.tls_neg.remove(&key);
      false
    }
  }
}
