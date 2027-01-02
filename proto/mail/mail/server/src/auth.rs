//! Per-core authentication cache backed by one reusable 4 MiB DRS scratch buffer.

use core::cell::{Cell, RefCell};
use std::collections::VecDeque;

use anydb_mail_core::{MailPlane, is_domain_send_ready};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use hio_ctrl::ExpBackoff;
use ihash::HashMap as IHashMap;
use s3fifo::S3Fifo;
use smtp_codec::split_mailbox_norm;

use crate::{
  error::{Error, Result},
  util::lookup_global_domain,
};

/// DRS scratch block count required by the default hash tier.
pub const AUTH_SCRATCH_BLOCK_CNT: usize = 4096;
/// Byte size of the single reusable scratch buffer.
pub const AUTH_SCRATCH_BYTE: usize = AUTH_SCRATCH_BLOCK_CNT * 1024;
/// Maximum failed authentication attempts per `(host, user)` short window.
pub const AUTH_FAIL_LIMIT: u32 = 5;
/// Maximum failed authentication attempts per source host/IP across distinct usernames.
pub const AUTH_IP_FAIL_LIMIT: u32 = 20;
/// Failed authentication base backoff window in milliseconds (exponential up to 32x).
pub const AUTH_FAIL_BACKOFF_MS: u64 = 1_000;
/// Largest shift applied to [`AUTH_FAIL_BACKOFF_MS`] on consecutive failures.
const AUTH_FAIL_BACKOFF_MAX_SHIFT: u32 = 5;
/// Independent failure counting window in milliseconds (`60` seconds).
pub const AUTH_FAIL_WINDOW_MS: u64 = 60_000;
/// Upper bound on tracked authentication failure buckets per core.
const AUTH_FAIL_CAP: usize = 4096;
/// Upper bound on tracked per-account invalidation epochs per core.
const AUTH_EPOCH_CAP: usize = 4096;

/// Authenticated mail principal produced by submission authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailPrincipal {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Mail domain identifier.
  pub domain_id: u64,
  /// Account identifier.
  pub account_id: u64,
  /// Optional linked login principal.
  pub principal_id: Option<u64>,
  /// Normalized login mailbox.
  pub mailbox: String,
}

/// Authentication cache statistics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AuthStats {
  /// Number of positive cache hits.
  pub cache_hit_cnt: u64,
  /// Number of cache misses requiring DRS verification.
  pub cache_miss_cnt: u64,
  /// Number of DRS KDF verifications performed.
  pub kdf_cnt: u64,
  /// Number of account invalidations.
  pub invalidate_cnt: u64,
}

#[derive(Debug, Clone)]
struct AuthEntry {
  principal: MailPrincipal,
  pw_hash: [u8; 49],
  expires_ms: u64,
  epoch: u64,
}

#[derive(Debug, Default)]
struct EpochTracker {
  map: IHashMap<(u64, u64), u64>,
  ring: VecDeque<(u64, u64, u64)>,
  tenant_floor: IHashMap<u64, u64>,
  tenant_ring: VecDeque<(u64, u64)>,
  global_floor: u64,
}

impl EpochTracker {
  fn record(&mut self, tenant_raw: u64, account_id: u64, seq: u64) {
    self.map.insert((tenant_raw, account_id), seq);
    self.ring.push_back((tenant_raw, account_id, seq));
    while self.ring.len() > AUTH_EPOCH_CAP {
      let Some((ev_tenant, ev_acct, ev_seq)) = self.ring.pop_front() else {
        break;
      };
      if self.map.get(&(ev_tenant, ev_acct)).copied() == Some(ev_seq) {
        self.map.remove(&(ev_tenant, ev_acct));
        let prev = self.tenant_floor.get(&ev_tenant).copied().unwrap_or(0);
        if ev_seq > prev {
          self.tenant_floor.insert(ev_tenant, ev_seq);
          self.tenant_ring.push_back((ev_tenant, ev_seq));
        }
        while self.tenant_floor.len() > AUTH_EPOCH_CAP {
          let Some((ft, fseq)) = self.tenant_ring.pop_front() else {
            break;
          };
          if self.tenant_floor.get(&ft).copied() == Some(fseq) {
            self.tenant_floor.remove(&ft);
            self.global_floor = self.global_floor.max(fseq);
          }
        }
      }
    }
  }

  fn min_valid(&self, tenant_raw: u64, account_id: u64) -> u64 {
    let acct_seq = self
      .map
      .get(&(tenant_raw, account_id))
      .copied()
      .unwrap_or(0);
    let tenant_seq = self.tenant_floor.get(&tenant_raw).copied().unwrap_or(0);
    self.global_floor.max(tenant_seq).max(acct_seq)
  }
}

#[derive(Debug, Clone, Copy)]
struct FailBucket {
  count: u32,
  window_end_ms: u64,
  lock_until_ms: u64,
}

type FailCache = S3Fifo<[u8; 32], FailBucket>;

fn normalize_fail_user(user: &str) -> String {
  match split_mailbox_norm(user) {
    Some((local_norm, domain_norm)) => format!("{local_norm}@{domain_norm}"),
    None => user.trim().to_ascii_lowercase(),
  }
}

/// Computes the failed-authentication backoff window in milliseconds for `count` consecutive
/// failures against a bucket whose lockout threshold is `limit`.
///
/// The window starts at [`AUTH_FAIL_BACKOFF_MS`] and doubles per failure past `limit`, capped at
/// 32x through the shared [`ExpBackoff`] policy.
#[must_use]
pub fn auth_fail_backoff_ms(count: u32, limit: u32) -> u64 {
  let base_us = AUTH_FAIL_BACKOFF_MS.saturating_mul(1_000);
  let cap_us = base_us.saturating_mul(1_u64 << AUTH_FAIL_BACKOFF_MAX_SHIFT);
  let policy = ExpBackoff::new(base_us, cap_us, AUTH_FAIL_BACKOFF_MAX_SHIFT);
  let shift = count.saturating_sub(limit).min(AUTH_FAIL_BACKOFF_MAX_SHIFT);
  policy.ceiling_us(shift) / 1_000
}

/// Per-core authentication state owning the only DRS scratch buffer.
pub struct AuthState {
  boot_key: [u8; 32],
  cache: RefCell<S3Fifo<[u8; 32], AuthEntry>>,
  cache_max_byte: usize,
  scratch: RefCell<drs_kdf::Scratch<AUTH_SCRATCH_BLOCK_CNT>>,
  ttl_ms: u64,
  invalidation_seq: Cell<u64>,
  epochs: RefCell<EpochTracker>,
  fail_cache: RefCell<FailCache>,
  stats: RefCell<AuthStats>,
}

impl AuthState {
  /// Creates one per-core authentication state with a fresh random boot key.
  ///
  /// # Errors
  ///
  /// Propagates operating-system CSPRNG failures rather than falling back to a
  /// predictable key.
  pub fn new(ttl_ms: u64, max_byte: usize) -> Result<Self> {
    let mut boot_key = [0u8; 32];
    getrandom::fill(&mut boot_key).map_err(|_| Error::Config("os entropy failure"))?;
    Ok(Self::with_boot_key(boot_key, ttl_ms, max_byte))
  }

  /// Creates one per-core authentication state from a caller-supplied CSPRNG key.
  #[must_use]
  pub fn with_boot_key(boot_key: [u8; 32], ttl_ms: u64, max_byte: usize) -> Self {
    let bounded = max_byte.max(1024);
    Self {
      boot_key,
      cache: RefCell::new(S3Fifo::new(bounded)),
      cache_max_byte: bounded,
      scratch: RefCell::new(drs_kdf::Scratch::new()),
      ttl_ms,
      invalidation_seq: Cell::new(0),
      epochs: RefCell::new(EpochTracker::default()),
      fail_cache: RefCell::new(S3Fifo::new(AUTH_FAIL_CAP)),
      stats: RefCell::new(AuthStats::default()),
    }
  }

  /// Updates cache TTL/capacity while preserving boot key, failure backoff and invalidation epochs.
  pub fn reconfigure(&mut self, ttl_ms: u64, max_byte: usize) {
    self.ttl_ms = ttl_ms;
    let bounded = max_byte.max(1024);
    if bounded != self.cache_max_byte {
      self.cache = RefCell::new(S3Fifo::new(bounded));
      self.cache_max_byte = bounded;
    }
  }

  /// Returns the keyed boot secret used for HMAC/keyed BLAKE3 state derivation.
  #[must_use]
  pub const fn boot_key(&self) -> &[u8; 32] {
    &self.boot_key
  }

  /// Returns the configured authentication cache TTL in milliseconds.
  #[must_use]
  pub const fn ttl_ms(&self) -> u64 {
    self.ttl_ms
  }

  /// Returns the configured authentication cache byte budget.
  #[must_use]
  pub const fn cache_max_byte(&self) -> usize {
    self.cache_max_byte
  }

  /// Returns authentication cache statistics.
  #[must_use]
  pub fn stats(&self) -> AuthStats {
    *self.stats.borrow()
  }

  /// Returns the scratch buffer byte size.
  #[must_use]
  pub const fn scratch_byte() -> usize {
    AUTH_SCRATCH_BYTE
  }

  /// Invalidates every cached credential for one account after a password change.
  pub fn invalidate_account(&self, tenant_id: TenantId, account_id: u64) {
    self.next_epoch(tenant_id.get(), account_id);
    let mut stats = self.stats.borrow_mut();
    stats.invalidate_cnt = stats.invalidate_cnt.saturating_add(1);
  }

  fn next_epoch(&self, tenant_raw: u64, account_id: u64) -> u64 {
    let seq = self.invalidation_seq.get().saturating_add(1);
    self.invalidation_seq.set(seq);
    self.epochs.borrow_mut().record(tenant_raw, account_id, seq);
    seq
  }

  fn min_valid_epoch(&self, tenant_raw: u64, account_id: u64) -> u64 {
    self.epochs.borrow().min_valid(tenant_raw, account_id)
  }

  fn cache_key(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    pw_hash: &[u8; 49],
    password: &[u8],
  ) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(&self.boot_key);
    hasher.update(&tenant_id.get().to_be_bytes());
    hasher.update(&account_id.to_be_bytes());
    hasher.update(pw_hash);
    hasher.update(password);
    *hasher.finalize().as_bytes()
  }

  fn fail_key(&self, host: &str, user_norm: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(&self.boot_key);
    hasher.update(b"user:");
    hasher.update(&(host.len() as u32).to_le_bytes());
    hasher.update(host.as_bytes());
    hasher.update(&(user_norm.len() as u32).to_le_bytes());
    hasher.update(user_norm.as_bytes());
    *hasher.finalize().as_bytes()
  }

  fn ip_fail_key(&self, host: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(&self.boot_key);
    hasher.update(b"ip:");
    hasher.update(&(host.len() as u32).to_le_bytes());
    hasher.update(host.as_bytes());
    *hasher.finalize().as_bytes()
  }

  fn is_bucket_backed_off(&self, key: &[u8; 32], limit: u32, now_ms: u64) -> bool {
    self
      .fail_cache
      .borrow()
      .peek(key)
      .is_some_and(|bucket| bucket.count >= limit && now_ms < bucket.lock_until_ms)
  }

  fn record_bucket_failure(&self, key: [u8; 32], limit: u32, now_ms: u64) {
    let mut fail = self.fail_cache.borrow_mut();
    let (count, window_end_ms) = match fail.get(&key).copied() {
      Some(prev) if prev.window_end_ms > now_ms => {
        (prev.count.saturating_add(1), prev.window_end_ms)
      }
      _ => (1, now_ms.saturating_add(AUTH_FAIL_WINDOW_MS)),
    };
    let lock_until_ms = if count >= limit {
      let backoff = auth_fail_backoff_ms(count, limit);
      now_ms.saturating_add(backoff)
    } else {
      0
    };
    fail.insert(
      key,
      FailBucket {
        count,
        window_end_ms: window_end_ms.max(lock_until_ms),
        lock_until_ms,
      },
      1,
    );
  }

  fn record_failure(&self, user_key: [u8; 32], ip_key: [u8; 32], now_ms: u64) {
    self.record_bucket_failure(user_key, AUTH_FAIL_LIMIT, now_ms);
    self.record_bucket_failure(ip_key, AUTH_IP_FAIL_LIMIT, now_ms);
  }

  fn clear_failure(&self, key: &[u8; 32]) {
    let _ = self.fail_cache.borrow_mut().remove(key);
  }

  fn bump_stat(&self, updater: impl FnOnce(&mut AuthStats)) {
    updater(&mut self.stats.borrow_mut());
  }

  /// Verifies one mailbox password at the current wall clock and returns its authenticated principal.
  pub async fn authenticate<S: KvStore + Clone, O: ObjStore>(
    &self,
    plane: &MailPlane<S, O>,
    host: &str,
    user: &str,
    password: &[u8],
  ) -> Result<Option<MailPrincipal>> {
    self
      .authenticate_at(plane, host, user, password, anydb_mail_core::current_ms())
      .await
  }

  /// Verifies one mailbox password at explicit timestamp `now_ms` and returns its authenticated principal.
  pub async fn authenticate_at<S: KvStore + Clone, O: ObjStore>(
    &self,
    plane: &MailPlane<S, O>,
    host: &str,
    user: &str,
    password: &[u8],
    now_ms: u64,
  ) -> Result<Option<MailPrincipal>> {
    let user_norm = normalize_fail_user(user);
    let fail_key = self.fail_key(host, &user_norm);
    let ip_key = self.ip_fail_key(host);
    if self.is_bucket_backed_off(&fail_key, AUTH_FAIL_LIMIT, now_ms)
      || self.is_bucket_backed_off(&ip_key, AUTH_IP_FAIL_LIMIT, now_ms)
    {
      return Ok(None);
    }
    let Some((local_norm, domain_norm)) = split_mailbox_norm(user) else {
      self.record_failure(fail_key, ip_key, now_ms);
      return Ok(None);
    };
    let Some((tenant_id, domain_id)) = lookup_global_domain(plane, &domain_norm).await? else {
      self.record_failure(fail_key, ip_key, now_ms);
      return Ok(None);
    };
    let Some(domain) = plane.get_domain(tenant_id, domain_id).await? else {
      self.record_failure(fail_key, ip_key, now_ms);
      return Ok(None);
    };
    let check = plane.get_domain_check(tenant_id, domain_id).await?;
    if !is_domain_send_ready(&domain, check.as_ref()) {
      self.record_failure(fail_key, ip_key, now_ms);
      return Ok(None);
    }
    let Some(account) = plane
      .account_by_local(tenant_id, domain_id, &local_norm)
      .await?
    else {
      self.record_failure(fail_key, ip_key, now_ms);
      return Ok(None);
    };
    if !account.enabled || !account.send_enabled {
      self.record_failure(fail_key, ip_key, now_ms);
      return Ok(None);
    }
    let Ok(pw_hash) = <[u8; 49]>::try_from(account.pw_hash.as_slice()) else {
      self.record_failure(fail_key, ip_key, now_ms);
      return Ok(None);
    };
    let min_valid = self.min_valid_epoch(tenant_id.get(), account.account_id);
    let key = self.cache_key(tenant_id, account.account_id, &pw_hash, password);
    let cached = {
      let mut cache = self.cache.borrow_mut();
      cache.get(&key).and_then(|entry| {
        (entry.epoch >= min_valid && entry.expires_ms > now_ms && entry.pw_hash == pw_hash)
          .then(|| entry.principal.clone())
      })
    };
    if let Some(principal) = cached {
      self.bump_stat(|stats| {
        stats.cache_hit_cnt = stats.cache_hit_cnt.saturating_add(1);
      });
      self.clear_failure(&fail_key);
      return Ok(Some(principal));
    }
    self.bump_stat(|stats| {
      stats.cache_miss_cnt = stats.cache_miss_cnt.saturating_add(1);
      stats.kdf_cnt = stats.kdf_cnt.saturating_add(1);
    });
    let ok = {
      let mut scratch = self.scratch.borrow_mut();
      drs_kdf::verify_with_scratch::<AUTH_SCRATCH_BLOCK_CNT>(password, &pw_hash, &mut scratch)
    };
    if !ok {
      self.record_failure(fail_key, ip_key, now_ms);
      return Ok(None);
    }
    let principal = MailPrincipal {
      tenant_id,
      domain_id,
      account_id: account.account_id,
      principal_id: account.principal_id,
      mailbox: format!("{local_norm}@{domain_norm}"),
    };
    let entry = AuthEntry {
      principal: principal.clone(),
      pw_hash,
      expires_ms: now_ms.saturating_add(self.ttl_ms),
      epoch: self.invalidation_seq.get(),
    };
    self.cache.borrow_mut().insert(key, entry, 256);
    self.clear_failure(&fail_key);
    Ok(Some(principal))
  }
}
