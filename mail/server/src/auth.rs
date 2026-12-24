//! Per-core authentication cache backed by one reusable 4 MiB DRS scratch buffer.

use anydb_spi_type::TenantId;
use std::cell::RefCell;

use anydb_spi_kv::KvStore;
use anydb_mail_core::{MailPlane, VERIFY_VERIFIED};
use anydb_spi_obj::ObjStore;

use s3fifo::S3Fifo;

use crate::{
  error::Result,
  util::{lookup_global_domain, split_mailbox},
};

/// DRS scratch block count required by the default hash tier.
pub const AUTH_SCRATCH_BLOCK_CNT: usize = 4096;
/// Byte size of the single reusable scratch buffer.
pub const AUTH_SCRATCH_BYTE: usize = AUTH_SCRATCH_BLOCK_CNT * 1024;
/// Maximum failed authentication attempts per short window.
pub const AUTH_FAIL_LIMIT: u32 = 5;
/// Failed authentication backoff window.
pub const AUTH_FAIL_BACKOFF_MS: u64 = 1_000;
/// Upper bound on tracked authentication failure buckets per core.
const AUTH_FAIL_CAP: usize = 4096;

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

type EpochRow = (u64, u64, u64);
type FailRow = (u64, u32, u64);

/// Per-core authentication state owning the only DRS scratch buffer.
pub struct AuthState {
  boot_key: [u8; 32],
  cache: RefCell<S3Fifo<[u8; 32], AuthEntry>>,
  scratch: RefCell<drs_kdf::Scratch<AUTH_SCRATCH_BLOCK_CNT>>,
  ttl_ms: u64,
  epoch_li: RefCell<Vec<EpochRow>>,
  fail_li: RefCell<Vec<FailRow>>,
  stats: RefCell<AuthStats>,
}

impl AuthState {
  /// Creates one per-core authentication state with a fresh random boot key.
  #[must_use]
  pub fn new(ttl_ms: u64, max_byte: usize) -> Self {
    let mut boot_key = [0u8; 32];
    let _ = getrandom::fill(&mut boot_key);
    Self {
      boot_key,
      cache: RefCell::new(S3Fifo::new(max_byte.max(1024))),
      scratch: RefCell::new(drs_kdf::Scratch::new()),
      ttl_ms,
      epoch_li: RefCell::new(Vec::new()),
      fail_li: RefCell::new(Vec::new()),
      stats: RefCell::new(AuthStats::default()),
    }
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
    let mut epoch_li = self.epoch_li.borrow_mut();
    if let Some((_, _, epoch)) = epoch_li
      .iter_mut()
      .find(|(tenant, account, _)| *tenant == tenant_raw && *account == account_id)
    {
      *epoch = epoch.saturating_add(1);
      *epoch
    } else {
      epoch_li.push((tenant_raw, account_id, 1));
      1
    }
  }

  fn current_epoch(&self, tenant_raw: u64, account_id: u64) -> u64 {
    self
      .epoch_li
      .borrow()
      .iter()
      .find(|(tenant, account, _)| *tenant == tenant_raw && *account == account_id)
      .map_or(0, |(_, _, epoch)| *epoch)
  }

  fn cache_key(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    pw_hash: &[u8; 49],
    password: &[u8],
  ) -> [u8; 32] {
    let mut input = Vec::with_capacity(8 + 8 + 49 + password.len());
    input.extend_from_slice(&tenant_id.get().to_be_bytes());
    input.extend_from_slice(&account_id.to_be_bytes());
    input.extend_from_slice(pw_hash);
    input.extend_from_slice(password);
    *blake3::keyed_hash(&self.boot_key, &input).as_bytes()
  }

  fn fail_key(host: &str, user: &str) -> u64 {
    let mut input = Vec::with_capacity(host.len() + user.len() + 1);
    input.extend_from_slice(host.as_bytes());
    input.push(0);
    input.extend_from_slice(user.as_bytes());
    ihash::hash64(&input)
  }

  fn is_backed_off(&self, key: u64, now_ms: u64) -> bool {
    self
      .fail_li
      .borrow()
      .iter()
      .find(|(entry_key, ..)| *entry_key == key)
      .is_some_and(|(_, count, until)| *count >= AUTH_FAIL_LIMIT && now_ms < *until)
  }

  fn record_failure(&self, key: u64, now_ms: u64) {
    let mut fail_li = self.fail_li.borrow_mut();
    fail_li.retain(|(_, _, until)| *until > now_ms);
    if let Some((_, count, until)) = fail_li.iter_mut().find(|(entry_key, ..)| *entry_key == key) {
      *count = count.saturating_add(1);
      *until = now_ms.saturating_add(AUTH_FAIL_BACKOFF_MS);
    } else {
      if fail_li.len() >= AUTH_FAIL_CAP {
        fail_li.remove(0);
      }
      fail_li.push((key, 1, now_ms.saturating_add(AUTH_FAIL_BACKOFF_MS)));
    }
  }

  fn clear_failure(&self, key: u64) {
    self
      .fail_li
      .borrow_mut()
      .retain(|(entry_key, ..)| *entry_key != key);
  }

  fn bump_stat(&self, updater: impl FnOnce(&mut AuthStats)) {
    updater(&mut self.stats.borrow_mut());
  }

  /// Verifies one mailbox password and returns its authenticated principal.
  pub async fn authenticate<S: KvStore + Clone, O: ObjStore>(
    &self,
    plane: &MailPlane<S, O>,
    host: &str,
    user: &str,
    password: &[u8],
  ) -> Result<Option<MailPrincipal>> {
    let now_ms = anydb_mail_core::current_ms();
    let fail_key = Self::fail_key(host, user);
    if self.is_backed_off(fail_key, now_ms) {
      return Ok(None);
    }
    let Some((local_norm, domain_norm)) = split_mailbox(user)? else {
      self.record_failure(fail_key, now_ms);
      return Ok(None);
    };
    let Some((tenant_id, domain_id)) = lookup_global_domain(plane, &domain_norm).await? else {
      self.record_failure(fail_key, now_ms);
      return Ok(None);
    };
    let Some(domain) = plane.get_domain(tenant_id, domain_id).await? else {
      self.record_failure(fail_key, now_ms);
      return Ok(None);
    };
    if !domain.user_send_enabled {
      self.record_failure(fail_key, now_ms);
      return Ok(None);
    }
    let check = plane.get_domain_check(tenant_id, domain_id).await?;
    if !check.is_some_and(|check| check.send_gate_ok && check.verify_state == VERIFY_VERIFIED) {
      self.record_failure(fail_key, now_ms);
      return Ok(None);
    }
    let Some(account) = plane
      .account_by_local(tenant_id, domain_id, &local_norm)
      .await?
    else {
      self.record_failure(fail_key, now_ms);
      return Ok(None);
    };
    if !account.enabled || !account.send_enabled {
      self.record_failure(fail_key, now_ms);
      return Ok(None);
    }
    let Ok(pw_hash) = <[u8; 49]>::try_from(account.pw_hash.as_slice()) else {
      self.record_failure(fail_key, now_ms);
      return Ok(None);
    };
    let epoch = self.current_epoch(tenant_id.get(), account.account_id);
    let key = self.cache_key(tenant_id, account.account_id, &pw_hash, password);
    let cached = {
      let mut cache = self.cache.borrow_mut();
      cache.get(&key).and_then(|entry| {
        (entry.epoch == epoch && entry.expires_ms > now_ms && entry.pw_hash == pw_hash)
          .then(|| entry.principal.clone())
      })
    };
    if let Some(principal) = cached {
      self.bump_stat(|stats| {
        stats.cache_hit_cnt = stats.cache_hit_cnt.saturating_add(1);
      });
      self.clear_failure(fail_key);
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
      self.record_failure(fail_key, now_ms);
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
      epoch,
    };
    self.cache.borrow_mut().insert(key, entry, 256);
    self.clear_failure(fail_key);
    Ok(Some(principal))
  }
}

#[cfg(test)]
mod tests {
  use super::{AUTH_FAIL_CAP, AuthState};

  #[test]
  fn fail_backoff_table_prunes_expired_and_caps_growth() {
    let auth = AuthState::new(60_000, 16 * 1024);
    for idx in 0..(AUTH_FAIL_CAP as u64 + 256) {
      auth.record_failure(idx + 1, 100);
    }
    assert!(auth.fail_li.borrow().len() <= AUTH_FAIL_CAP);

    // Once existing backoff entries expire, recording one failure prunes them all.
    auth.record_failure(999_999, 10_000);
    assert_eq!(auth.fail_li.borrow().len(), 1);
  }
}
