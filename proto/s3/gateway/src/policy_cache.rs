//! Bounded O(1) SIEVE bucket policy compilation cache keyed by `bucket_id` with `SHA-256` + length
//! fingerprints, KV version validation, and bounded compiled TTL caching.

use core::cell::RefCell;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::now_instant;
use anydb_spi_kv::{CdcSource, KeyVersion, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::TenantId;
use anydb_tenant::TenantPlane;
use hio_exec::try_join;
use wsieve::WSieve;

use crate::{
  bucket_cfg::{BucketPolicyRecord, CFG_PAB, CFG_POLICY, PublicAccessBlockConfig},
  error::{S3ErrCode, S3Error, S3Result, retry_s3_kv},
  meta::{LoadedPolicyCtx, S3Store, bucket_cfg_key, decode_cfg_exact},
  policy_eval::{CompiledPolicy, compile_bucket_policy},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Default entry capacity of the per-store compiled bucket policy cache.
const POLICY_CACHE_CAP: usize = 256;

/// Uniform weight of one cached policy, so the weight limit mirrors the entry limit.
const POLICY_ENTRY_WEIGHT: usize = 1;

/// Bounded TTL for compiled policy cache entries before requiring a fresh decode/compile.
const COMPILED_POLICY_TTL: Duration = Duration::from_secs(5);

/// Compatibility hook retained for auth callers; principal records are cached with KV
/// `KeyVersion` validation inside `TenantPlane::get_principal`.
pub(crate) fn cache_principal_name<S: KvStore + Clone>(
  _plane: &TenantPlane<S>,
  _tenant_id: TenantId,
  _principal_id: u64,
  _name: &str,
) {
}

/// Compatibility hook retained for store teardown; plane auth caches are evicted directly on
/// `TenantPlane::evict_auth_caches`.
pub(crate) fn evict_principal_names_for_plane<S: KvStore>(_plane: &TenantPlane<S>) {}

struct CachedPolicy {
  policy_hash: u128,
  len: usize,
  policy_version: Option<KeyVersion>,
  pab_version: Option<KeyVersion>,
  pab: Option<PublicAccessBlockConfig>,
  compiled: Rc<CompiledPolicy>,
  cached_at: Instant,
}

struct CompiledProbe {
  compiled: Rc<CompiledPolicy>,
  policy_version: Option<KeyVersion>,
  pab_version: Option<KeyVersion>,
  pab: Option<PublicAccessBlockConfig>,
}

/// Bounded O(1) SIEVE cache mapping `bucket_id` to
/// `(policy_hash, len, policy_version, pab_version, pab, Rc<CompiledPolicy>)`.
///
/// Raw `policy_json` strings (up to 20 KiB each) are never retained in memory; negative results
/// are never cached without KV verification, and compiled hits validate KV `KeyVersion` in O(1)
/// without decoding or rehashing while marking the entry visited so a cold scan gives hot entries
/// a second chance before eviction.
pub(crate) struct PolicyCache {
  entries: RefCell<WSieve<u64, CachedPolicy>>,
}

impl PolicyCache {
  /// Creates an empty cache whose arena is sized by the compile-time limits.
  ///
  /// The limits are asserted at compile time, so the only remaining failure is an arena that
  /// refuses the configured capacity; that surfaces as an S3 internal error.
  pub(crate) fn try_new() -> S3Result<Self> {
    const {
      assert!(POLICY_CACHE_CAP > 0 && POLICY_CACHE_CAP <= u32::MAX as usize);
    }
    let entries = WSieve::try_new(POLICY_CACHE_CAP, POLICY_CACHE_CAP).map_err(|err| {
      S3Error::new(
        S3ErrCode::InternalError,
        format!("policy cache arena unavailable: {err}"),
      )
    })?;
    Ok(Self {
      entries: RefCell::new(entries),
    })
  }

  pub(crate) fn evict(&self, bucket_id: u64) {
    let mut cache = self.entries.borrow_mut();
    let _ = cache.remove(&bucket_id);
  }

  fn probe(&self, bucket_id: u64) -> Option<CompiledProbe> {
    let mut cache = self.entries.borrow_mut();
    let now = now_instant();
    match cache.get(&bucket_id) {
      Some(entry) if now.saturating_duration_since(entry.cached_at) < COMPILED_POLICY_TTL => {
        Some(CompiledProbe {
          compiled: Rc::clone(&entry.compiled),
          policy_version: entry.policy_version,
          pab_version: entry.pab_version,
          pab: entry.pab,
        })
      }
      Some(_) => {
        let _ = cache.remove(&bucket_id);
        None
      }
      None => None,
    }
  }

  /// Returns the cached policy when its `(policy_hash, len)` fingerprint still matches.
  fn lookup(&self, bucket_id: u64, policy_hash: u128, len: usize) -> Option<Rc<CompiledPolicy>> {
    let mut cache = self.entries.borrow_mut();
    match cache.get_mut(&bucket_id)? {
      entry if entry.len == len && entry.policy_hash == policy_hash => {
        entry.cached_at = now_instant();
        Some(Rc::clone(&entry.compiled))
      }
      _ => None,
    }
  }

  /// Stores a compiled policy and its KV version metadata, letting SIEVE evict on overflow.
  fn store(
    &self,
    bucket_id: u64,
    policy_hash: u128,
    len: usize,
    policy_version: Option<KeyVersion>,
    compiled: Rc<CompiledPolicy>,
  ) {
    let mut cache = self.entries.borrow_mut();
    let _ = cache.insert_on_evict(
      bucket_id,
      CachedPolicy {
        policy_hash,
        len,
        policy_version,
        pab_version: None,
        pab: None,
        compiled,
        cached_at: now_instant(),
      },
      POLICY_ENTRY_WEIGHT,
      |_, _, _| {},
    );
  }

  fn update_versions(
    &self,
    bucket_id: u64,
    policy_version: Option<KeyVersion>,
    pab_version: Option<KeyVersion>,
    pab: Option<PublicAccessBlockConfig>,
  ) {
    let mut cache = self.entries.borrow_mut();
    if let Some(entry) = cache.get_mut(&bucket_id) {
      if policy_version.is_some() {
        entry.policy_version = policy_version;
      }
      entry.pab_version = pab_version;
      entry.pab = pab;
      entry.cached_at = now_instant();
    }
  }

  pub(crate) fn get_or_compile_versioned(
    &self,
    bucket_id: u64,
    policy_hash: u128,
    policy_json: &str,
    policy_version: Option<KeyVersion>,
  ) -> S3Result<Rc<CompiledPolicy>> {
    let len = policy_json.len();
    if let Some(compiled) = self.lookup(bucket_id, policy_hash, len) {
      self.update_versions(bucket_id, policy_version, None, None);
      return Ok(compiled);
    }
    match compile_bucket_policy(policy_json) {
      Ok(compiled) => {
        let next = Rc::new(compiled);
        self.store(
          bucket_id,
          policy_hash,
          len,
          policy_version,
          Rc::clone(&next),
        );
        Ok(next)
      }
      Err(err) => {
        self.evict(bucket_id);
        Err(err)
      }
    }
  }
}

fn decode_policy_record(raw: &[u8]) -> S3Result<BucketPolicyRecord> {
  decode_cfg_exact(raw)
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt bucket configuration"))
}

fn decode_pab_config(raw: &[u8]) -> S3Result<PublicAccessBlockConfig> {
  decode_cfg_exact(raw)
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt bucket configuration"))
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Evicts any cached compiled bucket policy for `bucket_id`.
  pub(crate) fn evict_policy_cache(&self, bucket_id: u64) {
    self.policy_cache.evict(bucket_id);
  }

  async fn load_policy_key_versioned(
    &self,
    policy_key: &[u8],
  ) -> S3Result<Option<anydb_spi_kv::VersionedVal>> {
    retry_s3_kv(32, || async {
      self
        .plane
        .store()
        .get_versioned(policy_key, None, None)
        .await
        .map_err(S3Error::from)
    })
    .await
  }

  async fn load_pab_versioned(
    &self,
    pab_key: &[u8],
  ) -> S3Result<(Option<KeyVersion>, Option<PublicAccessBlockConfig>)> {
    let vv = retry_s3_kv(32, || async {
      self
        .plane
        .store()
        .get_versioned(pab_key, None, None)
        .await
        .map_err(S3Error::from)
    })
    .await?;
    match vv {
      Some(pv) => Ok((Some(pv.version), Some(decode_pab_config(&pv.val)?))),
      None => Ok((None, None)),
    }
  }

  /// Loads and compiles the bucket policy context (`policy`, optional `PAB`, optional principal name).
  pub(crate) async fn load_policy_ctx(
    &self,
    session: &AuthSession,
    bucket_id: u64,
    is_anonymous: bool,
  ) -> S3Result<Option<LoadedPolicyCtx>> {
    if self.plane.is_retired_gate(session.tenant_id) {
      self.policy_cache.evict(bucket_id);
      return Ok(None);
    }
    let policy_key = bucket_cfg_key(bucket_id, CFG_POLICY);
    let pab_key = bucket_cfg_key(bucket_id, CFG_PAB);
    let mut prefetched_principal: Option<Option<String>> = None;

    let (compiled, pab) = match self.policy_cache.probe(bucket_id) {
      Some(hit) if hit.compiled.is_public => {
        let fetch_principal = hit.compiled.needs_principal_name && !is_anonymous;
        let (policy_vv, pab_vv, principal_res) = if fetch_principal {
          let ((p_vv, pab_vv), p_name) = try_join(
            try_join(
              self.load_policy_key_versioned(&policy_key),
              retry_s3_kv(32, || async {
                self
                  .plane
                  .store()
                  .get_versioned(&pab_key, None, None)
                  .await
                  .map_err(S3Error::from)
              }),
            ),
            async {
              self
                .plane
                .get_principal(session.tenant_id, session.principal_id.get())
                .await
                .map(|p| p.map(|rec| rec.name))
                .map_err(S3Error::from)
            },
          )
          .await?;
          (p_vv, pab_vv, Some(p_name))
        } else {
          let (p_vv, pab_vv) = try_join(
            self.load_policy_key_versioned(&policy_key),
            retry_s3_kv(32, || async {
              self
                .plane
                .store()
                .get_versioned(&pab_key, None, None)
                .await
                .map_err(S3Error::from)
            }),
          )
          .await?;
          (p_vv, pab_vv, None)
        };
        prefetched_principal = principal_res;
        let Some(vv) = policy_vv else {
          self.policy_cache.evict(bucket_id);
          return Ok(None);
        };
        if hit.policy_version == Some(vv.version) {
          let pab = match pab_vv {
            Some(pv) if hit.pab_version == Some(pv.version) => hit.pab,
            Some(pv) => {
              let cfg = decode_pab_config(&pv.val)?;
              self
                .policy_cache
                .update_versions(bucket_id, None, Some(pv.version), Some(cfg));
              Some(cfg)
            }
            None => {
              if hit.pab_version.is_some() || hit.pab.is_some() {
                self
                  .policy_cache
                  .update_versions(bucket_id, None, None, None);
              }
              None
            }
          };
          (hit.compiled, pab)
        } else {
          let rec = decode_policy_record(&vv.val)?;
          let compiled = self.policy_cache.get_or_compile_versioned(
            bucket_id,
            rec.policy_hash,
            &rec.policy_json,
            Some(vv.version),
          )?;
          let pab = if compiled.is_public {
            match pab_vv {
              Some(pv) if hit.pab_version == Some(pv.version) && hit.pab.is_some() => {
                self.policy_cache.update_versions(
                  bucket_id,
                  Some(vv.version),
                  Some(pv.version),
                  hit.pab,
                );
                hit.pab
              }
              Some(pv) => {
                let cfg = decode_pab_config(&pv.val)?;
                self.policy_cache.update_versions(
                  bucket_id,
                  Some(vv.version),
                  Some(pv.version),
                  Some(cfg),
                );
                Some(cfg)
              }
              None => {
                self
                  .policy_cache
                  .update_versions(bucket_id, Some(vv.version), None, None);
                None
              }
            }
          } else {
            None
          };
          (compiled, pab)
        }
      }
      Some(hit) => {
        let fetch_principal = hit.compiled.needs_principal_name && !is_anonymous;
        let (policy_vv, principal_res) = if fetch_principal {
          let (p_vv, p_name) = try_join(self.load_policy_key_versioned(&policy_key), async {
            self
              .plane
              .get_principal(session.tenant_id, session.principal_id.get())
              .await
              .map(|p| p.map(|rec| rec.name))
              .map_err(S3Error::from)
          })
          .await?;
          (p_vv, Some(p_name))
        } else {
          (self.load_policy_key_versioned(&policy_key).await?, None)
        };
        prefetched_principal = principal_res;
        let Some(vv) = policy_vv else {
          self.policy_cache.evict(bucket_id);
          return Ok(None);
        };
        if hit.policy_version == Some(vv.version) {
          (hit.compiled, None)
        } else {
          let rec = decode_policy_record(&vv.val)?;
          let compiled = self.policy_cache.get_or_compile_versioned(
            bucket_id,
            rec.policy_hash,
            &rec.policy_json,
            Some(vv.version),
          )?;
          let pab = if compiled.is_public {
            let (pab_ver, pab_cfg) = self.load_pab_versioned(&pab_key).await?;
            self
              .policy_cache
              .update_versions(bucket_id, Some(vv.version), pab_ver, pab_cfg);
            pab_cfg
          } else {
            None
          };
          (compiled, pab)
        }
      }
      None => {
        let Some(vv) = self.load_policy_key_versioned(&policy_key).await? else {
          return Ok(None);
        };
        let rec = decode_policy_record(&vv.val)?;
        let compiled = self.policy_cache.get_or_compile_versioned(
          bucket_id,
          rec.policy_hash,
          &rec.policy_json,
          Some(vv.version),
        )?;
        let pab = if compiled.is_public {
          let (pab_ver, pab_cfg) = self.load_pab_versioned(&pab_key).await?;
          self
            .policy_cache
            .update_versions(bucket_id, Some(vv.version), pab_ver, pab_cfg);
          pab_cfg
        } else {
          None
        };
        (compiled, pab)
      }
    };

    let principal_name = if compiled.needs_principal_name && !is_anonymous {
      match prefetched_principal {
        Some(name) => name,
        None => self
          .plane
          .get_principal(session.tenant_id, session.principal_id.get())
          .await?
          .map(|p| p.name),
      }
    } else {
      None
    };
    Ok(Some((compiled, pab, principal_name)))
  }
}
