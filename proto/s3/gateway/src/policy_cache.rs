//! Bounded O(1) SIEVE bucket policy compilation cache keyed by `bucket_id` with `SHA-256` + length
//! fingerprints.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::AuthSession;
use wsieve::WSieve;

use crate::{
  bucket_cfg::{BucketPolicyRecord, CFG_PAB, CFG_POLICY, PublicAccessBlockConfig},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{LoadedPolicyCtx, S3Store},
  policy_eval::{CompiledPolicy, compile_bucket_policy},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Default entry capacity of the per-store compiled bucket policy cache.
const POLICY_CACHE_CAP: usize = 256;

/// Uniform weight of one cached policy, so the weight limit mirrors the entry limit.
const POLICY_ENTRY_WEIGHT: usize = 1;

#[derive(Clone)]
struct CachedPolicy {
  policy_hash: u128,
  len: usize,
  compiled: Rc<CompiledPolicy>,
}

/// Bounded O(1) SIEVE cache mapping `bucket_id` to `(policy_hash, len, Rc<CompiledPolicy>)`.
///
/// Raw `policy_json` strings (up to 20 KiB each) are never retained in memory; hits validate
/// `(policy_hash, len)` in O(1) without rehashing and mark the entry visited, so a cold bucket
/// scan only clears that flag first and gives the hot entry a second chance before eviction.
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

  /// Returns the cached policy when its `(policy_hash, len)` fingerprint still matches.
  fn lookup(&self, bucket_id: u64, policy_hash: u128, len: usize) -> Option<Rc<CompiledPolicy>> {
    let mut cache = self.entries.borrow_mut();
    let entry = cache.get(&bucket_id)?;
    (entry.len == len && entry.policy_hash == policy_hash).then(|| Rc::clone(&entry.compiled))
  }

  /// Stores a compiled policy, letting SIEVE pick the victim when the cache is full.
  fn store(&self, bucket_id: u64, policy_hash: u128, len: usize, compiled: Rc<CompiledPolicy>) {
    let mut cache = self.entries.borrow_mut();
    let _ = cache.insert_on_evict(
      bucket_id,
      CachedPolicy {
        policy_hash,
        len,
        compiled,
      },
      POLICY_ENTRY_WEIGHT,
      |_, _, _| {},
    );
  }

  pub(crate) fn get_or_compile(
    &self,
    bucket_id: u64,
    policy_hash: u128,
    policy_json: &str,
  ) -> S3Result<Rc<CompiledPolicy>> {
    let len = policy_json.len();
    if let Some(compiled) = self.lookup(bucket_id, policy_hash, len) {
      return Ok(compiled);
    }
    match compile_bucket_policy(policy_json) {
      Ok(compiled) => {
        let next = Rc::new(compiled);
        self.store(bucket_id, policy_hash, len, Rc::clone(&next));
        Ok(next)
      }
      Err(err) => {
        self.evict(bucket_id);
        Err(err)
      }
    }
  }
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

  /// Loads and compiles the bucket policy context (`policy`, optional `PAB`, optional principal name).
  pub(crate) async fn load_policy_ctx(
    &self,
    session: &AuthSession,
    bucket_id: u64,
    is_anonymous: bool,
  ) -> S3Result<Option<LoadedPolicyCtx>> {
    let Some(rec) = self
      .load_bucket_cfg::<BucketPolicyRecord>(bucket_id, CFG_POLICY)
      .await?
    else {
      self.evict_policy_cache(bucket_id);
      return Ok(None);
    };

    let compiled =
      self
        .policy_cache
        .get_or_compile(bucket_id, rec.policy_hash, &rec.policy_json)?;
    let pab = if compiled.is_public {
      self
        .load_bucket_cfg::<PublicAccessBlockConfig>(bucket_id, CFG_PAB)
        .await?
    } else {
      None
    };
    let principal_name = if compiled.needs_principal_name && !is_anonymous {
      self
        .plane
        .get_principal(session.tenant_id, session.principal_id.get())
        .await?
        .map(|p| p.name)
    } else {
      None
    };
    Ok(Some((compiled, pab, principal_name)))
  }
}
