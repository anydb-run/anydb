//! Bucket configuration models (`CORS`, `Tagging`, `Policy`, `PublicAccessBlock`,
//! `Versioning`, `Lifecycle`, `Encryption`, `ObjectLock`) and handlers.

use anydb_base::crypto::sha256;
use anydb_spi_kv::{CdcSource, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use anydb_tenant::ResourceRecord;
use hio::srv::{Response, StatusCode};
use icode::{Decode, Encode};

use crate::{
  auth::{CAP_S3_ADMIN, CAP_S3_READ},
  epoch_alloc::jitter_backoff_sleep,
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err, retry_s3_kv},
  meta::{
    RETENTION_NONE, S3Store, SseAlg, bucket_cfg_key, bucket_lifecycle_lock_key, cors_route_key,
    push_unique_fence,
  },
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  xml_config::{
    parse_encryption_xml, parse_lifecycle_xml, parse_object_lock_xml, parse_tagging_xml,
    parse_versioning_xml, render_encryption_xml, render_lifecycle_xml, render_object_lock_xml,
    render_tagging_xml, render_versioning_xml,
  },
  xml_version::render_location_constraint,
};

pub(crate) const CFG_CORS: u8 = 1;
pub(crate) const CFG_TAGGING: u8 = 2;
pub(crate) const CFG_POLICY: u8 = 3;
pub(crate) const CFG_PAB: u8 = 4;
pub(crate) const CFG_VERSIONING: u8 = 5;
pub(crate) const CFG_LIFECYCLE: u8 = 6;
pub(crate) const CFG_ENCRYPTION: u8 = 7;
pub(crate) const CFG_OBJECT_LOCK: u8 = 8;
pub(crate) const CFG_QUOTA: u8 = 9;
pub(crate) const CFG_CORS_ROUTE: u8 = 10;
pub(crate) const CFG_NOTIFICATION: u8 = 11;

const CFG_CONFLICT_RETRIES: u8 = 31;

/// Bucket versioning state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
#[repr(u8)]
pub enum BucketVersioningState {
  /// Versioning has never been enabled (`""`).
  #[default]
  Unversioned = 0,
  /// Versioning is actively assigning unique version ids (`"Enabled"`).
  Enabled = 1,
  /// Versioning is suspended (`"Suspended"`, assigns `"null"`).
  Suspended = 2,
}

use crate::bucket_cors::cors_method_bit;

/// One CORS rule inside `CORSConfiguration`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct CorsRule {
  /// Optional rule identifier.
  pub id: String,
  /// Allowed origin patterns (exact or `*`).
  pub allowed_origins: Vec<String>,
  /// Allowed HTTP methods bitmask (`CORS_METHOD_GET..CORS_METHOD_HEAD`).
  pub allowed_methods: u8,
  /// Allowed request headers (exact or `*`).
  pub allowed_headers: Vec<String>,
  /// Headers exposed to browser clients.
  pub expose_headers: Vec<String>,
  /// Preflight cache max-age in seconds.
  #[icode(default)]
  pub max_age_seconds: Option<u32>,
}

impl CorsRule {
  /// Returns `true` when `method` (case-insensitive) is enabled in `allowed_methods`.
  #[must_use]
  pub fn has_method(&self, method: &str) -> bool {
    cors_method_bit(method).is_some_and(|bit| (self.allowed_methods & bit) != 0)
  }
}

/// Persisted bucket CORS configuration.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct CorsConfig {
  /// Ordered CORS rules.
  #[icode(default)]
  pub rules: Vec<CorsRule>,
}

/// Persisted bucket public access block flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
pub struct PublicAccessBlockConfig {
  /// Reject PUT ACLs granting public access.
  pub block_public_acls: bool,
  /// Ignore public ACLs on reads.
  pub ignore_public_acls: bool,
  /// Reject bucket policies granting public access.
  pub block_public_policy: bool,
  /// Restrict public bucket access via bucket policy.
  #[icode(default)]
  pub restrict_public_buckets: bool,
}

/// Persisted bucket policy document and public-status flag.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct BucketPolicyRecord {
  /// Raw JSON policy text.
  pub policy_json: String,
  /// Whether the policy allows public (`"*"`) principal access.
  #[icode(default)]
  pub is_public: bool,
  /// Compact 128-bit fingerprint of `policy_json` for O(1) cache verification.
  #[icode(default)]
  pub policy_hash: u128,
}

impl BucketPolicyRecord {
  /// Computes a deterministic 128-bit SHA-256 prefix fingerprint for `policy_json`.
  #[must_use]
  pub fn compute_policy_hash(policy_json: &str) -> u128 {
    let digest = sha256(policy_json.as_bytes());
    u128::from_be_bytes([
      digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
      digest[8], digest[9], digest[10], digest[11], digest[12], digest[13], digest[14], digest[15],
    ])
  }
}

/// One lifecycle rule inside `LifecycleConfiguration`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct LifecycleRule {
  /// Rule identifier.
  pub id: String,
  /// Key prefix filter.
  pub prefix: String,
  /// `true` = Enabled, `false` = Disabled.
  pub enabled: bool,
  /// Current-version expiration days.
  pub expiration_days: Option<u32>,
  /// Current-version expiration timestamp in epoch milliseconds.
  pub expiration_date: Option<u64>,
  /// Expired object delete marker cleanup flag.
  pub expired_object_delete_marker: bool,
  /// Noncurrent-version expiration days.
  pub noncurrent_days: Option<u32>,
  /// Abort incomplete multipart upload days after initiation.
  #[icode(default)]
  pub abort_multipart_days: Option<u32>,
  /// Whether the persisted filter was verified by the XML parser (legacy records default false).
  #[icode(default)]
  pub filter_verified: bool,
}

/// Persisted bucket lifecycle configuration.
///
/// Rules are validated and persisted under `CFG_LIFECYCLE`; background object/version
/// expiration execution runs as one step of the gateway periodic sweep loop.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct LifecycleConfig {
  /// Ordered lifecycle rules.
  #[icode(default)]
  pub rules: Vec<LifecycleRule>,
}

/// Persisted bucket default server-side encryption configuration.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct BucketEncryptionConfig {
  /// Encoded [`SseAlg`] wire tag (`1` = `AES256`, `2` = `aws:kms`).
  pub sse_algorithm: u8,
  /// Optional KMS key identifier.
  pub kms_key_id: String,
  /// Whether bucket key optimization is enabled.
  #[icode(default)]
  pub bucket_key_enabled: bool,
}

impl BucketEncryptionConfig {
  /// Decodes the compact `u8` tag into [`SseAlg`].
  #[must_use]
  pub const fn alg(&self) -> SseAlg {
    match self.sse_algorithm {
      1 => SseAlg::Aes256,
      2 => SseAlg::AwsKms,
      _ => SseAlg::None,
    }
  }
}

/// Persisted bucket object lock configuration.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct ObjectLockConfig {
  /// Whether Object Lock is enabled for the bucket.
  pub enabled: bool,
  /// Optional default retention mode (`0`=none, `1`=GOVERNANCE, `2`=COMPLIANCE).
  pub default_mode: u8,
  /// Optional default retention days.
  pub default_days: Option<u32>,
  /// Optional default retention years.
  #[icode(default)]
  pub default_years: Option<u32>,
}

/// Persisted bucket tag set.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct TagSetRecord {
  /// Ordered `(key, value)` pairs.
  #[icode(default)]
  pub tags: Vec<(String, String)>,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(crate) async fn load_bucket_cfg<T: for<'a> Decode<'a>>(
    &self,
    bucket_id: u64,
    kind: u8,
  ) -> S3Result<Option<T>> {
    let key = bucket_cfg_key(bucket_id, kind);
    let Some(raw) = retry_s3_kv(usize::from(CFG_CONFLICT_RETRIES) + 1, || async {
      self
        .plane
        .store()
        .get(&key, None, None)
        .await
        .map_err(S3Error::from)
    })
    .await?
    else {
      return Ok(None);
    };
    let val = icode::decode::<T>(&raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt bucket configuration"))?;
    Ok(Some(val))
  }

  async fn begin_bucket_cfg(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
  ) -> S3Result<B::Txn> {
    let mut txn = self.plane.store().begin(None).await?;
    let lock = bucket_lifecycle_lock_key(res.resource_id);
    if let Err(err) = txn
      .lock_keys(&[&lock], LockMode::Exclusive, LockWaitPolicy::Block, None)
      .await
    {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
    if let Err(err) = self.check_locked_bucket(session, res).await {
      let _ = txn.rollback().await;
      return Err(err);
    }
    Ok(txn)
  }

  pub(crate) async fn write_bucket_cfg(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
    kind: u8,
    encode: impl Fn() -> Option<Vec<u8>>,
  ) -> S3Result<()> {
    let bucket_id = res.resource_id;
    let kv = self.plane.store();
    let max_tries = usize::from(CFG_CONFLICT_RETRIES);
    for attempt in 0..=max_tries {
      let key = bucket_cfg_key(bucket_id, kind);
      let fence = kv.shard_fence(&key)?;
      let value = encode();
      let mut txn = match self.begin_bucket_cfg(session, res).await {
        Ok(t) => t,
        Err(err) if err.is_retryable() && attempt < max_tries => {
          jitter_backoff_sleep(attempt).await;
          continue;
        }
        Err(err) => return Err(err),
      };
      let put = value.is_some();
      match value {
        Some(bytes) => txn.put(key, bytes)?,
        None => txn.delete(key)?,
      }
      let result = if kind == CFG_CORS {
        let reverse = bucket_cfg_key(bucket_id, CFG_CORS_ROUTE);
        let route = cors_route_key(&res.name, res.tenant_id);
        let mut fences = vec![fence];
        push_unique_fence(kv, &mut fences, &reverse)?;
        push_unique_fence(kv, &mut fences, &route)?;
        if put {
          txn.put(reverse, icode::encode(&(res.tenant_id, res.name.as_str())))?;
          txn.put(route, bucket_id.to_be_bytes().to_vec())?;
        } else {
          txn.delete(reverse)?;
          txn.delete(route)?;
        }
        txn.commit(&fences, None).await
      } else {
        txn.commit(&[fence], None).await
      };
      match result {
        Ok(_) => return Ok(()),
        Err(err) if is_retryable_kv_err(&err) && attempt < max_tries => {
          jitter_backoff_sleep(attempt).await;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(S3Error::retryable_unavailable(
      "concurrent bucket configuration conflict",
    ))
  }

  /// Atomically initializes `Versioning = Enabled` and `ObjectLock = Enabled` in one transaction.
  pub(crate) async fn init_object_lock_bucket_cfgs(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
  ) -> S3Result<()> {
    let bucket_id = res.resource_id;
    let kv = self.plane.store();
    let k_ver = bucket_cfg_key(bucket_id, CFG_VERSIONING);
    let k_lock = bucket_cfg_key(bucket_id, CFG_OBJECT_LOCK);
    let lock_cfg = ObjectLockConfig {
      enabled: true,
      default_mode: RETENTION_NONE,
      default_days: None,
      default_years: None,
    };
    let mut txn = self.begin_bucket_cfg(session, res).await?;
    let mut fence_li = Vec::new();
    push_unique_fence(kv, &mut fence_li, &k_ver)?;
    push_unique_fence(kv, &mut fence_li, &k_lock)?;
    txn.put(k_ver, icode::encode(&BucketVersioningState::Enabled))?;
    txn.put(k_lock, icode::encode(&lock_cfg))?;
    txn.commit(&fence_li, None).await?;
    Ok(())
  }

  pub(crate) async fn write_guarded_bucket_cfg(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
    primary_kind: u8,
    guard_kind: u8,
    encode: impl Fn(Option<&[u8]>) -> S3Result<Vec<u8>>,
  ) -> S3Result<()> {
    let kv = self.plane.store();
    let mut retries = CFG_CONFLICT_RETRIES;
    loop {
      let mut txn = self.begin_bucket_cfg(session, res).await?;
      let primary = bucket_cfg_key(res.resource_id, primary_kind);
      let guard = bucket_cfg_key(res.resource_id, guard_kind);
      let raw = match txn.get(&guard, None).await {
        Ok(value) => value,
        Err(err) => {
          txn.rollback().await?;
          return Err(err.into());
        }
      };
      let value = match encode(raw.as_deref()) {
        Ok(value) => value,
        Err(err) => {
          txn.rollback().await?;
          return Err(err);
        }
      };
      let mut fence_li = Vec::with_capacity(2);
      push_unique_fence(kv, &mut fence_li, &primary)?;
      push_unique_fence(kv, &mut fence_li, &guard)?;
      txn.put(primary, value)?;
      // The snapshot predates the lifecycle lock. A changed guard must force a retry.
      match raw {
        Some(bytes) => txn.put(guard, bytes)?,
        None => txn.delete(guard)?,
      }
      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(()),
        Err(KvErr::Conflict) if retries > 0 => retries -= 1,
        Err(err) => return Err(err.into()),
      }
    }
  }

  pub(crate) async fn load_versioning_state(
    &self,
    bucket_id: u64,
  ) -> S3Result<BucketVersioningState> {
    Ok(
      self
        .load_bucket_cfg::<BucketVersioningState>(bucket_id, CFG_VERSIONING)
        .await?
        .unwrap_or(BucketVersioningState::Unversioned),
    )
  }

  /// `GET /{bucket}?location` — returns the bucket location constraint XML.
  pub async fn get_bucket_location(
    &self,
    session: &AuthSession,
    bucket: &str,
  ) -> S3Result<Response> {
    let _res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:GetBucketLocation",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let xml = render_location_constraint();
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(xml.into_bytes()),
    )
  }

  /// `GET /{bucket}?tagging`
  pub async fn get_bucket_tagging(
    &self,
    session: &AuthSession,
    bucket: &str,
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:GetBucketTagging",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let Some(rec) = self
      .load_bucket_cfg::<TagSetRecord>(res.resource_id, CFG_TAGGING)
      .await?
    else {
      return Err(S3Error::new(
        S3ErrCode::NoSuchTagSet,
        "The TagSet does not exist",
      ));
    };
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(render_tagging_xml(&rec.tags).into_bytes()),
    )
  }

  /// `PUT /{bucket}?tagging`
  pub async fn put_bucket_tagging(
    &self,
    session: &AuthSession,
    bucket: &str,
    body: &[u8],
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutBucketTagging",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    let cfg = TagSetRecord {
      tags: parse_tagging_xml(body)?,
    };
    self
      .write_bucket_cfg(session, &res, CFG_TAGGING, || Some(icode::encode(&cfg)))
      .await?;
    Ok(Response::new(StatusCode::NO_CONTENT))
  }

  /// `DELETE /{bucket}?tagging`
  pub async fn delete_bucket_tagging(
    &self,
    session: &AuthSession,
    bucket: &str,
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:DeleteBucketTagging",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    self
      .write_bucket_cfg(session, &res, CFG_TAGGING, || None)
      .await?;
    Ok(Response::new(StatusCode::NO_CONTENT))
  }

  /// `GET /{bucket}?versioning`
  pub async fn get_bucket_versioning(
    &self,
    session: &AuthSession,
    bucket: &str,
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:GetBucketVersioning",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let state = self.load_versioning_state(res.resource_id).await?;
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(render_versioning_xml(state).into_bytes()),
    )
  }

  /// `PUT /{bucket}?versioning`
  pub async fn put_bucket_versioning(
    &self,
    session: &AuthSession,
    bucket: &str,
    body: &[u8],
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutBucketVersioning",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    let next = parse_versioning_xml(body)?;
    self
      .write_guarded_bucket_cfg(session, &res, CFG_VERSIONING, CFG_OBJECT_LOCK, |lock_raw| {
        if next == BucketVersioningState::Suspended
          && let Some(raw) = lock_raw
        {
          let lock: ObjectLockConfig = icode::decode(raw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt bucket configuration"))?;
          if lock.enabled {
            return Err(S3Error::new(
              S3ErrCode::InvalidRequest,
              "cannot suspend versioning on an Object Lock enabled bucket",
            ));
          }
        }
        Ok(icode::encode(&next))
      })
      .await?;
    Ok(Response::new(StatusCode::OK))
  }

  /// `GET /{bucket}?lifecycle`
  pub async fn get_bucket_lifecycle(
    &self,
    session: &AuthSession,
    bucket: &str,
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:GetLifecycleConfiguration",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let Some(cfg) = self
      .load_bucket_cfg::<LifecycleConfig>(res.resource_id, CFG_LIFECYCLE)
      .await?
    else {
      return Err(S3Error::new(
        S3ErrCode::NoSuchLifecycleConfiguration,
        "The lifecycle configuration does not exist",
      ));
    };
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(render_lifecycle_xml(&cfg).into_bytes()),
    )
  }

  /// `PUT /{bucket}?lifecycle`
  pub async fn put_bucket_lifecycle(
    &self,
    session: &AuthSession,
    bucket: &str,
    body: &[u8],
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutLifecycleConfiguration",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    let cfg = parse_lifecycle_xml(body)?;
    self
      .write_bucket_cfg(session, &res, CFG_LIFECYCLE, || Some(icode::encode(&cfg)))
      .await?;
    Ok(Response::new(StatusCode::OK))
  }

  /// `DELETE /{bucket}?lifecycle`
  pub async fn delete_bucket_lifecycle(
    &self,
    session: &AuthSession,
    bucket: &str,
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutLifecycleConfiguration",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    self
      .write_bucket_cfg(session, &res, CFG_LIFECYCLE, || None)
      .await?;
    Ok(Response::new(StatusCode::NO_CONTENT))
  }

  /// `GET /{bucket}?encryption`
  pub async fn get_bucket_encryption(
    &self,
    session: &AuthSession,
    bucket: &str,
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:GetEncryptionConfiguration",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let Some(cfg) = self
      .load_bucket_cfg::<BucketEncryptionConfig>(res.resource_id, CFG_ENCRYPTION)
      .await?
    else {
      return Err(S3Error::new(
        S3ErrCode::ServerSideEncryptionConfigurationNotFoundError,
        "The server side encryption configuration was not found",
      ));
    };
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(render_encryption_xml(&cfg).into_bytes()),
    )
  }

  /// `PUT /{bucket}?encryption`
  pub async fn put_bucket_encryption(
    &self,
    session: &AuthSession,
    bucket: &str,
    body: &[u8],
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutEncryptionConfiguration",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    let cfg = parse_encryption_xml(body)?;
    // Persist default AES256 bucket encryption configuration; object writes still fail closed when unconfigured.
    if cfg.alg() != SseAlg::Aes256 {
      self
        .sse_provider
        .borrow()
        .ensure_supported(cfg.alg(), &cfg.kms_key_id)?;
    }
    self
      .write_bucket_cfg(session, &res, CFG_ENCRYPTION, || Some(icode::encode(&cfg)))
      .await?;
    Ok(Response::new(StatusCode::OK))
  }

  /// `DELETE /{bucket}?encryption`
  pub async fn delete_bucket_encryption(
    &self,
    session: &AuthSession,
    bucket: &str,
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutEncryptionConfiguration",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    self
      .write_bucket_cfg(session, &res, CFG_ENCRYPTION, || None)
      .await?;
    Ok(Response::new(StatusCode::NO_CONTENT))
  }

  /// `GET /{bucket}?object-lock`
  pub async fn get_object_lock(&self, session: &AuthSession, bucket: &str) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:GetBucketObjectLockConfiguration",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let Some(cfg) = self
      .load_bucket_cfg::<ObjectLockConfig>(res.resource_id, CFG_OBJECT_LOCK)
      .await?
      .filter(|c| c.enabled)
    else {
      return Err(S3Error::new(
        S3ErrCode::ObjectLockConfigurationNotFoundError,
        "Object Lock configuration does not exist for this bucket",
      ));
    };
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(render_object_lock_xml(&cfg).into_bytes()),
    )
  }

  /// `PUT /{bucket}?object-lock`
  pub async fn put_object_lock(
    &self,
    session: &AuthSession,
    bucket: &str,
    body: &[u8],
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutBucketObjectLockConfiguration",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    let cfg = parse_object_lock_xml(body)?;
    self
      .write_guarded_bucket_cfg(session, &res, CFG_OBJECT_LOCK, CFG_VERSIONING, |ver_raw| {
        let ver = match ver_raw {
          Some(raw) => icode::decode::<BucketVersioningState>(raw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt bucket configuration"))?,
          None => BucketVersioningState::Unversioned,
        };
        if ver != BucketVersioningState::Enabled {
          return Err(S3Error::new(
            S3ErrCode::InvalidRequest,
            "Object Lock requires bucket versioning to be Enabled",
          ));
        }
        Ok(icode::encode(&cfg))
      })
      .await?;
    Ok(Response::new(StatusCode::OK))
  }
}
