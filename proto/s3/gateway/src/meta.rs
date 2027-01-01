//! Shared S3 gateway store, `EngineAdapterSpi`, KV `b'o'` keys, and authorization helpers.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{crypto::random_fill, now_ms};
use anydb_obj_s3::{
  BlobRef, BucketNotifyDecl, ObjectCurrentRecord, Placement, key::object_current_key,
};
use anydb_spi_kv::{CdcSource, KvErr, KvStore, KvTxn};
use anydb_spi_obj::{
  MAX_SMALL_OBJ_BYTE, ObjKey, ObjStore, ObjStreamStore, is_valid_s3_bucket_name,
};
use anydb_spi_proto::{EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::{AuthSession, CapMask};
use anydb_spi_type::{EngineId, ResourceId};
use anydb_tenant::{TenantPlane, is_grant_active};
use hio_exec::try_join;
use icode::{Decode, Encode};

use crate::{
  auth::{CAP_S3_WRITE, check_gate_fresh_synced, refresh_tenant_state},
  bucket_cfg::PublicAccessBlockConfig,
  bucket_cleanup::RetiredLockCheck,
  checksum::SseKeyProvider,
  epoch_alloc::{
    EPOCH_ALLOC_RETRIES, EpochAllocWindow, is_retryable_tenant_err, jitter_backoff_sleep,
  },
  error::{S3ErrCode, S3Error, S3Result, retry_s3_kv},
  multipart_copy::{inflight_register_writer, inflight_unregister_writer},
  pack::{PackBatchState, pack_register_writer, pack_unregister_writer},
  policy_cache::{PolicyCache, evict_principal_names_for_plane},
  policy_eval::{
    CallerSession, CompiledPolicy, PolicyDecision, PolicyEvalReq, evaluate_bucket_policy,
  },
  usage_quota::{
    NoopQuotaLease, NoopUsageSink, S3QuotaLeaseSpi, S3QuotaLedger, S3UsageAccumulator, S3UsageSink,
  },
};
pub use crate::{
  keys::*,
  meta_bin::*,
  multipart_copy::{
    OBJ_WRITE_INTENT, WriteIntentRecord, WriteIntentState, WriteIntentTarget, write_intent_key,
  },
  version_id::*,
};

/// Default bucket resource namespace inside a tenant.
pub const DEFAULT_BUCKET_NS: &str = "default";

/// Retention lock mode persisted on objects and defaults.
pub const RETENTION_NONE: u8 = 0;
/// Governance retention mode (bypassable with header + permission).
pub const RETENTION_GOVERNANCE: u8 = 1;
/// Compliance retention mode (immutable until expiry).
pub const RETENTION_COMPLIANCE: u8 = 2;

/// Active multipart upload metadata row (bucket_id and u64 upload_id live in the KV key).
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct MultipartUploadRecord {
  /// Target logical object key.
  pub key: String,
  /// Content-Type supplied at initiation.
  pub content_type: String,
  /// Requested checksum algorithm (`0` = none).
  pub checksum_alg: u8,
  /// Unified SSE-S3/SSE-KMS/SSE-C metadata.
  pub sse: SseMeta,
  /// Sparse optional attributes (`user_meta`, tags, HTTP standard headers, object lock).
  pub opt: Option<ObjectOptMeta>,
  /// Creation timestamp in epoch ms.
  #[icode(default)]
  pub created_ms: u64,
}

/// Uploaded multipart part metadata row.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct MultipartPartRecord {
  /// 1-based part number.
  pub part_number: u32,
  /// Payload length in bytes.
  pub size_byte: u64,
  /// Full 128-bit part ETag bytes.
  pub etag: [u8; 16],
  /// Castagnoli CRC32C checksum of the part.
  pub crc32c: u32,
  /// Optional binary S3 checksum digest (`None` when unset).
  pub checksum: Option<ChecksumDigest>,
  /// Compact `ObjStore` coordinate for parts `> INLINE_MAX_BYTE` (`None` when inline).
  pub blob_coord: Option<ScopedBlobCoord>,
  /// Stored payload length in bytes (after optional SSE-C sealing).
  pub stored_byte: u64,
  /// Upload timestamp in epoch ms.
  pub updated_ms: u64,
  /// Inline payload for parts `<= INLINE_MAX_BYTE`.
  #[icode(default)]
  pub inline_data: Vec<u8>,
}

impl MultipartPartRecord {
  /// Only retirement owns every part in the bucket. Otherwise the KV key
  /// and the upload being processed determine the exact logical part.
  pub(crate) fn check_scope(&self, bucket_id: u64, upload: Option<(u64, &[u8])>) -> S3Result<()> {
    if let Some((_, key)) = upload
      && decode_mp_part_num(key) != Some(self.part_number)
    {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "multipart part number does not match its key",
      ));
    }
    if let Some(coord) = self.blob_coord
      && (coord.bucket_id != bucket_id
        || coord.kind != BLOB_KIND_PART
        || upload.is_some_and(|(uid, _)| {
          coord.key_hash != ScopedBlobCoord::part_hash(uid, self.part_number)
        }))
    {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "multipart blob does not belong to this part",
      ));
    }
    Ok(())
  }

  /// Formats the unquoted part ETag.
  #[must_use]
  pub fn etag_str(&self) -> String {
    format_etag_bytes(&self.etag, 0)
  }
}

/// Shared blob reference count row enabling zero-copy `CopyObject` and safe reclamation.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct BlobEntry {
  /// Allocated blob identifier.
  pub blob_id: u64,
  /// Compact `ObjStore` blob coordinate.
  pub blob_coord: ScopedBlobCoord,
  /// Live reference count across `ObjectCurrentRecord`s.
  pub ref_cnt: u32,
  /// Castagnoli CRC32C checksum of the blob bytes.
  pub crc32c: u32,
  /// Payload byte length.
  #[icode(default)]
  pub size_byte: u64,
}

/// Transactional outbox sink forwarding `EventEmitSpi` writes into `KvStore::Txn` with shard fencing.
pub struct GatewayTxnSink<'a, K: KvStore, F: FenceSink> {
  kv: &'a K,
  txn: &'a mut K::Txn,
  fences: &'a mut F,
}

impl<'a, K: KvStore, F: FenceSink> GatewayTxnSink<'a, K, F> {
  /// Creates a new sink bound to `txn` and `fence_li`.
  pub fn new(kv: &'a K, txn: &'a mut K::Txn, fences: &'a mut F) -> Self {
    Self { kv, txn, fences }
  }
}

impl<K: KvStore, F: FenceSink> EventTxnSink for GatewayTxnSink<'_, K, F> {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self
      .fences
      .push_key(self.kv, &key)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
    self
      .txn
      .put(key, value)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))
  }
}

/// A lost commit reply leaves the new blob potentially referenced. Disarm only
/// its failure cleanup before converting the KV result to an HTTP diagnostic.
pub(crate) fn publication_error(err: KvErr, cleanup: &mut Option<ObjKey>) -> S3Error {
  if err == KvErr::Undetermined {
    *cleanup = None;
  }
  err.into()
}

/// Default streaming byte-range window per `ObjStreamStore::get_stream` call (4 MiB).
pub(crate) const DEFAULT_STREAM_RANGE_WINDOW_BYTE: u64 = MAX_SMALL_OBJ_BYTE as u64;

/// Combines a bucket policy evaluation outcome with bucket RBAC (`rbac_ok`) and caller capability.
#[must_use]
pub(crate) const fn eval_auth_decision(
  decision: PolicyDecision,
  rbac_ok: bool,
  session_has_cap: bool,
) -> bool {
  match decision {
    PolicyDecision::ExplicitDeny => false,
    PolicyDecision::ExplicitAllow => session_has_cap,
    PolicyDecision::Default => rbac_ok,
  }
}

pub(crate) type LoadedPolicyCtx = (
  Rc<CompiledPolicy>,
  Option<PublicAccessBlockConfig>,
  Option<String>,
);

pub(crate) struct PreparedBucketAuth {
  pub(crate) res: anydb_tenant::ResourceRecord,
  pub(crate) rbac_ok: bool,
  pub(crate) policy_ctx: Option<LoadedPolicyCtx>,
}

/// Bucket-instance binding of notification declarations and trigger rule ids persisted under `CFG_NOTIFICATION`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct BucketNotificationBinding {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Bucket name.
  pub bucket: String,
  /// Trigger rule ids owned by this bucket instance.
  #[icode(default)]
  pub rule_ids: Vec<u64>,
  /// Canonical notification rule declarations owned by this bucket instance.
  #[icode(default)]
  pub decl_li: Vec<BucketNotifyDecl>,
}

/// Verifies payload placement invariants between a blob reference and its coordinate.
pub(crate) fn validate_blob_placement(
  placement: Placement,
  blob_ref: Option<&BlobRef>,
  blob_coord: Option<&ScopedBlobCoord>,
) -> S3Result<()> {
  if placement == Placement::Inline {
    if blob_coord.is_some() {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "inline object carries out-of-line blob coordinate",
      ));
    }
    return Ok(());
  }
  let (Some(bref), Some(coord)) = (blob_ref, blob_coord) else {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "out-of-line object missing blob reference or coordinate",
    ));
  };
  if bref.blob_id != coord.ver {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "blob reference id does not match blob coordinate",
    ));
  }
  Ok(())
}

/// Verifies that a current object row and its extra metadata describe one payload placement.
pub fn validate_current_extra_pair(
  cur: &ObjectCurrentRecord,
  ex: Option<&ObjectExtraMeta>,
) -> S3Result<()> {
  match ex {
    Some(extra) => validate_blob_placement(
      cur.placement,
      cur.blob_ref.as_ref(),
      extra.blob_coord.as_ref(),
    ),
    None if cur.placement == Placement::Inline => Ok(()),
    None => Err(S3Error::new(
      S3ErrCode::InternalError,
      "missing ObjectExtraMeta for out-of-line object",
    )),
  }
}

/// Core S3 metadata and object store coordinator.
pub struct S3Store<B: KvStore, O, S = NoopUsageSink, L = NoopQuotaLease> {
  pub(crate) plane: TenantPlane<B>,
  pub(crate) obj: O,
  pub(crate) usage: Rc<S3UsageAccumulator<S>>,
  pub(crate) quota: Rc<S3QuotaLedger<L>>,
  pub(crate) stream_range_window_bytes: Cell<u64>,
  pub(crate) sweep_cursors: RefCell<[Option<Vec<u8>>; 3]>,
  pub(crate) retired_lock_state: RefCell<Option<RetiredLockCheck>>,
  pub(crate) policy_cache: PolicyCache,
  pub(crate) sse_provider: RefCell<SseKeyProvider>,
  /// Per-core lockless pack micro-batch accumulator.
  pub(crate) pack_acc: RefCell<PackBatchState>,
  /// Per-core epoch window for `s3_blob` ids.
  pub(crate) blob_id_win: RefCell<EpochAllocWindow>,
  /// Per-core epoch window for `s3_upload` ids.
  pub(crate) upload_id_win: RefCell<EpochAllocWindow>,
  /// Per-store identity recorded on persistent write intents.
  pub(crate) writer_id: u64,
}

impl<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + ObjStreamStore + Clone + 'static>
  S3Store<B, O, NoopUsageSink, NoopQuotaLease>
{
  /// Builds an `S3Store` backed by `kv` and `obj` with default no-op usage/lease hooks.
  pub fn new(kv: B, obj: O) -> S3Result<Self> {
    Self::new_with_hooks(
      kv,
      obj,
      Rc::new(S3UsageAccumulator::default()),
      Rc::new(S3QuotaLedger::default()),
    )
  }
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Builds an `S3Store` with caller-supplied usage accumulator and quota ledger.
  pub fn new_with_hooks(
    kv: B,
    obj: O,
    usage: Rc<S3UsageAccumulator<S>>,
    quota: Rc<S3QuotaLedger<L>>,
  ) -> S3Result<Self> {
    let plane = TenantPlane::new(kv)?;
    let mut writer_buf = [0u8; 8];
    random_fill(&mut writer_buf)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "writer id RNG unavailable"))?;
    let writer_id = u64::from_be_bytes(writer_buf).max(1);
    inflight_register_writer(writer_id);
    pack_register_writer(writer_id);
    Ok(Self {
      plane,
      obj,
      usage,
      quota,
      stream_range_window_bytes: Cell::new(DEFAULT_STREAM_RANGE_WINDOW_BYTE),
      sweep_cursors: RefCell::new([None, None, None]),
      retired_lock_state: RefCell::new(None),
      policy_cache: PolicyCache::try_new()?,
      sse_provider: RefCell::new(SseKeyProvider::default()),
      pack_acc: RefCell::new(PackBatchState::default()),
      blob_id_win: RefCell::new(EpochAllocWindow::default()),
      upload_id_win: RefCell::new(EpochAllocWindow::default()),
      writer_id,
    })
  }

  /// Replaces the SSE-S3 / SSE-KMS key wrapper configuration for this per-core store.
  pub fn set_sse_provider(&self, provider: SseKeyProvider) {
    *self.sse_provider.borrow_mut() = provider;
  }

  pub(crate) fn set_stream_range_window_bytes(&self, window_bytes: u64) {
    self
      .stream_range_window_bytes
      .set(window_bytes.clamp(1, DEFAULT_STREAM_RANGE_WINDOW_BYTE));
  }

  /// Borrows the underlying tenant control plane.
  #[must_use]
  pub(crate) const fn plane(&self) -> &TenantPlane<B> {
    &self.plane
  }

  async fn alloc_epoch_id(
    &self,
    win: &RefCell<EpochAllocWindow>,
    category: &[u8],
  ) -> S3Result<u64> {
    if let Some(id) = win.borrow_mut().take_cached() {
      return Ok(id);
    }
    let mut last_err = None;
    for attempt in 0..EPOCH_ALLOC_RETRIES {
      if let Some(id) = win.borrow_mut().take_cached() {
        return Ok(id);
      }
      match self.plane.alloc_global(category).await {
        Ok(epoch) => return Ok(win.borrow_mut().install_and_take(epoch)),
        Err(err) if is_retryable_tenant_err(&err) && attempt + 1 < EPOCH_ALLOC_RETRIES => {
          last_err = Some(err);
          jitter_backoff_sleep(attempt).await;
        }
        Err(err) => return Err(err.into()),
      }
    }
    match last_err {
      Some(err) => Err(err.into()),
      None => Err(S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "global id allocation busy",
      )),
    }
  }

  /// Allocates a unique `s3_blob` identifier from the per-core epoch window.
  pub(crate) async fn alloc_blob_id(&self) -> S3Result<u64> {
    self.alloc_epoch_id(&self.blob_id_win, b"s3_blob").await
  }

  /// Allocates a unique `s3_upload` identifier from the per-core epoch window.
  pub(crate) async fn alloc_upload_id(&self) -> S3Result<u64> {
    self.alloc_epoch_id(&self.upload_id_win, b"s3_upload").await
  }

  pub(crate) fn evaluate_loaded_policy(
    policy_ctx: Option<&LoadedPolicyCtx>,
    caller: CallerSession<'_>,
    bucket: &str,
    action: &str,
    key: Option<&str>,
    prefix: Option<&str>,
  ) -> PolicyDecision {
    let Some((compiled, pab, principal_name)) = policy_ctx else {
      return PolicyDecision::Default;
    };
    let req = PolicyEvalReq {
      tenant_id: caller.session.tenant_id.get(),
      principal_id: caller.session.principal_id.get(),
      principal_name: principal_name.as_deref(),
      is_anonymous: caller.is_anonymous,
      action,
      bucket,
      key,
      prefix,
    };
    evaluate_bucket_policy(compiled, *pab, &req)
  }

  pub(crate) async fn has_bucket_grant(
    &self,
    session: &AuthSession,
    rid: ResourceId,
    cap: CapMask,
  ) -> S3Result<bool> {
    if session.is_system {
      return Ok(true);
    }
    if !session.cap_mask.contains(cap) {
      return Ok(false);
    }
    let tid = session.tenant_id;
    let grant = self
      .plane
      .get_grant(tid, Some(rid.get()), session.principal_id.get())
      .await?;
    Ok(grant.is_some_and(|g| {
      is_grant_active(g.expires_ms, now_ms()) && CapMask::from_raw(g.cap_mask).contains(cap)
    }))
  }

  /// Resolves an active bucket, checks tenant gate/quota, and snapshots RBAC and bucket policy once.
  pub(crate) async fn prepare_bucket_auth(
    &self,
    caller: CallerSession<'_>,
    bucket: &str,
    cap: CapMask,
  ) -> S3Result<PreparedBucketAuth> {
    if !is_valid_s3_bucket_name(bucket) {
      return Err(S3Error::new(
        S3ErrCode::InvalidBucketName,
        "invalid bucket name",
      ));
    }
    retry_s3_kv(8, || async {
      self.prepare_bucket_auth_once(caller, bucket, cap).await
    })
    .await
  }

  async fn prepare_bucket_auth_once(
    &self,
    caller: CallerSession<'_>,
    bucket: &str,
    cap: CapMask,
  ) -> S3Result<PreparedBucketAuth> {
    let session = caller.session;
    if self
      .plane
      .cached_gate_if_present(session.tenant_id)
      .is_none()
      || !self.plane.has_cached_tenant(session.tenant_id)
    {
      refresh_tenant_state(&self.plane, session.tenant_id).await?;
    }
    let Some(res) = self
      .plane
      .resource_by_name(
        session.tenant_id,
        DEFAULT_BUCKET_NS,
        EngineId::S3.get(),
        bucket,
      )
      .await?
    else {
      return Err(S3Error::new(
        S3ErrCode::NoSuchBucket,
        "bucket does not exist",
      ));
    };
    let Some(rid) = ResourceId::new(res.resource_id) else {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "zero bucket resource id",
      ));
    };
    let gate = match self.plane.check_gate_fresh(session.tenant_id) {
      Ok(gate) => gate,
      Err(_) => check_gate_fresh_synced(&self.plane, session.tenant_id).await?,
    };
    if gate.suspended || !gate.engine_mask.contains(EngineId::S3) {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "S3 engine disabled or tenant suspended",
      ));
    }
    if gate.quota_exceeded {
      if (cap.raw() & CAP_S3_WRITE) != 0 {
        return Err(S3Error::new(
          S3ErrCode::QuotaExceeded,
          "tenant storage quota exceeded",
        ));
      }
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "tenant quota exceeded",
      ));
    }
    let (rbac_ok, policy_ctx) = if caller.is_anonymous {
      (
        false,
        self.load_policy_ctx(session, res.resource_id, true).await?,
      )
    } else {
      try_join(
        self.has_bucket_grant(session, rid, cap),
        self.load_policy_ctx(session, res.resource_id, false),
      )
      .await?
    };
    Ok(PreparedBucketAuth {
      res,
      rbac_ok,
      policy_ctx,
    })
  }

  async fn authorize_bucket_target_actions(
    &self,
    caller: CallerSession<'_>,
    target: BucketAuthTarget<'_>,
  ) -> S3Result<anydb_tenant::ResourceRecord> {
    let auth = self
      .prepare_bucket_auth(caller, target.bucket, target.cap)
      .await?;
    let session_has_cap = caller.session.cap_mask.contains(target.cap);
    for &action in target.actions {
      let decision = Self::evaluate_loaded_policy(
        auth.policy_ctx.as_ref(),
        caller,
        target.bucket,
        action,
        target.key,
        target.prefix,
      );
      if !eval_auth_decision(decision, auth.rbac_ok, session_has_cap) {
        return Err(S3Error::new(
          S3ErrCode::AccessDenied,
          "principal denied by RBAC or bucket policy",
        ));
      }
    }
    Ok(auth.res)
  }

  /// Resolves an active bucket and authorizes a primary object `action` plus an optional secondary action.
  pub(crate) async fn authorize_object_actions(
    &self,
    session: &AuthSession,
    req: ObjectActionsReq<'_>,
  ) -> S3Result<anydb_tenant::ResourceRecord> {
    let pair = [req.action, req.extra_action.unwrap_or(req.action)];
    let slice = if req.extra_action.is_some() {
      &pair[..]
    } else {
      &pair[..1]
    };
    self
      .authorize_bucket_target_actions(
        CallerSession::signed(session),
        BucketAuthTarget {
          bucket: req.bucket,
          key: Some(req.key),
          prefix: None,
          actions: slice,
          cap: req.cap,
        },
      )
      .await
  }

  pub(crate) async fn authorize_bucket_action_caller(
    &self,
    caller: CallerSession<'_>,
    bucket: &str,
    action: &str,
    cap: CapMask,
  ) -> S3Result<anydb_tenant::ResourceRecord> {
    self
      .authorize_bucket_target_actions(
        caller,
        BucketAuthTarget {
          bucket,
          key: None,
          prefix: None,
          actions: &[action],
          cap,
        },
      )
      .await
  }

  pub(crate) async fn authorize_bucket_action(
    &self,
    session: &AuthSession,
    bucket: &str,
    action: &str,
    cap: CapMask,
  ) -> S3Result<anydb_tenant::ResourceRecord> {
    let caller = CallerSession::signed(session);
    self
      .authorize_bucket_action_caller(caller, bucket, action, cap)
      .await
  }

  pub(crate) async fn authorize_bucket_prefix_caller(
    &self,
    caller: CallerSession<'_>,
    bucket: &str,
    action: &str,
    prefix: Option<&str>,
    cap: CapMask,
  ) -> S3Result<anydb_tenant::ResourceRecord> {
    let target = BucketAuthTarget {
      bucket,
      key: None,
      prefix,
      actions: &[action],
      cap,
    };
    self.authorize_bucket_target_actions(caller, target).await
  }

  pub(crate) async fn authorize_bucket_prefix(
    &self,
    session: &AuthSession,
    bucket: &str,
    action: &str,
    prefix: Option<&str>,
    cap: CapMask,
  ) -> S3Result<anydb_tenant::ResourceRecord> {
    let caller = CallerSession::signed(session);
    self
      .authorize_bucket_prefix_caller(caller, bucket, action, prefix, cap)
      .await
  }

  pub(crate) async fn authorize_object_caller(
    &self,
    caller: CallerSession<'_>,
    bucket: &str,
    key: &str,
    action: &str,
    cap: CapMask,
  ) -> S3Result<anydb_tenant::ResourceRecord> {
    let target = BucketAuthTarget {
      bucket,
      key: Some(key),
      prefix: None,
      actions: &[action],
      cap,
    };
    self.authorize_bucket_target_actions(caller, target).await
  }

  pub(crate) async fn authorize_object(
    &self,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    action: &str,
    cap: CapMask,
  ) -> S3Result<anydb_tenant::ResourceRecord> {
    let caller = CallerSession::signed(session);
    self
      .authorize_object_caller(caller, bucket, key, action, cap)
      .await
  }

  /// Best-effort cleanup of unreferenced `ObjStore` keys after transaction commit/abort.
  pub(crate) async fn delete_orphan_blobs(&self, blobs: Vec<OrphanBlob>) {
    for blob in blobs {
      if let Err(err) = self.reclaim_orphan_blob(&blob).await {
        log::warn!(
          "s3 orphan blob delete failed ({}): {}",
          blob.obj_key().as_str(),
          err.message()
        );
      }
    }
  }

  /// Records signed pack and blob-reference storage stat deltas after a successful KV commit.
  pub(crate) async fn apply_obj_stat_delta(&self, delta: ObjStatDelta) {
    if delta.is_zero() {
      return;
    }
    if delta.pack_total_delta != 0 || delta.pack_live_delta != 0 {
      self
        .obj
        .record_pack_stat_delta(delta.pack_total_delta, delta.pack_live_delta);
    }
    if delta.dedup_logical_delta != 0 || delta.dedup_unique_delta != 0 {
      self
        .obj
        .record_blob_ref_delta(delta.dedup_logical_delta, delta.dedup_unique_delta);
    }
  }

  /// Loads `ObjectCurrentRecord` and optional `ObjectExtraMeta` (inline `0x10` or legacy `0x30` fallback).
  pub(crate) async fn load_current_object(
    &self,
    bucket_id: u64,
    key: &str,
  ) -> S3Result<Option<(ObjectCurrentRecord, Option<ObjectExtraMeta>)>> {
    let kv = self.plane.store();
    let cur_key = object_current_key(bucket_id, key);
    let Some(cur_raw) = retry_s3_kv(8, || async {
      kv.get(&cur_key, None, None).await.map_err(S3Error::from)
    })
    .await?
    else {
      return Ok(None);
    };
    let cur: ObjectCurrentRecord = icode::decode(&cur_raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?;
    if (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0 {
      let ex: ObjectExtraMeta = icode::decode(&cur.http_meta_raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?;
      validate_current_extra_pair(&cur, Some(&ex))?;
      return Ok(Some((cur, Some(ex))));
    }
    let ex_key = extra_meta_key(bucket_id, key);
    let val_li = retry_s3_kv(8, || async {
      kv.batch_get(&[cur_key.as_slice(), ex_key.as_slice()], None, None)
        .await
        .map_err(S3Error::from)
    })
    .await?;
    let Some(cur_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let cur: ObjectCurrentRecord = icode::decode(cur_raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?;
    let ex = if (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0 {
      Some(
        icode::decode::<ObjectExtraMeta>(&cur.http_meta_raw)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?,
      )
    } else {
      match val_li.get(1).and_then(Option::as_deref) {
        Some(raw) => Some(
          icode::decode::<ObjectExtraMeta>(raw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?,
        ),
        None => None,
      }
    };
    validate_current_extra_pair(&cur, ex.as_ref())?;
    Ok(Some((cur, ex)))
  }
}

pub use crate::checksum::{etag_header_matches, parse_byte_range};
pub(crate) use crate::meta_types::{BucketAuthTarget, ObjStatDelta, ObjectActionsReq, OrphanBlob};

impl<B: KvStore, O, S, L> Drop for S3Store<B, O, S, L> {
  fn drop(&mut self) {
    evict_principal_names_for_plane(&self.plane);
    self.plane.evict_auth_caches();
    inflight_unregister_writer(self.writer_id);
    pack_unregister_writer(self.writer_id);
  }
}
