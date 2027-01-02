//! S3 `PutBucketNotificationConfiguration` projection into `resource` (4),
//! `trigger_rule` (7), and transactional `EventEmitSpi` event staging.

use anydb_spi_obj::is_valid_s3_bucket_name;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink};
use anydb_spi_rel::{
  RESOURCE_STATE_ACTIVE, RelAutoId, RelIndex, RelKey, RelRow, RelStaticTable, ResourceRow,
  ResourceRowKey, ShardKey, TenantRow, TenantRowKey, TriggerRuleRecord, TriggerRuleRecordKey,
};
use anydb_spi_tenant::{AuthSession, EventInputRef, EventScope, TriggerCtx};
use anydb_spi_type::{
  ColId, Datum, EngineId, EngineMask, IndexId, TenantId, normalize_fn_module_path,
};
use byte_hex::append_hex;
use icode::{Decode, Encode};

use crate::error::{Error, Result};

/// S3 notification event matching every object creation kind.
pub const EVENT_OBJECT_CREATED: &str = "s3:ObjectCreated:*";
/// S3 notification event matching object PUT creation.
pub const EVENT_OBJECT_CREATED_PUT: &str = "s3:ObjectCreated:Put";
/// S3 notification event matching browser-based POST object creation.
pub const EVENT_OBJECT_CREATED_POST: &str = "s3:ObjectCreated:Post";
/// S3 notification event matching object copy creation.
pub const EVENT_OBJECT_CREATED_COPY: &str = "s3:ObjectCreated:Copy";
/// S3 notification event matching completed multipart upload creation.
pub const EVENT_OBJECT_CREATED_COMPLETE_MULTIPART: &str =
  "s3:ObjectCreated:CompleteMultipartUpload";
/// S3 notification event matching every object removal kind.
pub const EVENT_OBJECT_REMOVED: &str = "s3:ObjectRemoved:*";
/// S3 notification event matching permanent or explicit object deletion.
pub const EVENT_OBJECT_REMOVED_DELETE: &str = "s3:ObjectRemoved:Delete";
/// S3 notification event matching versioned delete marker creation.
pub const EVENT_OBJECT_REMOVED_DELETE_MARKER_CREATED: &str = "s3:ObjectRemoved:DeleteMarkerCreated";

/// Event mask bit for object PUT creation.
pub const EVENT_MASK_PUT: u64 = 1 << 0;
/// Event mask bit for completed multipart upload creation.
pub const EVENT_MASK_COMPLETE_MULTIPART: u64 = 1 << 1;
/// Event mask bit for object deletion.
pub const EVENT_MASK_DELETE: u64 = 1 << 2;
/// Event mask bit for object POST creation.
pub const EVENT_MASK_POST: u64 = 1 << 3;
/// Event mask bit for object copy creation.
pub const EVENT_MASK_COPY: u64 = 1 << 4;
/// Event mask bit for delete marker creation.
pub const EVENT_MASK_DELETE_MARKER_CREATED: u64 = 1 << 5;

const RESOURCE_IDX_TENANT_NS_ENGINE_NAME: IndexId = IndexId::new(1);
const TRIGGER_RULE_IDX_TENANT_ENABLED: IndexId = IndexId::new(1);
const DEFAULT_RULE_TIMEOUT_MS: u32 = 5_000;
/// Literal bucket-notification pattern prefix (`s3k/<bucket>/<prefix_hex>:<suffix_hex>#<kind>`).
pub const S3_LITERAL_RULE_PREFIX: &str = "s3k/";

/// Supported S3 bucket notification target element kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
#[repr(u8)]
pub enum NotifyTargetKind {
  /// Worker function target (`CloudFunctionConfiguration`).
  #[default]
  CloudFunction = 0,
}

/// Literal prefix/suffix predicate evaluated against raw un-trimmed object keys.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct S3KeyFilter {
  /// Literal object-key prefix; empty matches all keys.
  pub prefix: String,
  /// Literal object-key suffix; empty matches all keys.
  pub suffix: String,
}

impl S3KeyFilter {
  /// Validates filter strings, allowing literal `//`, `/`, and `#` while rejecting control bytes and `\`.
  pub fn validate(&self) -> Result<()> {
    validate_prefix(&self.prefix)?;
    validate_prefix(&self.suffix)?;
    Ok(())
  }

  /// Returns `true` when `object_key` literally satisfies both `prefix` and `suffix`.
  #[must_use]
  pub fn matches_key(&self, object_key: &str) -> bool {
    object_key.starts_with(&self.prefix) && object_key.ends_with(&self.suffix)
  }

  /// Returns `true` when neither prefix nor suffix is set.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.prefix.is_empty() && self.suffix.is_empty()
  }
}

/// Canonical bucket notification rule declaration persisted per bucket instance (`FD1_19` + `FD1_20`).
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub struct BucketNotifyDecl {
  /// Caller-supplied rule identifier.
  pub id: String,
  /// Target destination element kind.
  pub target_kind: NotifyTargetKind,
  /// Literal object-key prefix/suffix filter.
  pub filter: S3KeyFilter,
  /// Original declared S3 event names.
  pub event_li: Vec<String>,
  /// Worker function path invoked for matching events.
  pub target_fn_path: String,
  /// Maximum trigger delivery attempts before terminal failure (must be >= 1).
  pub max_attempts: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
  /// Maximum causal hop depth; `0` selects the default.
  pub max_depth: u8,
}

/// Parsed `PutBucketNotificationConfiguration` declaration set (`FD1_19` + `FD1_20`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketNotifyDeclConfig {
  /// Target bucket name.
  pub bucket: String,
  /// Normalized declarations persisted on the bucket instance and projected into `trigger_rule`.
  pub rule_li: Vec<BucketNotifyDecl>,
}

/// Encodes `(bucket, filter, event_kind)` into a lossless `TriggerRuleRecord::source_prefix`.
#[must_use]
pub fn encode_s3_literal_pattern(bucket: &str, filter: &S3KeyFilter, kind: &str) -> String {
  let mut out = String::with_capacity(
    S3_LITERAL_RULE_PREFIX.len()
      + bucket.len()
      + 3
      + filter.prefix.len() * 2
      + filter.suffix.len() * 2
      + kind.len(),
  );
  out.push_str(S3_LITERAL_RULE_PREFIX);
  out.push_str(bucket);
  out.push('/');
  append_hex(filter.prefix.as_bytes(), &mut out);
  out.push(':');
  append_hex(filter.suffix.as_bytes(), &mut out);
  out.push('#');
  out.push_str(kind);
  out
}

fn event_kind_li(event: &str) -> Option<&'static [(&'static str, u64)]> {
  match event {
    EVENT_OBJECT_CREATED => Some(&[
      ("put", EVENT_MASK_PUT),
      ("post", EVENT_MASK_POST),
      ("copy", EVENT_MASK_COPY),
      ("complete_multipart", EVENT_MASK_COMPLETE_MULTIPART),
    ]),
    EVENT_OBJECT_CREATED_PUT => Some(&[("put", EVENT_MASK_PUT)]),
    EVENT_OBJECT_CREATED_POST => Some(&[("post", EVENT_MASK_POST)]),
    EVENT_OBJECT_CREATED_COPY => Some(&[("copy", EVENT_MASK_COPY)]),
    EVENT_OBJECT_CREATED_COMPLETE_MULTIPART => {
      Some(&[("complete_multipart", EVENT_MASK_COMPLETE_MULTIPART)])
    }
    EVENT_OBJECT_REMOVED => Some(&[
      ("delete", EVENT_MASK_DELETE),
      ("delete_marker_created", EVENT_MASK_DELETE_MARKER_CREATED),
    ]),
    EVENT_OBJECT_REMOVED_DELETE => Some(&[("delete", EVENT_MASK_DELETE)]),
    EVENT_OBJECT_REMOVED_DELETE_MARKER_CREATED => {
      Some(&[("delete_marker_created", EVENT_MASK_DELETE_MARKER_CREATED)])
    }
    _ => None,
  }
}

fn dedup_event_kinds(event_li: &[String]) -> Vec<(&'static str, u64)> {
  let mut out: Vec<(&'static str, u64)> = Vec::new();
  for event in event_li {
    if let Some(kind_li) = event_kind_li(event) {
      for &(kind, event_mask) in kind_li {
        if !out.iter().any(|&(seen, _)| seen == kind) {
          out.push((kind, event_mask));
        }
      }
    }
  }
  out
}

async fn allocate_rule_ids<R: RelAutoId>(rel: &R, count: usize) -> Result<u64> {
  if count == 0 {
    return Ok(0);
  }
  let need_u32 = u32::try_from(count).map_err(|_| Error::InvalidArg("too many rules"))?;
  let id_range = rel
    .fetch_range(TriggerRuleRecord::TABLE, ColId::new(1), need_u32)
    .await?;
  if id_range.len() < u64::from(need_u32) {
    return Err(Error::Notify(Box::from(
      "auto-id allocator returned fewer rule ids than requested",
    )));
  }
  u64::try_from(id_range.start()).map_err(|_| Error::InvalidArg("negative trigger rule id"))
}

fn validate_prefix(prefix: &str) -> Result<()> {
  if prefix.contains('\\') || prefix.bytes().any(|byte| byte < 0x20 || byte == 0x7f) {
    return Err(Error::InvalidArg("invalid notification prefix"));
  }
  Ok(())
}

fn normalize_target(path: &str) -> Result<String> {
  if !path.starts_with('/') || path.ends_with('/') || path.contains('@') || path != path.trim() {
    return Err(Error::InvalidArg(
      "invalid notification target function path",
    ));
  }
  normalize_fn_module_path(path)
    .map_err(|_| Error::InvalidArg("invalid notification target function path"))
}

/// Looks up one active S3 bucket row in `resource` (table 4).
pub async fn lookup_bucket_resource<T: RelIndex>(
  txn: &T,
  tenant_id: TenantId,
  namespace: &str,
  bucket: &str,
) -> Result<Option<ResourceRow>> {
  let key_li = [
    Datum::Uint8(tenant_id.get()),
    Datum::Text(namespace),
    Datum::Uint2(EngineId::S3.get()),
    Datum::Text(bucket),
  ];
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle_li = txn
    .lookup(
      ResourceRow::TABLE,
      &shard,
      RESOURCE_IDX_TENANT_NS_ENGINE_NAME,
      &key_li,
    )
    .await?;
  for handle in handle_li {
    let key = <ResourceRowKey as RelKey>::decode(handle.as_slice())?;
    let full_key = ResourceRowKey {
      tenant_id: tenant_id.get(),
      resource_id: key.resource_id,
    };
    if let Some(row) = ResourceRow::get(txn, &full_key).await?
      && row.tenant_id == tenant_id.get()
      && row.namespace == namespace
      && row.engine_id == EngineId::S3.get()
      && row.name == bucket
      && row.state == RESOURCE_STATE_ACTIVE
    {
      return Ok(Some(row));
    }
  }
  Ok(None)
}

/// Ensures an active S3 bucket row exists in `resource` (table 4).
pub async fn ensure_bucket_resource<R, T>(
  rel: &R,
  txn: &mut T,
  tenant_id: TenantId,
  namespace: &str,
  bucket: &str,
  now_ms: u64,
) -> Result<ResourceRow>
where
  R: RelAutoId,
  T: RelIndex,
{
  if !is_valid_s3_bucket_name(bucket) {
    return Err(Error::InvalidArg("invalid bucket name"));
  }
  if let Some(existing) = lookup_bucket_resource(txn, tenant_id, namespace, bucket).await? {
    return Ok(existing);
  }
  let id_range = rel
    .fetch_range(ResourceRow::TABLE, ColId::new(1), 1)
    .await?;
  let resource_id =
    u64::try_from(id_range.start()).map_err(|_| Error::InvalidArg("negative resource_id"))?;
  let row = ResourceRow {
    resource_id,
    tenant_id: tenant_id.get(),
    namespace: namespace.to_owned(),
    engine_id: EngineId::S3.get(),
    name: bucket.to_owned(),
    incarnation: 1,
    state: RESOURCE_STATE_ACTIVE,
    tier: 0,
    config: Vec::new(),
    created_ms: now_ms,
    retired_ms: None,
    home_region: 0,
    jurisdiction_tag: 0,
    jurisdiction_custom: 0,
    default_kek_id: 0,
  };
  ResourceRow::put(txn, &row).await?;
  Ok(row)
}

/// Request payload for staging one S3 bucket object event.
pub struct BucketEventReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Bucket name.
  pub bucket: &'a str,
  /// Object key inside the bucket.
  pub object_key: &'a str,
  /// Short event kind (`put`, `post`, `copy`, `complete_multipart`, `delete`, or `delete_marker_created`).
  pub event_kind: &'a str,
  /// Serialized event payload bytes.
  pub payload: Vec<u8>,
  /// Causal trigger context.
  pub ctx: &'a TriggerCtx,
  /// Commit timestamp (epoch ms).
  pub commit_ts: u64,
}

/// Request context for projecting bucket notifications into `trigger_rule` (7).
pub struct BucketRegisterCtx<'a> {
  /// Authenticated caller session.
  pub caller: &'a AuthSession,
  /// Owning tenant identifier.
  pub owner: TenantId,
  /// Bucket namespace (`"default"`).
  pub namespace: &'a str,
  /// Current timestamp (epoch ms).
  pub now_ms: u64,
}

/// Stages an S3 object event through `anydb_spi_proto::EventEmitSpi`.
pub fn stage_bucket_event<E: EventEmitSpi, S: EventTxnSink>(
  emitter: &E,
  sink: &mut S,
  req: BucketEventReq<'_>,
) -> Result<usize> {
  if !emitter.has_rules(req.tenant_id, EngineId::S3, false) {
    return Ok(0);
  }
  let source_path = format!("s3/{}/{}", req.bucket, req.object_key);
  let input = EventInputRef {
    engine_id: EngineId::S3,
    source_path: &source_path,
    event_kind: req.event_kind,
    payload: &req.payload,
  };
  let stage_req = EventStageReq {
    origin_tenant_id: req.tenant_id,
    occurred_ms: req.commit_ts,
    occurrence_id: req.ctx.trace_id,
    input,
  };
  Ok(emitter.stage_in_txn(sink, req.ctx, &stage_req)?)
}

async fn lookup_tenant_trigger_rules<T: RelIndex>(
  txn: &T,
  owner: TenantId,
) -> Result<Vec<TriggerRuleRecord>> {
  let mut out = Vec::new();
  let shard = ShardKey::from_u64(owner.get());
  for enabled in [true, false] {
    let key_li = [Datum::Uint8(owner.get()), Datum::Bool(enabled)];
    let handle_li = txn
      .lookup(
        TriggerRuleRecord::TABLE,
        &shard,
        TRIGGER_RULE_IDX_TENANT_ENABLED,
        &key_li,
      )
      .await?;
    for handle in handle_li {
      let key = <TriggerRuleRecordKey as RelKey>::decode(handle.as_slice())?;
      let full_key = TriggerRuleRecordKey {
        tenant_id: owner.get(),
        rule_id: key.rule_id,
      };
      if let Some(row) = TriggerRuleRecord::get(txn, &full_key).await?
        && row.tenant_id == owner.get()
      {
        out.push(row);
      }
    }
  }
  Ok(out)
}

async fn remove_matching_rules<T: RelIndex>(
  txn: &mut T,
  owner: TenantId,
  matches: impl Fn(&TriggerRuleRecord) -> bool,
) -> Result<(usize, u64, u64)> {
  let existing_li = lookup_tenant_trigger_rules(txn, owner).await?;
  let (mut deleted_cnt, mut removed_enabled_mask, mut kept_enabled_mask) = (0usize, 0u64, 0u64);
  for existing in existing_li {
    if matches(&existing) {
      TriggerRuleRecord::remove(txn, &existing.key()).await?;
      deleted_cnt += 1;
      if existing.enabled {
        removed_enabled_mask |= existing.engine_mask;
      }
    } else if existing.enabled {
      kept_enabled_mask |= existing.engine_mask;
    }
  }
  Ok((deleted_cnt, removed_enabled_mask, kept_enabled_mask))
}

impl BucketNotifyDeclConfig {
  fn validate_and_normalize_targets(&self) -> Result<Vec<String>> {
    if !is_valid_s3_bucket_name(&self.bucket) {
      return Err(Error::InvalidArg("invalid bucket name"));
    }
    let mut target_paths = Vec::with_capacity(self.rule_li.len());
    for decl in &self.rule_li {
      decl.filter.validate()?;
      target_paths.push(normalize_target(&decl.target_fn_path)?);
      if decl.max_attempts == 0 {
        return Err(Error::InvalidArg("max_attempts must be >= 1"));
      }
      if decl.event_li.is_empty() {
        return Err(Error::InvalidArg("notification rule has no events"));
      }
      for event in &decl.event_li {
        if event_kind_li(event).is_none() {
          return Err(Error::InvalidArg("unsupported S3 notification event"));
        }
      }
    }
    Ok(target_paths)
  }

  /// Validates bucket name, literal filters, events, and target paths.
  pub fn validate(&self) -> Result<()> {
    let _ = self.validate_and_normalize_targets()?;
    Ok(())
  }

  /// Registers rules for one active bucket instance, replacing only `owned_rule_ids`.
  pub async fn register_for_bucket<R, T>(
    &self,
    rel: &R,
    txn: &mut T,
    ctx: &BucketRegisterCtx<'_>,
    expected_bucket: (u64, u64),
    owned_rule_ids: &[u64],
  ) -> Result<Vec<TriggerRuleRecord>>
  where
    R: RelAutoId,
    T: RelIndex,
  {
    let target_paths = self.validate_and_normalize_targets()?;
    if ctx.caller.tenant_id != ctx.owner {
      return Err(Error::Notify(Box::from(
        "notification owner must equal caller tenant",
      )));
    }
    let Some(bucket_row) =
      lookup_bucket_resource(txn, ctx.owner, ctx.namespace, &self.bucket).await?
    else {
      return Err(Error::NotFound);
    };
    if bucket_row.resource_id != expected_bucket.0 || bucket_row.incarnation != expected_bucket.1 {
      return Err(Error::NotFound);
    }
    if owned_rule_ids.is_empty() && self.rule_li.is_empty() {
      return Ok(Vec::new());
    }
    let Some(tenant_row) = TenantRow::get(
      txn,
      &TenantRowKey {
        tenant_id: ctx.owner.get(),
      },
    )
    .await?
    else {
      return Err(Error::NotFound);
    };
    let engine_mask = EngineMask::one(EngineId::S3)
      .ok_or(Error::InvalidArg("invalid S3 engine mask"))?
      .raw();
    let (deleted_cnt, removed_enabled_mask, kept_enabled_mask) = if owned_rule_ids.is_empty() {
      (0, 0, 0)
    } else {
      remove_matching_rules(txn, ctx.owner, |existing| {
        owned_rule_ids.contains(&existing.rule_id)
      })
      .await?
    };
    let mut expanded: Vec<(&BucketNotifyDecl, &String, &str, u64)> = Vec::new();
    for (decl, target_path) in self.rule_li.iter().zip(target_paths.iter()) {
      for (kind, event_mask) in dedup_event_kinds(&decl.event_li) {
        expanded.push((decl, target_path, kind, event_mask));
      }
    }
    let mut next_rule_id = allocate_rule_ids(rel, expanded.len()).await?;
    let mut out = Vec::with_capacity(expanded.len());
    for (decl, target_path, kind, event_mask) in expanded {
      let rule_id = next_rule_id;
      next_rule_id += 1;
      let record = TriggerRuleRecord {
        rule_id,
        tenant_id: ctx.owner.get(),
        scope: EventScope::SelfOnly as u8,
        engine_mask,
        source_prefix: encode_s3_literal_pattern(&self.bucket, &decl.filter, kind),
        event_mask,
        target_path: target_path.clone(),
        max_depth: decl.max_depth,
        timeout_ms: DEFAULT_RULE_TIMEOUT_MS,
        max_attempts: decl.max_attempts,
        base_backoff_ms: decl.base_backoff_ms,
        enabled: true,
        created_ms: ctx.now_ms,
        is_alert_rule: false,
      };
      TriggerRuleRecord::put(txn, &record).await?;
      out.push(record);
    }
    if deleted_cnt > 0 || !out.is_empty() {
      let new_mask = if out.is_empty() { 0 } else { engine_mask };
      update_tenant_rule_mask(
        txn,
        tenant_row,
        removed_enabled_mask,
        kept_enabled_mask,
        new_mask,
        ctx.now_ms,
      )
      .await?;
    }
    Ok(out)
  }
}

async fn update_tenant_rule_mask<T: RelIndex>(
  txn: &mut T,
  mut tenant_row: TenantRow,
  removed_enabled_mask: u64,
  kept_enabled_mask: u64,
  new_enabled_mask: u64,
  now_ms: u64,
) -> Result<()> {
  tenant_row.has_local_rule_mask =
    (tenant_row.has_local_rule_mask & !removed_enabled_mask) | kept_enabled_mask | new_enabled_mask;
  tenant_row.epoch = tenant_row.epoch.saturating_add(1);
  tenant_row.updated_ms = now_ms;
  TenantRow::put(txn, &tenant_row).await?;
  Ok(())
}

/// Deletes only `rule_ids` from the tenant shard and refreshes `has_local_rule_mask`.
pub async fn unregister_bucket_rules<T: RelIndex>(
  txn: &mut T,
  owner: TenantId,
  rule_ids: &[u64],
  now_ms: u64,
) -> Result<usize> {
  if rule_ids.is_empty() {
    return Ok(0);
  }
  let Some(tenant_row) = TenantRow::get(
    txn,
    &TenantRowKey {
      tenant_id: owner.get(),
    },
  )
  .await?
  else {
    return Ok(0);
  };
  let (deleted_cnt, removed_enabled_mask, kept_enabled_mask) =
    remove_matching_rules(txn, owner, |existing| rule_ids.contains(&existing.rule_id)).await?;
  if deleted_cnt > 0 {
    update_tenant_rule_mask(
      txn,
      tenant_row,
      removed_enabled_mask,
      kept_enabled_mask,
      0,
      now_ms,
    )
    .await?;
  }
  Ok(deleted_cnt)
}

/// Canonical binary S3 object event payload v2 (`FD2_43`), eliminating ad-hoc JSON assembly.
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub struct S3ObjectEventV2 {
  /// Wire format version tag (must equal [`Self::VERSION_V2`]).
  pub version: u8,
  /// Numeric bucket resource identifier.
  pub bucket_id: u64,
  /// Logical bucket name.
  pub bucket: String,
  /// Logical object key.
  pub key: String,
  /// Formatted entity tag string (empty for delete events).
  pub etag: String,
  /// Object logical byte size.
  pub size_byte: u64,
  /// Optional external HTTP version id (`None` when unversioned).
  pub version_id: Option<String>,
}

impl S3ObjectEventV2 {
  /// Explicit wire version tag for S3 object event payloads.
  pub const VERSION_V2: u8 = 2;

  /// Encodes this v2 event payload into canonical binary bytes.
  #[must_use]
  pub fn encode_bytes(&self) -> Vec<u8> {
    icode::encode(self)
  }

  /// Decodes a strict v2 event payload, rejecting unknown versions or truncated records.
  pub fn decode_bytes(raw: &[u8]) -> Result<Self> {
    let ev: Self =
      icode::decode_exact_with_budget(raw, 16 * 1024, 64 * 1024).map_err(|_| Error::Decode)?;
    if ev.version != Self::VERSION_V2 {
      return Err(Error::Decode);
    }
    Ok(ev)
  }
}
