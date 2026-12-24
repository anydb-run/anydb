//! S3 `PutBucketNotificationConfiguration` projection into `resource` (4),
//! `trigger_rule` (7), and transactional `EventEmitSpi` event staging.

use anydb_rel_sys::{ResourceRow, ResourceRowKey, TenantRow, TenantRowKey, TriggerRuleRecord};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink};
use anydb_spi_rel::{
  RelAutoId, RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange,
  ShardKey, decode_static_row_with,
};
use anydb_spi_tenant::{AuthSession, EventInput, EventScope, TriggerCtx};
use anydb_spi_type::{
  ColId, Datum, EngineId, EngineMask, IndexId, RowScratch, TenantId, normalize_fn_module_path,
};

use crate::error::{Error, Result};

/// S3 notification event matching every object creation kind.
pub const EVENT_OBJECT_CREATED: &str = "s3:ObjectCreated:*";
/// S3 notification event matching object PUT creation.
pub const EVENT_OBJECT_CREATED_PUT: &str = "s3:ObjectCreated:Put";
/// S3 notification event matching completed multipart upload creation.
pub const EVENT_OBJECT_CREATED_COMPLETE_MULTIPART: &str =
  "s3:ObjectCreated:CompleteMultipartUpload";
/// S3 notification event matching every object removal kind.
pub const EVENT_OBJECT_REMOVED: &str = "s3:ObjectRemoved:*";
/// S3 notification event matching object deletion.
pub const EVENT_OBJECT_REMOVED_DELETE: &str = "s3:ObjectRemoved:Delete";

/// Event mask bit for object PUT/POST/Copy creation.
pub const EVENT_MASK_PUT: u64 = 1 << 0;
/// Event mask bit for completed multipart upload creation.
pub const EVENT_MASK_COMPLETE_MULTIPART: u64 = 1 << 1;
/// Event mask bit for object deletion.
pub const EVENT_MASK_DELETE: u64 = 1 << 2;

const RESOURCE_IDX_TENANT_NS_ENGINE_NAME: IndexId = IndexId::new(1);
const DEFAULT_RULE_TIMEOUT_MS: u32 = 5_000;
const RULE_SCAN_PAGE: usize = 1024;

/// One configured S3 bucket notification target rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketNotificationRule {
  /// Bucket-local rule identifier.
  pub id: String,
  /// Object-key prefix filter; empty matches the whole bucket.
  pub prefix: String,
  /// Requested S3 event names.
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

/// Parsed `PutBucketNotificationConfiguration` request payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketNotificationConfig {
  /// Target bucket name.
  pub bucket: String,
  /// Configured rules projected into trigger rules.
  pub rule_li: Vec<BucketNotificationRule>,
}

fn event_kind_li(event: &str) -> Option<&'static [(&'static str, u64)]> {
  match event {
    EVENT_OBJECT_CREATED => Some(&[
      ("put", EVENT_MASK_PUT),
      ("complete_multipart", EVENT_MASK_COMPLETE_MULTIPART),
    ]),
    EVENT_OBJECT_CREATED_PUT | "s3:ObjectCreated:Post" | "s3:ObjectCreated:Copy" => {
      Some(&[("put", EVENT_MASK_PUT)])
    }
    EVENT_OBJECT_CREATED_COMPLETE_MULTIPART => {
      Some(&[("complete_multipart", EVENT_MASK_COMPLETE_MULTIPART)])
    }
    EVENT_OBJECT_REMOVED | EVENT_OBJECT_REMOVED_DELETE | "s3:ObjectRemoved:DeleteMarkerCreated" => {
      Some(&[("delete", EVENT_MASK_DELETE)])
    }
    _ => None,
  }
}

fn validate_bucket(bucket: &str) -> Result<()> {
  if bucket.is_empty()
    || bucket.len() > 255
    || bucket.bytes().any(|byte| {
      !(byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_'))
    })
  {
    return Err(Error::InvalidArg("invalid bucket name"));
  }
  Ok(())
}

fn validate_prefix(prefix: &str) -> Result<()> {
  if prefix.contains('\\') || prefix.bytes().any(|byte| byte < 0x20 || byte == 0x7f) {
    return Err(Error::InvalidArg("invalid notification prefix"));
  }
  Ok(())
}

fn normalize_target(path: &str) -> Result<String> {
  if !path.starts_with('/')
    || path.ends_with('/')
    || path.contains('@')
    || path != path.trim()
    || path
      .bytes()
      .any(|byte| byte < 0x20 || byte == 0x7f || byte == b'\\')
  {
    return Err(Error::InvalidArg("invalid notification target function path"));
  }
  normalize_fn_module_path(path)
    .map_err(|_| Error::InvalidArg("invalid notification target function path"))
}

fn validate_target(path: &str) -> Result<()> {
  let _ = normalize_target(path)?;
  Ok(())
}

/// Looks up one active S3 bucket row in `resource` (table 4).
pub async fn lookup_bucket_resource<R, T>(
  rel: &R,
  txn: &T,
  tenant_id: TenantId,
  namespace: &str,
  bucket: &str,
) -> Result<Option<ResourceRow>>
where
  R: RelIndex,
  T: RelTxn,
{
  let key_li = [
    Datum::Uint8(tenant_id.get()),
    Datum::Text(namespace),
    Datum::Uint2(EngineId::S3.get()),
    Datum::Text(bucket),
  ];
  let handle_li = rel
    .lookup(
      txn,
      ResourceRow::TABLE,
      RESOURCE_IDX_TENANT_NS_ENGINE_NAME,
      &key_li,
    )
    .await?;
  let shard = ShardKey::from_u64(tenant_id.get());
  for handle in handle_li {
    let key = <ResourceRowKey as RelKey>::decode(handle.as_slice())?;
    if key.tenant_id != 0 && key.tenant_id != tenant_id.get() {
      continue;
    }
    let full_key = ResourceRowKey {
      tenant_id: tenant_id.get(),
      resource_id: key.resource_id,
    };
    if let Some(row) = ResourceRow::get(txn, &full_key).await?
      && row.namespace == namespace
      && row.engine_id == EngineId::S3.get()
      && row.name == bucket
      && row.retired_ms.is_none()
    {
      let _ = shard;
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
  R: RelIndex + RelAutoId,
  T: RelTxn,
{
  validate_bucket(bucket)?;
  if let Some(existing) = lookup_bucket_resource(rel, txn, tenant_id, namespace, bucket).await? {
    return Ok(existing);
  }
  let id_range = rel
    .fetch_range(txn, ResourceRow::TABLE, ColId::new(1), 1)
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
    state: 1,
    tier: 0,
    config: Vec::new(),
    created_ms: now_ms,
    retired_ms: None,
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
  /// Short event kind (`put`, `complete_multipart`, or `delete`).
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
  let input = EventInput {
    engine_id: EngineId::S3,
    source_path: format!(
      "s3/{}/{}",
      req.bucket,
      req.object_key.trim_start_matches('/')
    ),
    event_kind: req.event_kind.to_owned(),
    payload: req.payload,
  };
  let stage_req = EventStageReq {
    origin_tenant_id: req.tenant_id,
    occurred_ms: req.commit_ts,
    occurrence_id: req.ctx.trace_id,
    input: &input,
  };
  Ok(emitter.stage_in_txn(sink, req.ctx, &stage_req)?)
}

async fn scan_tenant_trigger_rules<T: RelTxn>(
  txn: &T,
  owner: TenantId,
) -> Result<Vec<TriggerRuleRecord>> {
  let shard = ShardKey::from_u64(owner.get());
  let mut start = Vec::new();
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  loop {
    let range = RowRange::forward(shard.clone(), start.clone(), Vec::new(), RULE_SCAN_PAGE);
    let mut scan = txn.scan(TriggerRuleRecord::TABLE, &range).await?;
    let mut page_rows = 0usize;
    let mut last_handle: Option<Vec<u8>> = None;
    while scan.next_batch(&mut batch, RULE_SCAN_PAGE).await? > 0 {
      for raw in batch.iter() {
        page_rows += 1;
        last_handle = Some(raw.handle.to_vec());
        let row: TriggerRuleRecord = decode_static_row_with(raw.val, &mut scratch)?;
        out.push(row);
      }
    }
    drop(scan);
    if page_rows < RULE_SCAN_PAGE {
      break;
    }
    let Some(mut next_start) = last_handle else {
      break;
    };
    next_start.push(0);
    start = next_start;
  }
  Ok(out)
}

impl BucketNotificationConfig {
  /// Validates bucket name, prefixes, events and target paths.
  pub fn validate(&self) -> Result<()> {
    validate_bucket(&self.bucket)?;
    for rule in &self.rule_li {
      validate_prefix(&rule.prefix)?;
      validate_target(&rule.target_fn_path)?;
      if rule.max_attempts == 0 {
        return Err(Error::InvalidArg("max_attempts must be >= 1"));
      }
      if rule.event_li.is_empty() {
        return Err(Error::InvalidArg("notification rule has no events"));
      }
      for event in &rule.event_li {
        if event_kind_li(event).is_none() {
          return Err(Error::InvalidArg("unsupported S3 notification event"));
        }
      }
    }
    Ok(())
  }

  /// Registers every configured rule in `trigger_rule` (7) after verifying `resource` (4).
  pub async fn register<R, T>(
    &self,
    rel: &R,
    txn: &mut T,
    ctx: &BucketRegisterCtx<'_>,
  ) -> Result<Vec<TriggerRuleRecord>>
  where
    R: RelIndex + RelAutoId,
    T: RelTxn,
  {
    self.validate()?;
    if ctx.caller.tenant_id != ctx.owner {
      return Err(Error::Notify(Box::from(
        "notification owner must equal caller tenant",
      )));
    }
    let Some(_bucket_row) =
      lookup_bucket_resource(rel, txn, ctx.owner, ctx.namespace, &self.bucket).await?
    else {
      return Err(Error::NotFound);
    };
    let Some(mut tenant_row) = TenantRow::get(
      txn,
      &TenantRowKey {
        tenant_id: ctx.owner.get(),
      },
    )
    .await?
    else {
      return Err(Error::NotFound);
    };

    let engine_mask = EngineMask::one(EngineId::S3).map_or(0, EngineMask::raw);
    let bucket_prefix = format!("s3/{}/", self.bucket);
    let existing_li = scan_tenant_trigger_rules(txn, ctx.owner).await?;
    let mut deleted_cnt = 0usize;
    let mut remaining_enabled_mask = 0u64;
    for existing in existing_li {
      if existing.tenant_id == ctx.owner.get()
        && existing.engine_mask == engine_mask
        && existing.source_prefix.starts_with(&bucket_prefix)
      {
        TriggerRuleRecord::remove(txn, &existing.key()).await?;
        deleted_cnt += 1;
      } else if existing.tenant_id == ctx.owner.get() && existing.enabled {
        remaining_enabled_mask |= existing.engine_mask;
      }
    }

    let mut out = Vec::new();
    for rule in &self.rule_li {
      let target_path = normalize_target(&rule.target_fn_path)?;
      for event in &rule.event_li {
        let Some(kind_li) = event_kind_li(event) else {
          continue;
        };
        for &(kind, event_mask) in kind_li {
          let id_range = rel
            .fetch_range(txn, TriggerRuleRecord::TABLE, ColId::new(1), 1)
            .await?;
          let rule_id = u64::try_from(id_range.start())
            .map_err(|_| Error::InvalidArg("negative trigger rule id"))?;
          let source_prefix = format!(
            "s3/{}/{}*#{kind}",
            self.bucket,
            rule.prefix.trim_start_matches('/')
          );
          let record = TriggerRuleRecord {
            rule_id,
            tenant_id: ctx.owner.get(),
            scope: EventScope::SelfOnly as u8,
            engine_mask,
            source_prefix,
            event_mask,
            target_path: target_path.clone(),
            max_depth: rule.max_depth,
            timeout_ms: DEFAULT_RULE_TIMEOUT_MS,
            max_attempts: rule.max_attempts,
            base_backoff_ms: rule.base_backoff_ms,
            enabled: true,
            created_ms: ctx.now_ms,
          };
          TriggerRuleRecord::put(txn, &record).await?;
          out.push(record);
        }
      }
    }
    if deleted_cnt > 0 || !out.is_empty() {
      // Sync the tenant S3 rule bit from remaining enabled rules plus newly inserted rules.
      let new_mask = if out.is_empty() { 0 } else { engine_mask };
      tenant_row.has_local_rule_mask =
        (tenant_row.has_local_rule_mask & !engine_mask) | remaining_enabled_mask | new_mask;
      tenant_row.epoch = tenant_row.epoch.saturating_add(1);
      tenant_row.updated_ms = ctx.now_ms;
      TenantRow::put(txn, &tenant_row).await?;
    }
    Ok(out)
  }
}
