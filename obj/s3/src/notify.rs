//! S3 `PutBucketNotificationConfiguration` projection into tenant trigger rules.

use anydb_spi_kv::KvStore;
use anydb_tenant::{RuleArgs, TenantPlane, TriggerRuleRecord};
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_tenant::{AuthSession, EventScope};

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
  /// Maximum trigger retry attempts.
  pub max_retry: u32,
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

fn event_kind_li(event: &str) -> Option<&'static [&'static str]> {
  match event {
    EVENT_OBJECT_CREATED => Some(&["put", "complete_multipart"]),
    EVENT_OBJECT_CREATED_PUT => Some(&["put"]),
    "s3:ObjectCreated:Post" | "s3:ObjectCreated:Copy" => Some(&["put"]),
    EVENT_OBJECT_CREATED_COMPLETE_MULTIPART => Some(&["complete_multipart"]),
    EVENT_OBJECT_REMOVED => Some(&["delete"]),
    EVENT_OBJECT_REMOVED_DELETE | "s3:ObjectRemoved:DeleteMarkerCreated" => Some(&["delete"]),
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

fn validate_target(path: &str) -> Result<()> {
  if !path.starts_with('/') || path.trim_matches('/').is_empty() || path.contains("..") {
    return Err(Error::InvalidArg("invalid notification target function path"));
  }
  Ok(())
}

impl BucketNotificationConfig {
  /// Validates bucket name, prefixes, events and target paths.
  pub fn validate(&self) -> Result<()> {
    validate_bucket(&self.bucket)?;
    for rule in &self.rule_li {
      validate_prefix(&rule.prefix)?;
      validate_target(&rule.target_fn_path)?;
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

  /// Registers every configured rule as tenant trigger rules for `bucket`.
  pub async fn register<S: KvStore + Clone>(
    &self,
    plane: &TenantPlane<S>,
    caller: &AuthSession,
    owner: TenantId,
  ) -> Result<Vec<TriggerRuleRecord>> {
    self.validate()?;
    if caller.tenant_id != owner {
      return Err(Error::Notify(Box::from(
        "notification owner must equal caller tenant",
      )));
    }
    let mut out = Vec::new();
    for rule in &self.rule_li {
      let max_retry = if rule.max_retry == 0 { 3 } else { rule.max_retry };
      let base_backoff_ms = if rule.base_backoff_ms == 0 {
        1000
      } else {
        rule.base_backoff_ms
      };
      for event in &rule.event_li {
        let Some(kind_li) = event_kind_li(event) else {
          continue;
        };
        for kind in kind_li {
          let source_pattern =
            format!("s3/{}/{}*#{kind}", self.bucket, rule.prefix.trim_start_matches('/'));
          let record = plane
            .register_rule(&RuleArgs {
              caller,
              scope: EventScope::SelfOnly,
              engine_id: EngineId::S3,
              source_pattern: &source_pattern,
              target_fn_path: &rule.target_fn_path,
              max_retry,
              base_backoff_ms,
              max_depth: rule.max_depth,
              is_alert_rule: false,
            })
            .await
            .map_err(|err| Error::Notify(err.to_string().into_boxed_str()))?;
          out.push(record);
        }
      }
    }
    Ok(out)
  }
}
