//! Declarative path-based trigger subscription rules and matcher.

use anydb_worker_spi::FnPath;

use crate::error::{TriggerErr, TriggerResult};

/// Declarative rule binding a source event pattern to a target worker path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRule {
  /// Unique rule identifier.
  pub rule_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Event pattern such as `pg/ops/cert/cert#insert` or `obj/certs/prod/*#put`.
  pub source_pattern: Box<str>,
  /// Target worker function path invoked asynchronously after commit.
  pub target_path: FnPath,
  /// Marks alert handlers so their own terminal failures do not trigger recursive alerts.
  pub is_alert_rule: bool,
  /// Maximum delivery attempts before terminal failure handling.
  pub max_retry: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
}

impl TriggerRule {
  /// Validates rule syntax (`<path>#<event>`).
  pub fn validate(&self) -> TriggerResult<()> {
    let Some((path, kind)) = self.source_pattern.split_once('#') else {
      return Err(TriggerErr::InvalidRule(
        format!("missing `#event` suffix in `{}`", self.source_pattern).into(),
      ));
    };
    if path.is_empty() || kind.is_empty() {
      return Err(TriggerErr::InvalidRule(
        format!("empty path or event in `{}`", self.source_pattern).into(),
      ));
    }
    if self.max_retry == 0 {
      return Err(TriggerErr::InvalidRule(Box::from("max_retry must be >= 1")));
    }
    Ok(())
  }

  /// Returns `true` when `(tenant_id, source_path, event_kind)` matches this rule.
  pub fn matches(&self, tenant_id: u64, source_path: &str, event_kind: &str) -> bool {
    if self.tenant_id != tenant_id {
      return false;
    }
    let Some((pat_path, pat_kind)) = self.source_pattern.split_once('#') else {
      return false;
    };
    if pat_kind != "*" && !pat_kind.eq_ignore_ascii_case(event_kind) {
      return false;
    }
    if let Some(prefix) = pat_path.strip_suffix('*') {
      source_path.starts_with(prefix)
    } else {
      source_path == pat_path
    }
  }
}

/// Deterministic in-memory router resolving matching rules for a committed event.
#[derive(Debug, Clone, Default)]
pub struct RuleRouter {
  rule_li: Vec<TriggerRule>,
}

impl RuleRouter {
  /// Creates an empty rule router.
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers a validated trigger rule.
  pub fn add_rule(&mut self, rule: TriggerRule) -> TriggerResult<()> {
    rule.validate()?;
    self.rule_li.push(rule);
    Ok(())
  }

  /// Returns all rules matching the given tenant, source path, and event kind.
  pub fn match_event<'a>(
    &'a self,
    tenant_id: u64,
    source_path: &str,
    event_kind: &str,
  ) -> Vec<&'a TriggerRule> {
    self
      .rule_li
      .iter()
      .filter(|r| r.matches(tenant_id, source_path, event_kind))
      .collect()
  }
}
