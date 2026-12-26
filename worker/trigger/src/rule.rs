//! Declarative path-based trigger subscription rules and matcher.

use anydb_spi_tenant::{AncestorPath, EventScope, match_event_pattern};
use anydb_spi_type::TenantId;
use anydb_spi_worker::FnPath;

use crate::error::{TriggerErr, TriggerResult};

/// Declarative rule binding a source event pattern to a target worker path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRule {
  /// Unique rule identifier.
  pub rule_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Visibility scope (`SelfOnly` or control-plane `Subtree`).
  pub scope: EventScope,
  /// Event pattern in the shared `<path>[#<event>]` form, such as
  /// `pg/ops/cert/cert#insert`, `obj/certs/prod/*#put`, or `sys/*` (no
  /// `#<event>` suffix, so every event kind matches). See
  /// [`match_event_pattern`] for the authoritative syntax.
  pub source_pattern: Box<str>,
  /// Target worker function path invoked asynchronously after commit.
  pub target_path: FnPath,
  /// Marks alert handlers so their own terminal failures do not trigger recursive alerts.
  pub is_alert_rule: bool,
  /// Maximum delivery attempts before terminal failure handling.
  pub max_attempts: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
}

impl TriggerRule {
  /// Validates the shared pattern syntax (`<path>[#<event>]`) and scope constraints.
  pub fn validate(&self) -> TriggerResult<()> {
    let path = match self.source_pattern.split_once('#') {
      Some((path, kind)) => {
        if path.is_empty() || kind.is_empty() {
          return Err(TriggerErr::InvalidRule(
            format!("empty path or event in `{}`", self.source_pattern).into(),
          ));
        }
        path
      }
      None if self.source_pattern.is_empty() => {
        return Err(TriggerErr::InvalidRule(Box::from(
          "source pattern cannot be empty",
        )));
      }
      None => self.source_pattern.as_ref(),
    };
    if path.split('/').any(str::is_empty) {
      return Err(TriggerErr::InvalidRule(
        format!("empty path segment in `{}`", self.source_pattern).into(),
      ));
    }
    if self.scope == EventScope::Subtree && !path.starts_with("sys/") {
      return Err(TriggerErr::InvalidRule(Box::from(
        "subtree scope is restricted to control-plane `sys/` patterns",
      )));
    }
    if FnPath::parse_single(
      self.target_path.tenant_id,
      &self.target_path.module,
      self.target_path.version.as_deref(),
    )
    .is_err()
    {
      return Err(TriggerErr::InvalidRule(Box::from(
        "target_path module must be non-empty and valid",
      )));
    }
    if self.max_attempts == 0 {
      return Err(TriggerErr::InvalidRule(Box::from(
        "max_attempts must be >= 1",
      )));
    }
    Ok(())
  }

  /// Returns `true` when `(tenant_id, source_path, event_kind)` matches this rule locally.
  pub fn matches(&self, tenant_id: u64, source_path: &str, event_kind: &str) -> bool {
    if self.tenant_id != tenant_id || self.scope != EventScope::SelfOnly {
      return false;
    }
    match_event_pattern(&self.source_pattern, source_path, event_kind)
  }

  /// Returns `true` when an event originating at `path` matches this rule under `AncestorPath`.
  pub fn matches_path(
    &self,
    path: &AncestorPath,
    is_sys: bool,
    source_path: &str,
    event_kind: &str,
  ) -> bool {
    let Some(owner) = TenantId::new(self.tenant_id) else {
      return false;
    };
    if !path.allows_event_scope(self.scope, owner, is_sys) {
      return false;
    }
    match_event_pattern(&self.source_pattern, source_path, event_kind)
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

  /// Returns all local (`SelfOnly`) rules matching the given tenant, source path, and event kind.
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

  /// Returns all rules matching `path` (including `Subtree` control-plane rules on ancestors).
  pub fn match_event_path<'a>(
    &'a self,
    path: &AncestorPath,
    is_sys: bool,
    source_path: &str,
    event_kind: &str,
  ) -> Vec<&'a TriggerRule> {
    self
      .rule_li
      .iter()
      .filter(|r| r.matches_path(path, is_sys, source_path, event_kind))
      .collect()
  }
}
