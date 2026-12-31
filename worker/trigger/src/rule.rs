//! Declarative path-based trigger subscription rules and matcher.

use std::cell::RefCell;

use anydb_spi_tenant::{AncestorPath, EventScope, match_event_pattern};
use anydb_spi_type::TenantId;
use anydb_spi_worker::FnPath;
use byte_ancestor::PrefixIndex;
use ihash::HashMap;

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

#[derive(Debug, Clone, Default)]
struct TenantRuleBucket {
  exact_map: HashMap<Box<str>, Vec<usize>>,
  prefix_map: HashMap<Box<[u8]>, Vec<usize>>,
  prefix_index: RefCell<Option<PrefixIndex<Vec<usize>>>>,
}

impl TenantRuleBucket {
  fn insert(&mut self, source_pattern: &str, idx: usize) {
    let path_pat = match source_pattern.split_once('#') {
      Some((path, _)) => path,
      None => source_pattern,
    };
    if let Some(prefix) = path_pat.strip_suffix('*') {
      let key = prefix.as_bytes();
      if let Some(slot) = self.prefix_map.get_mut(key) {
        slot.push(idx);
      } else {
        self.prefix_map.insert(Box::from(key), vec![idx]);
      }
      *self.prefix_index.borrow_mut() = None;
    } else if let Some(slot) = self.exact_map.get_mut(path_pat) {
      slot.push(idx);
    } else {
      self.exact_map.insert(Box::from(path_pat), vec![idx]);
    }
  }

  fn collect_candidates(&self, source_path: &str, out: &mut Vec<usize>) {
    if let Some(list) = self.exact_map.get(source_path) {
      out.extend_from_slice(list);
    }
    if !self.prefix_map.is_empty() {
      let mut guard = self.prefix_index.borrow_mut();
      let index = guard.get_or_insert_with(|| {
        PrefixIndex::from_iter(
          self
            .prefix_map
            .iter()
            .map(|(prefix, rule_li)| (prefix.as_ref(), rule_li.clone())),
        )
      });
      for (_, rule_li) in index.matching(source_path.as_bytes()) {
        out.extend_from_slice(rule_li);
      }
    }
  }
}

/// Deterministic indexed in-memory router resolving matching rules for a committed event.
#[derive(Debug, Clone, Default)]
pub struct RuleRouter {
  rule_li: Vec<TriggerRule>,
  by_self: HashMap<u64, TenantRuleBucket>,
  by_subtree: HashMap<u64, TenantRuleBucket>,
}

impl RuleRouter {
  /// Creates an empty rule router.
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers a validated trigger rule into the tenant and prefix index.
  pub fn add_rule(&mut self, rule: TriggerRule) -> TriggerResult<()> {
    rule.validate()?;
    let idx = self.rule_li.len();
    let table = match rule.scope {
      EventScope::SelfOnly => &mut self.by_self,
      EventScope::Subtree => &mut self.by_subtree,
    };
    table
      .entry(rule.tenant_id)
      .or_default()
      .insert(&rule.source_pattern, idx);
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
    let Some(bucket) = self.by_self.get(&tenant_id) else {
      return Vec::new();
    };
    let mut candidate_li = Vec::new();
    bucket.collect_candidates(source_path, &mut candidate_li);
    candidate_li.sort_unstable();
    candidate_li
      .into_iter()
      .filter_map(|idx| {
        let rule = &self.rule_li[idx];
        rule
          .matches(tenant_id, source_path, event_kind)
          .then_some(rule)
      })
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
    let mut candidate_li = Vec::new();
    if let Some(bucket) = self.by_self.get(&path.tenant_id().get()) {
      bucket.collect_candidates(source_path, &mut candidate_li);
    }
    if is_sys {
      for ancestor in path.iter() {
        if let Some(bucket) = self.by_subtree.get(&ancestor.get()) {
          bucket.collect_candidates(source_path, &mut candidate_li);
        }
      }
    }
    if candidate_li.is_empty() {
      return Vec::new();
    }
    candidate_li.sort_unstable();
    candidate_li
      .into_iter()
      .filter_map(|idx| {
        let rule = &self.rule_li[idx];
        rule
          .matches_path(path, is_sys, source_path, event_kind)
          .then_some(rule)
      })
      .collect()
  }
}
