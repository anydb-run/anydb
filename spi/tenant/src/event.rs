//! Event scope, causal trigger context and inline payload envelopes.

use core::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Not};

use anydb_spi_type::{EngineId, TenantId, impl_bitmask};

/// Maximum inline event payload size.
pub const MAX_INLINE_PAYLOAD_BYTE: usize = 16 * 1024;
/// Default trigger hop depth ceiling.
pub const DEFAULT_MAX_DEPTH: u8 = 4;
/// Hard trigger hop depth ceiling.
pub const HARD_MAX_DEPTH: u8 = 8;

/// Capability bit marking a tenant administrator principal.
pub const CAP_TENANT_ADMIN: u64 = 1 << 63;
/// Capability bit marking a cluster administrator principal held only by the root tenant.
pub const CAP_CLUSTER_ADMIN: u64 = 1 << 62;

/// Capability bit mask attached to one authenticated principal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(transparent)]
pub struct CapMask(u64);

impl CapMask {
  /// No capability bits.
  pub const EMPTY: Self = Self(0);
  /// Tenant administrator capability bit.
  pub const TENANT_ADMIN: Self = Self(CAP_TENANT_ADMIN);
  /// Cluster administrator capability bit.
  pub const CLUSTER_ADMIN: Self = Self(CAP_CLUSTER_ADMIN);
  /// All capability bits.
  pub const ALL: Self = Self(u64::MAX);
}

impl_bitmask!(CapMask, u64);

/// Visibility scope of one trigger rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventScope {
  /// Matches only events whose origin tenant equals the rule owner.
  SelfOnly,
  /// Control-plane only: matches events from the owner subtree.
  Subtree,
}

/// Cross-engine causal context propagated with every trigger invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TriggerCtx {
  /// Trace identifier shared across the whole causal chain.
  pub trace_id: u64,
  /// Number of trigger hops already executed.
  pub hop_depth: u8,
}

impl TriggerCtx {
  /// Creates a fresh root context.
  #[inline]
  pub const fn new(trace_id: u64) -> Self {
    Self {
      trace_id,
      hop_depth: 0,
    }
  }

  /// Returns the next hop context when it stays within `max_depth`.
  #[inline]
  pub const fn next(self, max_depth: u8) -> Option<Self> {
    let ceiling = if max_depth == 0 {
      DEFAULT_MAX_DEPTH
    } else if max_depth > HARD_MAX_DEPTH {
      HARD_MAX_DEPTH
    } else {
      max_depth
    };
    if self.hop_depth >= ceiling {
      None
    } else {
      Some(Self {
        trace_id: self.trace_id,
        hop_depth: self.hop_depth + 1,
      })
    }
  }
}

/// Zero-copy borrowed view of an event payload before rule matching and envelope staging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventInputRef<'a> {
  /// Originating engine.
  pub engine_id: EngineId,
  /// Canonical path such as `mail/example.com/info#receive`.
  pub source_path: &'a str,
  /// Short event kind such as `receive`, `send`, `bounce`.
  pub event_kind: &'a str,
  /// Raw payload bytes.
  pub payload: &'a [u8],
}

impl<'a> EventInputRef<'a> {
  /// Allocates an owned [`EventInput`] from this borrowed view.
  #[inline]
  #[must_use]
  pub fn to_owned(&self) -> EventInput {
    EventInput {
      engine_id: self.engine_id,
      source_path: self.source_path.to_owned(),
      event_kind: self.event_kind.to_owned(),
      payload: self.payload.to_vec(),
    }
  }

  /// Returns `true` when this event matches `pattern`.
  #[inline]
  #[must_use]
  pub fn matches_pattern(&self, pattern: &str) -> bool {
    match_event_pattern(pattern, self.source_path, self.event_kind)
  }
}

/// Event payload before rule matching and envelope construction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventInput {
  /// Originating engine.
  pub engine_id: EngineId,
  /// Canonical path such as `mail/example.com/info#receive`.
  pub source_path: String,
  /// Short event kind such as `receive`, `send`, `bounce`.
  pub event_kind: String,
  /// Raw payload bytes, truncated by the emitter when over the inline limit.
  pub payload: Vec<u8>,
}

impl EventInput {
  /// Borrows this event payload without cloning.
  #[inline]
  #[must_use]
  pub fn as_ref(&self) -> EventInputRef<'_> {
    EventInputRef {
      engine_id: self.engine_id,
      source_path: &self.source_path,
      event_kind: &self.event_kind,
      payload: &self.payload,
    }
  }
}

impl<'a> From<&'a EventInput> for EventInputRef<'a> {
  #[inline]
  fn from(value: &'a EventInput) -> Self {
    value.as_ref()
  }
}

impl From<EventInputRef<'_>> for EventInput {
  #[inline]
  fn from(value: EventInputRef<'_>) -> Self {
    value.to_owned()
  }
}

/// Committed event envelope delivered to the worker runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventEnvelope {
  /// Tenant that produced the event.
  pub origin_tenant_id: TenantId,
  /// Tenant context under which the rule subscriber runs.
  pub runner_tenant_id: TenantId,
  /// Originating engine.
  pub engine_id: EngineId,
  /// Canonical path matched by trigger rules.
  pub source_path: String,
  /// Short event kind.
  pub event_kind: String,
  /// Commit timestamp of the producing transaction.
  pub commit_ts: u64,
  /// Causal trace id.
  pub trace_id: u64,
  /// Trigger hop count.
  pub hop_depth: u8,
  /// Whether `inline_payload` was truncated and must be re-read via `locator`.
  pub truncated: bool,
  /// Compact external locator for truncated payloads.
  pub locator: Option<Vec<u8>>,
  /// Inline payload bytes, at most [`MAX_INLINE_PAYLOAD_BYTE`].
  pub inline_payload: Vec<u8>,
}

/// Returns `true` when `(source_path, event_kind)` satisfies one trigger rule pattern.
///
/// This is the single authoritative pattern matcher shared by tenant staging,
/// worker rule routing and protocol mocks. The grammar is `<path>[#<event>]`,
/// and the exact contract is:
///
/// - The pattern splits at the first `#`. When `#` is present both sides must
///   be non-empty; when `#` is absent the rule matches every event kind.
/// - The event side is either `*` (any kind) or a kind compared against
///   `event_kind` ASCII case-insensitively.
/// - The path side must be non-empty and must not contain an empty `/`
///   separated segment, so `""`, `"mail/"`, `"/mail"` and `"mail//box"` are
///   rejected before any matching happens.
/// - The path side matches only by exact equality with `source_path` or by one
///   trailing `*` acting as a prefix wildcard: `"pg/db#write"` matches only
///   `"pg/db"`, `"obj/certs/*"` matches every path starting with `"obj/certs/"`
///   and `"*"` matches every path. A `*` at any other position is a literal
///   character, so `"obj/*/certs"` matches only that exact path text.
///
/// The function is pure, allocation-free and total: rejected patterns and
/// non-matching inputs both return `false`.
#[inline]
#[must_use]
pub fn match_event_pattern(pattern: &str, source_path: &str, event_kind: &str) -> bool {
  let (path_pat, kind_pat) = match pattern.split_once('#') {
    Some((path, kind)) => (path, Some(kind)),
    None => (pattern, None),
  };
  if path_pat.is_empty() || path_pat.split('/').any(str::is_empty) {
    return false;
  }
  if let Some(kind) = kind_pat
    && (kind.is_empty() || (kind != "*" && !kind.eq_ignore_ascii_case(event_kind)))
  {
    return false;
  }
  if path_pat == source_path {
    return true;
  }
  match path_pat.strip_suffix('*') {
    Some(prefix) => source_path.starts_with(prefix),
    None => false,
  }
}
