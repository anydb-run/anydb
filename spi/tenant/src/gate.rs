//! Recursive tenant ancestor path and semilattice tenant gate.

use core::{fmt, slice::Iter};

use anydb_spi_type::{EngineId, EngineMask, Epoch, TenantId};

/// Hard maximum tenant nesting depth.
pub const MAX_TENANT_DEPTH: usize = 16;

/// Immutable fixed-capacity ancestor path from root to the owning tenant.
///
/// Slot `0` is always [`TenantId::ROOT`] and the last valid slot is the tenant
/// itself. The path is copied by value and never heap allocated.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct AncestorPath {
  depth: u8,
  node_li: [TenantId; MAX_TENANT_DEPTH],
}

impl Default for AncestorPath {
  #[inline]
  fn default() -> Self {
    Self::root()
  }
}

impl AncestorPath {
  /// Returns the root path containing only [`TenantId::ROOT`].
  #[inline]
  pub const fn root() -> Self {
    Self {
      depth: 1,
      node_li: [TenantId::ROOT; MAX_TENANT_DEPTH],
    }
  }

  /// Builds a path from an ordered slice starting at the root.
  ///
  /// # Errors
  ///
  /// Rejects empty paths, non-root heads, duplicate entries and paths deeper
  /// than [`MAX_TENANT_DEPTH`].
  pub fn from_slice(node_li: &[TenantId]) -> crate::Result<Self> {
    if node_li.is_empty() || node_li.len() > MAX_TENANT_DEPTH {
      return Err(crate::Error::DepthExceeded);
    }
    if !node_li[0].is_root() {
      return Err(crate::Error::InvalidArgument(
        "ancestor path must start at root",
      ));
    }
    let mut out = Self::root();
    for node in node_li.iter().skip(1) {
      out = out.push(*node)?;
    }
    Ok(out)
  }

  /// Returns a child path when appending `child` stays within the depth limit.
  ///
  /// # Errors
  ///
  /// Returns [`crate::Error::DepthExceeded`] for a 17th level.
  pub fn push(&self, child: TenantId) -> crate::Result<Self> {
    if self.contains(child) || self.depth as usize >= MAX_TENANT_DEPTH {
      return Err(crate::Error::DepthExceeded);
    }
    let mut out = *self;
    let slot = out.depth as usize;
    out.node_li[slot] = child;
    out.depth += 1;
    Ok(out)
  }

  /// Rebuilds a path with the same root prefix and no entry below `depth`.
  ///
  /// # Errors
  ///
  /// Rejects `depth == 0` or `depth` greater than the current depth.
  pub fn truncate(&self, depth: usize) -> crate::Result<Self> {
    if depth == 0 || depth > self.depth as usize {
      return Err(crate::Error::DepthExceeded);
    }
    let mut out = Self::root();
    for node in self.node_li.iter().take(depth).skip(1) {
      out = out.push(*node)?;
    }
    Ok(out)
  }

  /// Number of nodes in the path.
  #[inline]
  pub const fn depth(&self) -> usize {
    self.depth as usize
  }

  /// The owning tenant (last path node).
  #[inline]
  pub fn tenant_id(&self) -> TenantId {
    self.node_li[self.depth as usize - 1]
  }

  /// Immediate parent, or `None` for the root path.
  #[inline]
  pub fn parent_id(&self) -> Option<TenantId> {
    if self.depth <= 1 {
      None
    } else {
      Some(self.node_li[self.depth as usize - 2])
    }
  }

  /// O(D) containment check used for control-plane delegation.
  #[inline]
  pub fn contains(&self, tenant_id: TenantId) -> bool {
    self.node_li[..self.depth as usize].contains(&tenant_id)
  }

  /// Valid prefix slice.
  #[inline]
  pub fn as_slice(&self) -> &[TenantId] {
    &self.node_li[..self.depth as usize]
  }

  /// Iterates from root to the current tenant.
  #[inline]
  pub fn iter(&self) -> Iter<'_, TenantId> {
    self.as_slice().iter()
  }

  /// Checks whether a rule owned by `owner` with `scope` applies to an event from this path.
  ///
  /// `SelfOnly` matches only when the origin tenant (`self.tenant_id()`) equals `owner`.
  /// `Subtree` requires a control-plane (`is_sys`) event whose ancestor path contains `owner`.
  #[inline]
  pub fn allows_event_scope(
    &self,
    scope: crate::EventScope,
    owner: TenantId,
    is_sys: bool,
  ) -> bool {
    match scope {
      crate::EventScope::SelfOnly => self.tenant_id().get() == owner.get(),
      crate::EventScope::Subtree => is_sys && self.contains(owner),
    }
  }
}

impl fmt::Debug for AncestorPath {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_list().entries(self.as_slice()).finish()
  }
}

/// Compact non-bypassable tenant policy gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenantGate {
  /// Tenant subtree is administratively frozen.
  pub suspended: bool,
  /// All sessions must use TLS.
  pub require_tls: bool,
  /// Quota gate tripped.
  pub quota_exceeded: bool,
  /// Bitwise intersection of allowed engines across the ancestor path.
  pub engine_mask: EngineMask,
  /// Minimum timeout ceiling in milliseconds (`u64::MAX` means unset).
  pub timeout_ceiling: u64,
  /// Highest policy epoch observed.
  pub epoch: Epoch,
  /// Local trigger rule bitmap on this tenant node.
  pub has_local_rule_mask: EngineMask,
  /// Whether any ancestor subscribes to control-plane subtree events.
  pub has_subtree_sys_rule: bool,
}

impl Default for TenantGate {
  #[inline]
  fn default() -> Self {
    Self {
      suspended: false,
      require_tls: false,
      quota_exceeded: false,
      engine_mask: EngineMask::ALL,
      timeout_ceiling: u64::MAX,
      epoch: Epoch::new(0),
      has_local_rule_mask: EngineMask::EMPTY,
      has_subtree_sys_rule: false,
    }
  }
}

impl TenantGate {
  /// Semilattice meet composing one child policy with its ancestor path.
  #[inline]
  #[must_use]
  pub const fn meet(self, other: Self) -> Self {
    let timeout_ceiling = if self.timeout_ceiling < other.timeout_ceiling {
      self.timeout_ceiling
    } else {
      other.timeout_ceiling
    };
    let epoch = if self.epoch.get() > other.epoch.get() {
      self.epoch
    } else {
      other.epoch
    };
    Self {
      suspended: self.suspended || other.suspended,
      require_tls: self.require_tls || other.require_tls,
      quota_exceeded: self.quota_exceeded || other.quota_exceeded,
      engine_mask: self.engine_mask.intersect(other.engine_mask),
      timeout_ceiling,
      epoch,
      has_local_rule_mask: self.has_local_rule_mask.union(other.has_local_rule_mask),
      has_subtree_sys_rule: self.has_subtree_sys_rule || other.has_subtree_sys_rule,
    }
  }

  /// Whether this gate blocks all operations on `engine`.
  #[inline]
  pub const fn blocks_engine(&self, engine: EngineId) -> bool {
    self.suspended || self.quota_exceeded || !self.engine_mask.contains(engine)
  }

  /// Whether a business write on `engine` may skip trigger lookup.
  #[inline]
  pub const fn has_business_rules(&self, engine: EngineId) -> bool {
    self.has_local_rule_mask.contains(engine)
  }

  /// Whether a control-plane write must inspect subtree rules.
  #[inline]
  pub const fn needs_subtree_sys_rules(&self) -> bool {
    self.has_subtree_sys_rule
  }
}
