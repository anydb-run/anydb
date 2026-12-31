//! Engine-neutral pessimistic row-lock policy shared by the IR, planner,
//! executor and storage router.

/// SQL locking strength requested by `FOR UPDATE` / `FOR SHARE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum LockStrength {
  /// `FOR UPDATE`.
  #[default]
  Update,
  /// `FOR NO KEY UPDATE`.
  NoKeyUpdate,
  /// `FOR SHARE`.
  Share,
  /// `FOR KEY SHARE`.
  KeyShare,
}

/// What a lock statement does when a key is already locked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum LockWait {
  /// Block until the holder commits or rolls back.
  #[default]
  Block,
  /// Fail immediately with `55P03`.
  NoWait,
  /// Silently skip conflicting rows.
  SkipLocked,
}
