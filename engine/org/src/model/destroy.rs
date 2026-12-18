//! Org destruction and engine allocation records.

use anydb_base::{EngineKind, OrgId};
use hipstr::LocalHipStr;

use crate::{codec, error::Result};

/// Durable progress phase of one permanent org deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OrgDestroyPhase {
  /// The org is frozen and its deletion intent is durable, but the org
  /// directory is still present.
  Intent = 0,
  /// The org directory was removed together with the captured reclaim tokens.
  DirectoryDeleted = 1,
}

impl OrgDestroyPhase {
  /// Raw discriminant stored in the task record.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant.
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::Intent),
      1 => Some(Self::DirectoryDeleted),
      _ => None,
    }
  }
}

/// One engine reclaim step captured for an org deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrgDestroyStep {
  /// Engine whose allocation must be reclaimed.
  pub engine: EngineKind,
  /// Engine-owned reclaim token captured before the org directory removal.
  ///
  /// Zero means the engine was offline during the drop; a later runtime
  /// prepares and reclaims its current generation before finishing.
  pub reclaim_token: u64,
}

/// Durable intent and reentrant progress of one permanent org deletion.
///
/// The task is committed before the first irreversible cleanup step, together
/// with the frozen org row. Recovery rescans this record instead of guessing
/// from engine-local markers, so a crash between generation freezing and the
/// directory transaction still finds and finishes the deletion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrgDestroyTask {
  /// Org being destroyed.
  pub org_id: OrgId,
  /// Org routing name captured at intent time, used to recheck ownership.
  pub name: LocalHipStr<'static>,
  /// Last durable phase.
  pub phase: OrgDestroyPhase,
  /// Whether the caller already completed operations that precede the org
  /// directory removal, such as the PostgreSQL database teardown in `DROP ORG`.
  pub dbs_cleared: bool,
  /// Per-engine reclaim steps, populated before the directory transaction.
  pub step_li: Vec<OrgDestroyStep>,
}

impl OrgDestroyTask {
  /// Encodes the destroy task.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_destroy(self)
  }

  /// Decodes one destroy task.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_destroy(raw)
  }
}

/// One engine allocation of an org inside the shared TiKV cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineAllocation {
  /// Org owning the allocation.
  pub org_id: OrgId,
  /// Allocated protocol engine.
  pub engine: EngineKind,
  /// TiKV API v2 keyspace id resolved for the engine keyspace.
  pub keyspace_id: u32,
  /// Per-engine connection cap; zero inherits the org cap.
  pub max_conn: u32,
}

impl EngineAllocation {
  /// Builds one engine allocation row.
  #[inline]
  pub const fn new(org_id: OrgId, engine: EngineKind, keyspace_id: u32, max_conn: u32) -> Self {
    Self {
      org_id,
      engine,
      keyspace_id,
      max_conn,
    }
  }

  /// Encodes the allocation row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_allocation(self)
  }

  /// Decodes the allocation row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_allocation(raw)
  }
}
