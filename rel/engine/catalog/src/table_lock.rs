//! Durable table-lock holder value codec.

use anydb_base::{LeaseOwnerId, NodeId};

use crate::{
  error::{Error, Result},
  lease::{LeaseOwnerKind, decode_node_owner},
};

/// Fixed encoded width of one table-lock holder row.
pub const TABLE_LOCK_HOLDER_LEN: usize = 27;
/// Number of PostgreSQL table-lock modes (`0..8`).
pub const TABLE_LOCK_MODE_CNT: u8 = 8;
/// Codec version written into one holder row.
const TABLE_LOCK_HOLDER_VER: u8 = 3;

/// One durable table-lock holder row value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableLockHolder {
  /// Owner core of the holding session, used to reclaim a dead node.
  pub owner_id: LeaseOwnerId,
  /// Explicit tag describing whether `owner_id` embeds a node identifier.
  pub owner_kind: LeaseOwnerKind,
  /// Lock mode rank from weakest (`0`) to strongest (`7`).
  pub mode: u8,
  /// Acquisition generation; every new acquisition picks a fresh value.
  pub epoch: u64,
}

impl TableLockHolder {
  /// Complete node identifier recorded in this holder's owner bytes.
  ///
  /// Returns `None` when `owner_kind` is [`LeaseOwnerKind::Opaque`], even if
  /// the trailing bytes of `owner_id` happen to be zero.
  #[inline]
  pub fn node_id(&self) -> Option<NodeId> {
    match self.owner_kind {
      LeaseOwnerKind::Opaque => None,
      LeaseOwnerKind::Node => decode_node_owner(self.owner_id),
    }
  }

  /// Encodes the fixed-width holder row.
  #[must_use]
  pub fn encode(&self) -> [u8; TABLE_LOCK_HOLDER_LEN] {
    let mut out = [0_u8; TABLE_LOCK_HOLDER_LEN];
    out[..16].copy_from_slice(&self.owner_id.get());
    out[16] = self.mode;
    out[17] = TABLE_LOCK_HOLDER_VER;
    out[18] = self.owner_kind.as_u8();
    out[19..27].copy_from_slice(&self.epoch.to_be_bytes());
    out
  }

  /// Decodes one holder row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != TABLE_LOCK_HOLDER_LEN || raw[17] != TABLE_LOCK_HOLDER_VER {
      return Err(Error::CorruptValue);
    }
    let mode = raw[16];
    if mode >= TABLE_LOCK_MODE_CNT {
      return Err(Error::CorruptValue);
    }
    let mut owner = [0_u8; 16];
    owner.copy_from_slice(&raw[..16]);
    Ok(Self {
      owner_id: LeaseOwnerId::new(owner),
      owner_kind: LeaseOwnerKind::from_repr(raw[18]).ok_or(Error::CorruptValue)?,
      mode,
      epoch: u64::from_be_bytes(raw[19..27].try_into().map_err(|_| Error::CorruptValue)?),
    })
  }
}

/// PostgreSQL table-lock conflict matrix indexed by mode rank.
const TABLE_LOCK_CONFLICT: [[bool; TABLE_LOCK_MODE_CNT as usize]; TABLE_LOCK_MODE_CNT as usize] = [
  [false, false, false, false, false, false, false, true],
  [false, false, false, false, false, false, true, true],
  [false, false, false, false, true, true, true, true],
  [false, false, false, true, true, true, true, true],
  [false, false, true, true, false, true, true, true],
  [false, false, true, true, true, true, true, true],
  [false, true, true, true, true, true, true, true],
  [true, true, true, true, true, true, true, true],
];

/// Whether two table-lock mode ranks are mutually incompatible.
#[must_use]
pub fn table_lock_mode_conflict(left: u8, right: u8) -> bool {
  TABLE_LOCK_CONFLICT
    .get(usize::from(left))
    .and_then(|row| row.get(usize::from(right)))
    .copied()
    .unwrap_or(true)
}

/// Relation scope of one table lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableLockScope {
  /// Org owning the relation.
  pub org_id: u64,
  /// Database owning the relation.
  pub db_id: u64,
  /// Logical table identifier.
  pub table_id: u64,
}

/// Session and owning core of one table-lock holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableLockHolderId {
  /// Session identifier unique inside one core.
  pub holder_id: u64,
  /// Durable core owner used to reclaim dead nodes.
  pub owner_id: LeaseOwnerId,
}

/// Outcome of one non-blocking table-lock acquisition attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableLockAcquire {
  /// The requested mode is now held by this session.
  Acquired,
  /// Another live holder conflicts with the requested mode.
  Conflict,
}
