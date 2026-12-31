//! Lifecycle, progress and checkpoint metadata encoding of replica generations.
use anydb_base::OrgId;
use anydb_valkey_repl::{Error, Result};

use super::control_key;

/// Lifecycle phase of one Valkey replica snapshot generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GenerationState {
  /// Snapshot generation that is still receiving data and is not published.
  Staging,
  /// Published generation currently selected by a resource checkpoint.
  Visible,
  /// Previously published generation that is no longer selected.
  Retired,
  /// Generation atomically claimed by a reclaim pass before any deletion.
  Reclaiming,
}

impl GenerationState {
  const fn tag(self) -> u8 {
    match self {
      Self::Staging => 0,
      Self::Visible => 1,
      Self::Retired => 2,
      Self::Reclaiming => 3,
    }
  }

  fn from_tag(raw: u8) -> Result<Self> {
    match raw {
      0 => Ok(Self::Staging),
      1 => Ok(Self::Visible),
      2 => Ok(Self::Retired),
      3 => Ok(Self::Reclaiming),
      _ => Err(Error::Corrupt),
    }
  }
}

/// Durable metadata of one replica generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GenerationInfo {
  /// Allocated generation number.
  pub generation: u64,
  /// Resource that owns the generation.
  pub resource: u64,
  /// Current lifecycle phase.
  pub state: GenerationState,
}

/// Reason a reclaim pass must leave one generation untouched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReclaimBlock {
  /// The generation is the resource's current visible checkpoint target.
  Visible,
  /// A receiver is still actively staging this generation.
  Staging,
  /// Old connections still hold reader leases for this generation.
  Readers,
  /// Another reclaim task currently owns the generation lock.
  Busy,
}

/// Durable progress of one bounded generation reclaim.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct ReclaimProgress {
  /// Whether the whole generation range has been destroyed.
  pub done: bool,
  /// Exclusive lower bound of the next deletion batch.
  pub cursor: Vec<u8>,
  /// Live keys removed by completed batches.
  pub deleted: u64,
}

const LIFECYCLE_LEN: usize = 9;
const PROGRESS_HEAD_LEN: usize = 9;

pub(super) fn lifecycle_key(org: OrgId, generation: u64) -> Vec<u8> {
  let mut key = control_key(org, b'l');
  key.extend_from_slice(&generation.to_be_bytes());
  key
}

pub(super) fn progress_key(org: OrgId, generation: u64) -> Vec<u8> {
  let mut key = control_key(org, b'q');
  key.extend_from_slice(&generation.to_be_bytes());
  key
}

pub(super) fn encode_lifecycle(state: GenerationState, resource: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(LIFECYCLE_LEN);
  out.push(state.tag());
  out.extend_from_slice(&resource.to_be_bytes());
  out
}

pub(super) fn decode_lifecycle(raw: &[u8]) -> Result<(GenerationState, u64)> {
  let (head, body) = raw.split_first().ok_or(Error::Corrupt)?;
  let resource: [u8; 8] = body.try_into().map_err(|_| Error::Corrupt)?;
  Ok((
    GenerationState::from_tag(*head)?,
    u64::from_be_bytes(resource),
  ))
}

pub(super) fn encode_progress(progress: &ReclaimProgress) -> Vec<u8> {
  let mut out = Vec::with_capacity(PROGRESS_HEAD_LEN + progress.cursor.len());
  out.push(u8::from(progress.done));
  out.extend_from_slice(&progress.deleted.to_be_bytes());
  out.extend_from_slice(&progress.cursor);
  out
}

pub(super) fn decode_progress(raw: &[u8]) -> Result<ReclaimProgress> {
  let (head, cursor) = raw
    .split_first_chunk::<PROGRESS_HEAD_LEN>()
    .ok_or(Error::Corrupt)?;
  let mut deleted = [0_u8; 8];
  deleted.copy_from_slice(&head[1..]);
  Ok(ReclaimProgress {
    done: match head[0] {
      0 => false,
      1 => true,
      _ => return Err(Error::Corrupt),
    },
    cursor: cursor.to_vec(),
    deleted: u64::from_be_bytes(deleted),
  })
}

pub(super) fn decode_position_generation(raw: &[u8]) -> Result<u64> {
  let header = raw.get(..64).ok_or(Error::Corrupt)?;
  let word = header.get(48..56).ok_or(Error::Corrupt)?;
  let raw_word: [u8; 8] = word.try_into().map_err(|_| Error::Corrupt)?;
  let generation = u64::from_le_bytes(raw_word);
  if matches!(generation, 0 | u64::MAX) {
    return Err(Error::Corrupt);
  }
  Ok(generation)
}

pub(super) fn after_key(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len() + 1);
  out.extend_from_slice(key);
  out.push(0);
  out
}
