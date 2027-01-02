//! Lifecycle, progress and checkpoint metadata encoding of replica generations.
use core::result::Result as CoreResult;

use anydb_base::OrgId;
use anydb_valkey_repl::{Error, ReplPos, Result};
use anyframe::{FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_frame, encode_frame};

use super::{Checkpoint, control_key};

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

const GEN_ALLOC_MAGIC: [u8; 4] = *b"VKGA";
const CHECKPOINT_MAGIC: [u8; 4] = *b"VKCP";
const LIFECYCLE_MAGIC: [u8; 4] = *b"VKGL";
const PROGRESS_MAGIC: [u8; 4] = *b"VKGP";
const STAGING_MAGIC: [u8; 4] = *b"VKGS";
const CONTROL_FRAME_VER: u16 = 1;

const GEN_ALLOC_LEN: usize = 8;
const STAGING_LEN: usize = 8;
const LIFECYCLE_LEN: usize = 9;
const PROGRESS_HEAD_LEN: usize = 13;
const CHECKPOINT_HEAD_LEN: usize = 68;
const MAX_CONTROL_FRAME_BYTES: usize = 64 * 1024;

pub(crate) fn seal_control_frame_raw(magic: [u8; 4], payload: &[u8]) -> CoreResult<Vec<u8>, ()> {
  let spec = FrameSpec {
    incompat_flags: INCOMPAT_CANONICAL_STRICT,
    ..FrameSpec::raw(magic, CONTROL_FRAME_VER)
  };
  encode_frame(spec, payload).map_err(|_| ())
}

pub(crate) fn open_control_frame_raw(magic: [u8; 4], raw: &[u8]) -> CoreResult<&[u8], ()> {
  let frame = decode_frame(
    raw,
    Some(magic),
    INCOMPAT_CANONICAL_STRICT,
    MAX_CONTROL_FRAME_BYTES,
  )
  .map_err(|_| ())?;
  if frame.hdr.format_ver != CONTROL_FRAME_VER {
    return Err(());
  }
  Ok(frame.payload)
}

fn seal_control_frame(magic: [u8; 4], payload: &[u8]) -> Result<Vec<u8>> {
  seal_control_frame_raw(magic, payload).map_err(|()| Error::Corrupt)
}

fn open_control_frame(magic: [u8; 4], raw: &[u8]) -> Result<&[u8]> {
  open_control_frame_raw(magic, raw).map_err(|()| Error::Corrupt)
}

pub(super) fn encode_gen_alloc(generation: u64) -> Result<Vec<u8>> {
  if matches!(generation, 0 | u64::MAX) {
    return Err(Error::Corrupt);
  }
  seal_control_frame(GEN_ALLOC_MAGIC, &generation.to_le_bytes())
}

pub(super) fn decode_gen_alloc(raw: &[u8]) -> Result<u64> {
  let payload = open_control_frame(GEN_ALLOC_MAGIC, raw)?;
  let word: [u8; GEN_ALLOC_LEN] = payload.try_into().map_err(|_| Error::Corrupt)?;
  let generation = u64::from_le_bytes(word);
  if matches!(generation, 0 | u64::MAX) {
    return Err(Error::Corrupt);
  }
  Ok(generation)
}

pub(super) fn encode_staging(generation: u64) -> Result<Vec<u8>> {
  if generation == u64::MAX {
    return Err(Error::Corrupt);
  }
  seal_control_frame(STAGING_MAGIC, &generation.to_le_bytes())
}

pub(crate) fn decode_staging(raw: &[u8]) -> Result<u64> {
  let payload = open_control_frame(STAGING_MAGIC, raw)?;
  let word: [u8; STAGING_LEN] = payload.try_into().map_err(|_| Error::Corrupt)?;
  let generation = u64::from_le_bytes(word);
  if generation == u64::MAX {
    return Err(Error::Corrupt);
  }
  Ok(generation)
}

pub(super) fn encode_checkpoint(ckpt: Checkpoint, source: &str) -> Result<Vec<u8>> {
  if matches!(ckpt.generation, 0 | u64::MAX) {
    return Err(Error::Corrupt);
  }
  let src_len = u32::try_from(source.len()).map_err(|_| Error::Corrupt)?;
  let mut body = Vec::with_capacity(CHECKPOINT_HEAD_LEN + source.len());
  body.extend_from_slice(&ckpt.pos.repl_id);
  body.extend_from_slice(&ckpt.pos.offset.to_le_bytes());
  body.extend_from_slice(&ckpt.generation.to_le_bytes());
  body.extend_from_slice(&ckpt.db.to_le_bytes());
  body.extend_from_slice(&src_len.to_le_bytes());
  body.extend_from_slice(source.as_bytes());
  seal_control_frame(CHECKPOINT_MAGIC, &body)
}

pub(crate) fn decode_checkpoint_raw(raw: &[u8]) -> Result<(Checkpoint, &str)> {
  let payload = open_control_frame(CHECKPOINT_MAGIC, raw)?;
  let (head, rest) = payload
    .split_first_chunk::<CHECKPOINT_HEAD_LEN>()
    .ok_or(Error::Corrupt)?;
  let word = |i: usize| -> Result<u64> {
    Ok(u64::from_le_bytes(
      head[i..i + 8].try_into().map_err(|_| Error::Corrupt)?,
    ))
  };
  let offset = word(40)?;
  let generation = word(48)?;
  let db = word(56)?;
  let src_len_bytes: [u8; 4] = head[64..68].try_into().map_err(|_| Error::Corrupt)?;
  let src_len = usize::try_from(u32::from_le_bytes(src_len_bytes)).map_err(|_| Error::Corrupt)?;
  if rest.len() != src_len {
    return Err(Error::Corrupt);
  }
  let source = str::from_utf8(rest).map_err(|_| Error::Corrupt)?;
  if matches!(generation, 0 | u64::MAX) {
    return Err(Error::Corrupt);
  }
  let pos = ReplPos::parse(&head[..40], offset)?;
  Ok((
    Checkpoint {
      generation,
      db,
      pos,
    },
    source,
  ))
}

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

pub fn encode_lifecycle(state: GenerationState, resource: u64) -> Result<Vec<u8>> {
  let mut body = [0_u8; LIFECYCLE_LEN];
  body[0] = state.tag();
  body[1..].copy_from_slice(&resource.to_le_bytes());
  seal_control_frame(LIFECYCLE_MAGIC, &body)
}

pub(super) fn decode_lifecycle(raw: &[u8]) -> Result<(GenerationState, u64)> {
  let payload = open_control_frame(LIFECYCLE_MAGIC, raw)?;
  let (head, body) = payload.split_first().ok_or(Error::Corrupt)?;
  let resource: [u8; 8] = body.try_into().map_err(|_| Error::Corrupt)?;
  Ok((
    GenerationState::from_tag(*head)?,
    u64::from_le_bytes(resource),
  ))
}

pub(super) fn encode_progress(progress: &ReclaimProgress) -> Result<Vec<u8>> {
  if progress.done && progress.cursor.is_empty() {
    return Err(Error::Corrupt);
  }
  let cursor_len = u32::try_from(progress.cursor.len()).map_err(|_| Error::Corrupt)?;
  let mut body = Vec::with_capacity(PROGRESS_HEAD_LEN + progress.cursor.len());
  body.push(u8::from(progress.done));
  body.extend_from_slice(&progress.deleted.to_le_bytes());
  body.extend_from_slice(&cursor_len.to_le_bytes());
  body.extend_from_slice(&progress.cursor);
  seal_control_frame(PROGRESS_MAGIC, &body)
}

pub(super) fn decode_progress(raw: &[u8]) -> Result<ReclaimProgress> {
  let payload = open_control_frame(PROGRESS_MAGIC, raw)?;
  let (head, cursor) = payload
    .split_first_chunk::<PROGRESS_HEAD_LEN>()
    .ok_or(Error::Corrupt)?;
  let done = match head[0] {
    0 => false,
    1 => true,
    _ => return Err(Error::Corrupt),
  };
  let deleted = u64::from_le_bytes(head[1..9].try_into().map_err(|_| Error::Corrupt)?);
  let cursor_len = usize::try_from(u32::from_le_bytes(
    head[9..13].try_into().map_err(|_| Error::Corrupt)?,
  ))
  .map_err(|_| Error::Corrupt)?;
  if cursor.len() != cursor_len || (done && cursor.is_empty()) {
    return Err(Error::Corrupt);
  }
  Ok(ReclaimProgress {
    done,
    cursor: cursor.to_vec(),
    deleted,
  })
}

pub(super) fn decode_position_generation(raw: &[u8]) -> Result<u64> {
  let (ckpt, _) = decode_checkpoint_raw(raw)?;
  Ok(ckpt.generation)
}
