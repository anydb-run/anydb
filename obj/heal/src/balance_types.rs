//! Configuration, statistics, and checkpoint types for [`crate::PoolRebalancer`].

use anydb_spi_obj::ListCursor;
use crc32c_simd::{crc32c, seal_tagged_frame, verify_tagged_frame};
use icode::{Decode, Encode};

use crate::{
  error::{HealErr, HealResult},
  heal::HealDeduplicator,
};

const CKPT_MAGIC: [u8; 4] = *b"RCKP";
const CKPT_VERSION: u16 = 1;

/// Budget limits applied per rebalance pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebalanceCfg {
  /// Maximum objects migrated per pass.
  pub max_obj_per_pass: usize,
  /// Maximum bytes migrated per pass.
  pub max_byte_per_pass: u64,
}

impl Default for RebalanceCfg {
  fn default() -> Self {
    Self {
      max_obj_per_pass: 32,
      max_byte_per_pass: 64 * 1024 * 1024,
    }
  }
}

/// Summary counters returned by [`crate::PoolRebalancer`] passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RebalanceStats {
  /// Newly committed object migrations whose pinned source generation was deleted.
  pub migrated: usize,
  /// Objects skipped due to destination conflict or concurrent source change.
  pub skipped: usize,
  /// Objects skipped because destination already held different content.
  pub conflicts: usize,
  /// Objects skipped because source changed concurrently after being pinned.
  pub version_conflicts: usize,
  /// Previously switch-committed source generations cleaned up during recovery.
  pub cleaned_up: usize,
  /// Total payload bytes newly migrated during this pass.
  pub bytes_moved: u64,
}

const DEFAULT_SEEN_GENERATION_CAP: usize = 16_384;

/// Bounded FIFO-evicting `(key, version)` deduplication window for resumable rebalance passes.
#[derive(Debug, Clone)]
pub struct SeenGenerations {
  inner: HealDeduplicator,
}

impl Default for SeenGenerations {
  fn default() -> Self {
    Self::with_capacity(DEFAULT_SEEN_GENERATION_CAP)
  }
}

impl SeenGenerations {
  /// Creates a bounded generation window retaining at most `cap` recent entries (`cap == 0` disables retention).
  #[must_use]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      inner: HealDeduplicator::new_with_cap(cap),
    }
  }

  /// Number of generation keys currently retained in the bounded window.
  #[must_use]
  pub fn len(&self) -> usize {
    self.inner.len()
  }

  /// Whether the window is empty.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }

  /// Returns whether `pair` is present in the recent generation window.
  #[must_use]
  pub fn contains(&self, pair: &(Box<str>, u64)) -> bool {
    self.inner.contains_pair(pair)
  }

  /// Records `(key, version)`, evicting the oldest entry if capacity is reached.
  pub fn insert(&mut self, pair: (Box<str>, u64)) -> bool {
    self.inner.mark_if_new(&pair.0, pair.1)
  }
}

#[derive(Encode, Decode)]
struct EncodedCheckpoint {
  next_cursor: Option<String>,
  seen: Vec<(String, u64)>,
  migrated: u64,
  skipped: u64,
  conflicts: u64,
  version_conflicts: u64,
  cleaned_up: u64,
  bytes_moved: u64,
  batch_cnt: u64,
  completed: bool,
  stream_chunk_byte: u64,
}

/// Resumable pagination cursor and generation deduplication state across rebalance batches.
#[derive(Debug, Clone, Default)]
pub struct RebalanceCheckpoint {
  /// Next pagination cursor (`None` = start from prefix beginning).
  pub next_cursor: Option<ListCursor>,
  /// Bounded window of `(key, version)` pairs recently migrated or reconciled.
  pub seen_generations: SeenGenerations,
  /// Cumulative migration counters across resumed passes.
  pub total: RebalanceStats,
  /// Number of batches executed so far.
  pub batch_cnt: usize,
  /// `true` once the entire prefix listing has been drained without truncation.
  pub completed: bool,
  /// Optional stream chunk size (`0` uses bounded pass budget up to 1 MiB).
  pub stream_chunk_byte: usize,
}

impl RebalanceCheckpoint {
  /// Serializes this rebalance checkpoint into a CRC32C-verified binary frame.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let wire = EncodedCheckpoint {
      next_cursor: self.next_cursor.as_ref().map(|c| c.as_str().to_owned()),
      seen: self
        .seen_generations
        .inner
        .iter_fifo()
        .map(|(k, v)| (k.as_ref().to_owned(), *v))
        .collect(),
      migrated: self.total.migrated as u64,
      skipped: self.total.skipped as u64,
      conflicts: self.total.conflicts as u64,
      version_conflicts: self.total.version_conflicts as u64,
      cleaned_up: self.total.cleaned_up as u64,
      bytes_moved: self.total.bytes_moved,
      batch_cnt: self.batch_cnt as u64,
      completed: self.completed,
      stream_chunk_byte: self.stream_chunk_byte as u64,
    };
    let mut out = Vec::with_capacity(128);
    out.extend_from_slice(&CKPT_MAGIC);
    out.extend_from_slice(&CKPT_VERSION.to_le_bytes());
    out.extend_from_slice(&icode::encode(&wire));
    out.extend_from_slice(&0_u32.to_le_bytes());
    let _ = seal_tagged_frame(&mut out);
    out
  }

  /// Decodes and verifies a CRC32C-framed rebalance checkpoint snapshot.
  pub fn decode(raw: &[u8]) -> HealResult<Self> {
    if raw.len() < 10 || raw[..4] != CKPT_MAGIC {
      return Err(HealErr::Switch(Box::from(
        "invalid rebalance checkpoint header",
      )));
    }
    let ver = u16::from_le_bytes([raw[4], raw[5]]);
    if ver != CKPT_VERSION {
      return Err(HealErr::Switch(
        format!("unsupported rebalance checkpoint version {ver}").into(),
      ));
    }
    let Some(body) = verify_tagged_frame(raw) else {
      let body_end = raw.len() - 4;
      let want = u32::from_le_bytes([
        raw[body_end],
        raw[body_end + 1],
        raw[body_end + 2],
        raw[body_end + 3],
      ]);
      let actual = crc32c(&raw[..body_end]);
      return Err(HealErr::Switch(
        format!("corrupt rebalance checkpoint crc: expected {want:#x}, got {actual:#x}").into(),
      ));
    };
    let wire: EncodedCheckpoint = icode::decode(&body[6..]).map_err(|err| {
      HealErr::Switch(format!("decode rebalance checkpoint failed: {err}").into())
    })?;
    let mut seen_generations = SeenGenerations::default();
    for (key, ver) in wire.seen {
      seen_generations.insert((key.into_boxed_str(), ver));
    }
    Ok(Self {
      next_cursor: wire.next_cursor.as_deref().map(ListCursor::new),
      seen_generations,
      total: RebalanceStats {
        migrated: usize::try_from(wire.migrated).unwrap_or(usize::MAX),
        skipped: usize::try_from(wire.skipped).unwrap_or(usize::MAX),
        conflicts: usize::try_from(wire.conflicts).unwrap_or(usize::MAX),
        version_conflicts: usize::try_from(wire.version_conflicts).unwrap_or(usize::MAX),
        cleaned_up: usize::try_from(wire.cleaned_up).unwrap_or(usize::MAX),
        bytes_moved: wire.bytes_moved,
      },
      batch_cnt: usize::try_from(wire.batch_cnt).unwrap_or(usize::MAX),
      completed: wire.completed,
      stream_chunk_byte: usize::try_from(wire.stream_chunk_byte).unwrap_or(usize::MAX),
    })
  }
}
