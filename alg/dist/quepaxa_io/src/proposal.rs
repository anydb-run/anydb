//! Slot, step, priority-ordered proposal types and deterministic RNG.

use core::{
  cmp::Ordering,
  fmt::{Display, Formatter, Result as FmtResult},
};
use std::rc::Rc;

use crypto_base::{SPLITMIX_GAMMA, SPLITMIX_MIX1, splitmix64};
use memento_hash::NodeId;

/// Monotonic log position starting at 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Slot(pub u64);

impl Display for Slot {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "slot-{}", self.0)
  }
}

/// Logical clock within one slot: `4 * round + phase`.
pub type Step = u32;

/// First proposer step (round 1, phase 0).
pub const FIRST_STEP: Step = 4;

/// Upper bound guarding step arithmetic from overflow.
pub const MAX_STEP: Step = u32::MAX - 16;

/// Upper slot bound guarding window arithmetic from `u64` overflow.
pub(crate) const MAX_SLOT: u64 = u64::MAX - (1 << 32);

/// First exclusive slot index past [`MAX_SLOT`].
pub(crate) const MAX_NEXT_SLOT: u64 = MAX_SLOT + 1;

/// Reserved priority for the preferred leader's round-1 fast path.
pub const LEADER_PRIORITY: u64 = u64::MAX;

/// Unique identity of one proposed value across the witness group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ValueKey {
  /// Replica that originated the proposal.
  pub origin: NodeId,
  /// Monotonically increasing instance incarnation at `origin`.
  pub incarnation: u64,
  /// Strictly increasing sequence number within `incarnation` at `origin`.
  pub seq: u64,
}

/// Value paired with a consensus priority, totally ordered by `(priority, key)`.
///
/// Equality and ordering intentionally ignore `payload`: a `(origin, incarnation, seq)`
/// [`ValueKey`] identifies one immutable payload across restarts and clean-disk rejoins.
#[derive(Debug, Clone)]
pub struct Proposal {
  /// Priority assigned for the current step.
  pub priority: u64,
  /// Globally unique value identifier.
  pub key: ValueKey,
  /// Opaque replicated command bytes.
  pub payload: Vec<u8>,
}

impl Proposal {
  /// Builds a key-only proposal that carries no payload bytes.
  ///
  /// [`ValueKey`] uniquely identifies one immutable payload, so a decision broadcast only
  /// needs the key; receivers resolve the bytes from local state.
  #[inline]
  pub const fn key_only(priority: u64, key: ValueKey) -> Self {
    Self {
      priority,
      key,
      payload: Vec::new(),
    }
  }

  /// Returns `true` when this proposal carries no payload bytes and is key-only.
  #[inline]
  #[must_use]
  pub fn is_key_only(&self) -> bool {
    self.payload.is_empty()
  }
}

impl PartialEq for Proposal {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for Proposal {}

impl PartialOrd for Proposal {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Proposal {
  fn cmp(&self, other: &Self) -> Ordering {
    (self.priority, self.key).cmp(&(other.priority, other.key))
  }
}

/// Reference-counted immutable payload buffer shared across internal consensus structures.
pub type SharedBytes = Rc<[u8]>;

/// Compact metadata identifying a decided value when its payload is already present locally.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DecidedKey {
  /// Decided log slot.
  pub slot: Slot,
  /// Winning priority recorded at `slot`.
  pub priority: u64,
  /// Globally unique value identifier.
  pub key: ValueKey,
}

/// Zero-clone internal representation of [`Proposal`] sharing `payload` by reference count.
#[derive(Debug, Clone)]
pub struct SharedProposal {
  /// Priority assigned for the current step.
  pub priority: u64,
  /// Globally unique value identifier.
  pub key: ValueKey,
  payload: SharedBytes,
}

impl SharedProposal {
  /// Wraps an already reference-counted payload buffer.
  #[inline]
  pub fn new(priority: u64, key: ValueKey, payload: SharedBytes) -> Self {
    Self {
      priority,
      key,
      payload,
    }
  }

  /// Interns an owned [`Proposal`] into a [`SharedProposal`].
  #[inline]
  pub fn from_proposal(proposal: Proposal) -> Self {
    Self {
      priority: proposal.priority,
      key: proposal.key,
      payload: Rc::from(proposal.payload),
    }
  }

  /// Returns a borrowed slice view of the payload bytes.
  #[inline]
  pub fn payload(&self) -> &[u8] {
    &self.payload
  }

  /// Returns a reference to the shared payload handle.
  #[inline]
  pub fn shared_payload(&self) -> &SharedBytes {
    &self.payload
  }

  /// Clones the shared payload handle in `O(1)` without copying payload bytes.
  #[inline]
  pub fn clone_payload(&self) -> SharedBytes {
    Rc::clone(&self.payload)
  }

  /// Returns a copy with `priority` updated in `O(1)` without cloning payload bytes.
  #[inline]
  pub fn with_priority(&self, priority: u64) -> Self {
    Self {
      priority,
      key: self.key,
      payload: Rc::clone(&self.payload),
    }
  }

  /// Materializes an owned [`Proposal`] copy for wire or persistence boundaries.
  #[inline]
  pub fn to_proposal(&self) -> Proposal {
    Proposal {
      priority: self.priority,
      key: self.key,
      payload: self.payload.to_vec(),
    }
  }
}

impl PartialEq for SharedProposal {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for SharedProposal {}

impl PartialOrd for SharedProposal {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for SharedProposal {
  fn cmp(&self, other: &Self) -> Ordering {
    (self.priority, self.key).cmp(&(other.priority, other.key))
  }
}

/// Deterministic PRNG producing non-zero priorities strictly below [`LEADER_PRIORITY`].
#[derive(Debug, Clone)]
pub struct PriorityRng {
  state: u64,
}

impl PriorityRng {
  /// Creates a deterministic generator seeded from `node_id`.
  pub const fn new(node_id: NodeId) -> Self {
    let seed = node_id.0.wrapping_mul(SPLITMIX_GAMMA) ^ SPLITMIX_MIX1;
    Self { state: seed }
  }

  /// Draws a priority strictly inside `[1, LEADER_PRIORITY - 1]`.
  #[inline]
  pub fn next_priority(&mut self) -> u64 {
    let z = splitmix64(self.state);
    self.state = self.state.wrapping_add(SPLITMIX_GAMMA);
    (z % (LEADER_PRIORITY - 1)) + 1
  }

  /// Returns the current seed and advances the RNG state by `count` draws in `O(1)`.
  #[inline]
  pub(crate) fn next_seed_and_advance(&mut self, count: usize) -> u64 {
    let seed = self.state;
    self.state = self
      .state
      .wrapping_add((count as u64).wrapping_mul(SPLITMIX_GAMMA));
    seed
  }

  /// Computes the `idx`-th priority derived from `seed` without allocating a per-peer table.
  #[inline]
  pub(crate) fn priority_at(seed: u64, idx: usize) -> u64 {
    let z = splitmix64(seed.wrapping_add((idx as u64).wrapping_mul(SPLITMIX_GAMMA)));
    (z % (LEADER_PRIORITY - 1)) + 1
  }

  /// Mixes persisted sequence and clock entropy after crash recovery so restarted followers
  /// do not replay the exact initial priority sequence.
  #[inline]
  pub(crate) fn mix_seed(&mut self, next_seq: u64, tick_now: u64) {
    self.state ^= next_seq.wrapping_mul(SPLITMIX_GAMMA) ^ tick_now.wrapping_mul(SPLITMIX_MIX1);
    self.next_priority();
  }
}
