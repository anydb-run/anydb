//! Slot, step, priority-ordered proposal types and deterministic RNG.

use core::cmp::Ordering;
use core::fmt::{Display, Formatter, Result as FmtResult};

use anydb_cluster_hash::NodeId;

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

/// Reserved priority for the preferred leader's round-1 fast path.
pub const LEADER_PRIORITY: u64 = u64::MAX;

/// Unique identity of one proposed value across the witness group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ValueKey {
  /// Replica that originated the proposal.
  pub origin: NodeId,
  /// Strictly increasing sequence number at `origin`.
  pub seq: u64,
}

/// Value paired with a consensus priority, totally ordered by `(priority, key)`.
///
/// Equality and ordering intentionally ignore `payload`: a [`ValueKey`]
/// identifies exactly one immutable payload cluster-wide.
#[derive(Debug, Clone)]
pub struct Proposal {
  /// Priority assigned for the current step.
  pub priority: u64,
  /// Globally unique value identifier.
  pub key: ValueKey,
  /// Opaque replicated command bytes.
  pub payload: Vec<u8>,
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

/// Deterministic PRNG producing non-zero priorities strictly below [`LEADER_PRIORITY`].
#[derive(Debug, Clone)]
pub struct PriorityRng {
  state: u64,
}

impl PriorityRng {
  /// Creates a deterministic generator seeded from `node_id`.
  pub const fn new(node_id: NodeId) -> Self {
    let seed = node_id.0.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xBF58_476D_1CE4_E5B9;
    Self { state: seed }
  }

  /// Draws a priority strictly inside `[1, LEADER_PRIORITY - 1]`.
  #[inline]
  pub fn next_priority(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    (z % (LEADER_PRIORITY - 1)) + 1
  }
}
