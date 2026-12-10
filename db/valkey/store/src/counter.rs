//! Adaptive inline-or-sharded cardinality counters.
//!
//! A cold container keeps its exact length inline in `ValkeyMeta::exact_len`,
//! so a normal write costs one metadata mutation and stays well inside the
//! 64-mutation one-phase-commit budget. Only a concurrent-writer conflict or a
//! cardinality above [`ADAPTIVE_COUNTER_SPLIT_THRESHOLD`] promotes the counter
//! to 64 independent shard rows; every later increment then touches exactly one
//! shard.

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::MutationEntry;
use ihash::hash64;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::I64,
};

use crate::{
  Error, Result, ValkeyMeta,
  key::{COUNTER_SHARD_CNT, counter_shard_key, counter_slot_key},
};

/// Number of counter shards after promotion.
pub const ADAPTIVE_COUNTER_SHARD_CNT: u8 = COUNTER_SHARD_CNT;
/// Cardinality above which a cold counter promotes to sharded storage.
pub const ADAPTIVE_COUNTER_SPLIT_THRESHOLD: i64 = 1 << 20;
/// Largest mutation count a one-phase commit accepts.
pub const ONE_PC_MAX_MUTATION_CNT: usize = 64;

/// Fixed one-byte payload selecting a counter shard.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub struct CounterShardKey {
  /// Shard slot.
  pub slot: u8,
}

/// Fixed big-endian increment stored in one shard row.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub struct CounterDelta {
  /// Increment applied to the shard.
  pub delta: I64,
}

impl CounterDelta {
  /// Encodes one signed increment.
  #[inline]
  #[must_use]
  pub fn encode(delta: i64) -> [u8; 8] {
    let raw = Self {
      delta: I64::new(delta),
    };
    let mut out = [0_u8; 8];
    out.copy_from_slice(raw.as_bytes());
    out
  }
}

/// Mutation plan produced by one counter update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CounterPlan {
  /// The inline length is updated in the metadata row.
  Inline {
    /// Next exact length.
    len: i64,
  },
  /// One shard row receives the increment.
  Shard {
    /// Target shard.
    slot: u8,
    /// Signed increment.
    delta: i64,
  },
  /// The inline total seeds shard zero before the target shard is touched.
  Promote {
    /// Inline total observed before promotion.
    base: i64,
    /// Target shard of this increment.
    slot: u8,
    /// Signed increment.
    delta: i64,
  },
}

impl CounterPlan {
  /// Number of mutations the plan itself contributes.
  #[inline]
  #[must_use]
  pub const fn mutation_cnt(self) -> usize {
    match self {
      Self::Inline { .. } | Self::Shard { .. } => 1,
      Self::Promote { .. } => 2,
    }
  }
}

/// Cardinality state of one container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdaptiveCounter {
  len: i64,
  sharded: bool,
}

impl AdaptiveCounter {
  /// Builds a cold inline counter.
  #[inline]
  #[must_use]
  pub const fn cold(len: i64) -> Self {
    Self {
      len,
      sharded: false,
    }
  }

  /// Recovers the counter state carried by one metadata row.
  #[inline]
  #[must_use]
  pub const fn from_meta(meta: &ValkeyMeta) -> Self {
    if meta.len_mode == 0 {
      Self::cold(meta.exact_len)
    } else {
      Self {
        len: -1,
        sharded: true,
      }
    }
  }

  /// Shard selected by one member or field key.
  #[inline]
  #[must_use]
  pub fn shard_of(key: &[u8]) -> u8 {
    (hash64(key) % u64::from(ADAPTIVE_COUNTER_SHARD_CNT)) as u8
  }

  /// Exact length while the counter is still inline.
  #[inline]
  #[must_use]
  pub const fn len(self) -> i64 {
    self.len
  }

  /// Whether the inline counter observed no element.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.len == 0
  }

  /// Whether this counter already promoted to shards.
  #[inline]
  #[must_use]
  pub const fn sharded(self) -> bool {
    self.sharded
  }

  /// Applies one cardinality delta and returns the mutation plan.
  ///
  /// A result above the split threshold promotes the counter lazily; the
  /// previous inline total seeds shard zero so no count is lost.
  pub fn apply(&mut self, key: &[u8], delta: i64) -> Result<CounterPlan> {
    let slot = Self::shard_of(key);
    if self.sharded {
      return Ok(CounterPlan::Shard { slot, delta });
    }
    let next = self.len.checked_add(delta).ok_or(Error::Overflow)?;
    if next < 0 {
      return Err(Error::Overflow);
    }
    if next > ADAPTIVE_COUNTER_SPLIT_THRESHOLD {
      let base = self.len;
      self.len = -1;
      self.sharded = true;
      return Ok(CounterPlan::Promote { base, slot, delta });
    }
    self.len = next;
    Ok(CounterPlan::Inline { len: next })
  }

  /// Promotes on a detected concurrent-writer conflict.
  ///
  /// Returns whether the state changed. A cold counter keeps its total as the
  /// seed of shard zero, so the promotion is lossless.
  pub fn promote_on_conflict(&mut self) -> bool {
    if self.sharded {
      return false;
    }
    self.sharded = true;
    self.len = -1;
    true
  }

  /// Appends the shard mutations of one plan.
  ///
  /// `scope` is `(tenant, database, version)` of the container that owns the
  /// counter.
  pub fn push_mutations(
    &self,
    scope: (TenantId, DatabaseId, u64),
    key: &[u8],
    plan: CounterPlan,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let (tenant_id, db_id, version) = scope;
    match plan {
      CounterPlan::Inline { .. } => {}
      CounterPlan::Shard { slot, delta } => {
        push_shard(tenant_id, db_id, version, slot, delta, mutation_li);
      }
      CounterPlan::Promote { base, slot, delta } => {
        if base != 0 {
          let seed = counter_shard_key(tenant_id, db_id, version, key);
          mutation_li.push(MutationEntry::put(&seed, &CounterDelta::encode(base)));
        }
        if slot != 0 {
          push_shard(tenant_id, db_id, version, slot, delta, mutation_li);
        }
      }
    }
  }
}

fn push_shard(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  slot: u8,
  delta: i64,
  mutation_li: &mut Vec<MutationEntry>,
) {
  if delta == 0 {
    return;
  }
  let key = counter_slot_key(tenant_id, db_id, version, slot);
  mutation_li.push(MutationEntry::put(&key, &CounterDelta::encode(delta)));
}
