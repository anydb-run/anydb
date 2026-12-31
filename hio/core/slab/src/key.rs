//! Shared key type and pack core of every generation-guarded table.
//!
//! [`GenKey`] carries a slot index and its generation, and every key family
//! (`SlotKey`, `ReadyKey`, `SlabKey`) is a public alias of it, so they share
//! one wire layout: the low half of a `u64` carries the slot index, the high
//! half the generation. All generation caps also live here so two families
//! cannot pick the same name for different values.

use hio_trait::assert_size;

/// Generation-guarded key that names one slot and the value it held.
///
/// The index names the slot and the generation proves the key still owns the
/// value bound when it was produced. A release advances the generation, so an
/// older key resolves to `None` even after the slot is reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GenKey {
  /// Index of the slot inside its table.
  pub idx: u32,
  /// Generation that guards against a recycled index.
  ///
  /// `gen` is a keyword in edition 2024, so the field keeps the name through
  /// raw-identifier syntax.
  pub r#gen: u32,
}

impl GenKey {
  /// Packs an index and a generation.
  #[inline]
  pub const fn new(idx: u32, r#gen: u32) -> Self {
    Self { idx, r#gen }
  }

  /// Packs the key into one raw word.
  #[inline]
  pub const fn encode(self) -> u64 {
    pack(self.idx, self.r#gen)
  }

  /// Unpacks a key written by [`GenKey::encode`].
  #[inline]
  pub const fn decode(raw: u64) -> Self {
    let (idx, r#gen) = unpack(raw);
    Self { idx, r#gen }
  }
}

assert_size!(GenKey, 8);

/// Largest generation a readiness key ever carries.
///
/// Backends reserve the top bit of their generation word for an idle flag, so a
/// release at this maximum wraps the generation back to one and the generation
/// never exceeds it.
pub const READY_GEN_MAX: u32 = (1 << 31) - 1;

/// Largest generation an in-flight slot key ever carries.
///
/// A driver packs the key into a kernel completion tag as `gen << 32 | idx` and
/// reserves the tag ranges at and above bit 62 for its internal entries, so a
/// generation of `1 << 30` would place a packed key inside the first reserved
/// range. A release at this maximum wraps the slot back to generation one.
pub const IN_FLIGHT_GEN_MAX: u32 = (1 << 30) - 1;

/// Largest generation a paged slot key ever carries before wrapping to one.
pub const PAGED_GEN_MAX: u32 = u32::MAX;

/// Packs an index and a generation into one raw word.
#[inline]
pub(crate) const fn pack(idx: u32, r#gen: u32) -> u64 {
  ((r#gen as u64) << u32::BITS) | (idx as u64)
}

/// Splits a raw word written by [`pack`] back into index and generation.
#[inline]
pub(crate) const fn unpack(raw: u64) -> (u32, u32) {
  (raw as u32, (raw >> u32::BITS) as u32)
}

/// Advances a generation, wrapping back to one after `max`.
///
/// Zero stays reserved for "no key", so the cycle runs `1..=max`. Wrapping
/// keeps every family of generation-guarded slots reusable forever: a slot at
/// the cap returns to the start instead of retiring.
#[inline]
pub(crate) const fn next_gen(r#gen: u32, max: u32) -> u32 {
  if r#gen >= max { 1 } else { r#gen + 1 }
}

/// Advances a generation floor on the `1..=max` ring by the forward half-ring
/// distance.
///
/// `r#gen` replaces `floor` only when it lies strictly ahead of it by at most
/// half the ring; a generation behind the floor, or one so far ahead that it
/// likely wrapped, leaves the floor unchanged. Folding slot generations this way
/// never saturates and never steps backwards across the cap, so a floor of
/// `max - 2` still advances past a slot that wrapped to `2`.
///
/// Both `floor` and `r#gen` must lie in `1..=max`; zero is reserved for "no
/// key".
#[inline]
pub(crate) const fn advance_floor(floor: u32, r#gen: u32, max: u32) -> u32 {
  debug_assert!(floor >= 1 && floor <= max, "floor outside the ring");
  debug_assert!(r#gen >= 1 && r#gen <= max, "generation outside the ring");
  let dist = if r#gen >= floor {
    r#gen - floor
  } else {
    (max - floor) + r#gen
  };
  if dist > 0 && dist <= max / 2 {
    r#gen
  } else {
    floor
  }
}

/// Folds every generation in `gen_li` into `floor` by ring distance.
#[inline]
pub(crate) fn fold_floor(mut floor: u32, gen_li: impl IntoIterator<Item = u32>, max: u32) -> u32 {
  for r#gen in gen_li {
    floor = advance_floor(floor, r#gen, max);
  }
  floor
}
