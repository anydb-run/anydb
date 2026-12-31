//! Generation-tagged dense slot table shared by the readiness backends.
//!
//! A backend that keeps one entry per socket or descriptor needs three things:
//! an index small enough for a kernel user value, a generation that rejects a
//! stale event after the index was recycled, and an O(1) resolution from the
//! key back to the entry. [`GenSlab`] holds the entries densely and threads
//! released indices through the vacant entries themselves; a generation wraps
//! back to one at [`GEN_MAX`] so an index stays reusable forever.

use alloc::vec::Vec;
use core::mem::ManuallyDrop;

use crate::{
  key,
  ready_key::{GEN_MAX, ReadyKey},
};

/// High bit of the state word, set while the entry is vacant.
///
/// A valid generation never reaches this bit: [`GEN_MAX`] is one below it, so
/// an occupied entry carries bit 31 clear (`state == gen`), enabling a single
/// `(state ^ key.r#gen) | (state & VACANT_BIT) == 0` guard on hot lookups.
const VACANT_BIT: u32 = 1 << 31;

/// Link of the last vacant entry, and an empty free-list head.
///
/// A real index only reaches `u32::MAX` once the table holds 2^32 entries, so
/// the sentinel stays outside the practical slot range.
const FREE_NONE: u32 = u32::MAX;

/// One slot payload: a live value or the link to the next vacant slot.
///
/// The union shares the value storage with the free-list link, so a live entry
/// costs exactly one generation word beside its value. The live marker lives in
/// [`GenEntry::state`], never in the union, so no runtime tag is stored twice.
union SlotVal<T> {
  /// Value of a live entry.
  payload: ManuallyDrop<T>,
  /// Index of the next vacant slot, or `FREE_NONE`.
  next_free: u32,
}

/// One dense slot: its value while live and the generation guarding its index.
struct GenEntry<T> {
  /// Live generation when [`VACANT_BIT`] is clear, or the next generation with
  /// [`VACANT_BIT`] set while vacant.
  state: u32,
  /// Live value, or the free-list link while vacant.
  val: SlotVal<T>,
}

impl<T> GenEntry<T> {
  /// Generation of this entry, live or awaiting its next handout.
  #[inline]
  fn r#gen(&self) -> u32 {
    self.state & !VACANT_BIT
  }

  /// Whether this entry holds a live value.
  #[inline]
  fn is_occupied(&self) -> bool {
    self.state & VACANT_BIT == 0
  }

  /// Whether this slot is live and matches `key`'s generation.
  ///
  /// A live entry stores `state == key.r#gen` with `VACANT_BIT` clear, so a
  /// key carrying `VACANT_BIT` cannot alias a vacant slot and this check stays
  /// two independent compares.
  #[inline]
  fn matches_key(&self, key: ReadyKey) -> bool {
    key.r#gen & VACANT_BIT == 0 && self.state == key.r#gen
  }

  /// Generation this slot must carry when the table is cleared and the index is
  /// appended again.
  ///
  /// A live slot steps one generation past its key; a vacant slot already holds
  /// the advanced generation its release produced.
  #[inline]
  fn rebuild_gen(&self, max: u32) -> u32 {
    if self.is_occupied() {
      key::next_gen(self.r#gen(), max)
    } else {
      self.r#gen()
    }
  }
}

impl<T> Drop for GenEntry<T> {
  fn drop(&mut self) {
    if !self.is_occupied() {
      return;
    }
    // SAFETY: the occupied bit marks a live value, and this is the only drop
    // for an entry that leaves the table without an explicit `take`.
    unsafe { ManuallyDrop::drop(&mut self.val.payload) };
  }
}

/// Dense slot table that hands out generation-guarded [`ReadyKey`] handles.
///
/// The table appends slots in index order, so an index stays proportional to the
/// high-water entry count and the entries stay cache dense. A freed index returns
/// to the front of the free list with an advanced generation, which keeps lookup
/// O(1) and makes every older key miss. A release at [`GEN_MAX`] wraps the
/// generation to one, so the index stays reusable.
pub struct GenSlab<T> {
  /// Dense entries in index order.
  entry_li: Vec<GenEntry<T>>,
  /// Next generation each index takes after a reset or drain released the
  /// entries, indexed by slot.
  ///
  /// The record grows only when a clear meets more slots than it already
  /// covers, so a warm table reuses its buffer instead of rebuilding it. A
  /// clear overwrites the prefix it holds entries for and leaves the tail of
  /// indices nobody re-appended yet untouched.
  regen_li: Vec<u32>,
  /// Most recently released index, or `FREE_NONE`.
  free_head: u32,
  /// Generation every newly appended entry starts from.
  r#gen: u32,
  /// Generation at which a release wraps back to one.
  gen_max: u32,
  /// Entries currently bound to a value.
  live_cnt: usize,
}

impl<T> GenSlab<T> {
  /// Creates an empty table whose first handout carries generation one.
  #[inline]
  pub const fn new() -> Self {
    Self::with_gen(1)
  }

  /// Creates an empty table whose newly appended entries carry `gen`.
  ///
  /// # Panics
  /// Panics when `gen` is zero or exceeds [`GEN_MAX`]: zero is reserved for
  /// "no key", and the state word reserves its top bit for the vacant marker
  /// (`VACANT_BIT`, set when free and clear when live).
  #[inline]
  pub const fn with_gen(r#gen: u32) -> Self {
    Self::with_gen_max(r#gen, GEN_MAX)
  }

  /// Creates an empty table whose generations wrap at `gen_max`.
  ///
  /// A caller that packs keys into a reserved completion-tag range picks a cap
  /// below [`GEN_MAX`] so no released generation ever leaves that range.
  ///
  /// # Panics
  /// Panics when `gen_max` is zero or exceeds [`GEN_MAX`], or when `r#gen` is
  /// zero or above `gen_max`: zero is reserved for "no key", and the state word
  /// keeps its top bit for the vacant marker. A `const` caller therefore fails
  /// at compile time instead of running with an unintended generation domain.
  #[inline]
  pub const fn with_gen_max(r#gen: u32, gen_max: u32) -> Self {
    assert!(
      gen_max >= 1 && gen_max <= GEN_MAX,
      "generation cap outside 1..=GEN_MAX"
    );
    assert!(
      r#gen >= 1 && r#gen <= gen_max,
      "generation floor outside 1..=gen_max"
    );
    Self {
      entry_li: Vec::new(),
      regen_li: Vec::new(),
      free_head: FREE_NONE,
      r#gen,
      gen_max,
      live_cnt: 0,
    }
  }

  /// Binds `val` to a free slot and returns its generation-guarded key.
  ///
  /// # Panics
  /// Panics when the table already holds `u32::MAX` slots, because
  /// `FREE_NONE` reserves that index for an empty free list.
  #[inline]
  pub fn insert(&mut self, val: T) -> ReadyKey {
    let head = self.free_head;
    let (idx, r#gen) = if head == FREE_NONE {
      assert!(
        self.entry_li.len() < FREE_NONE as usize,
        "slot index overflows u32"
      );
      let idx = self.entry_li.len() as u32;
      // An index released by a reset or drain keeps its own next generation,
      // so rebuilding it cannot reissue a key that was live before the clear.
      let r#gen = match self.regen_li.get(idx as usize) {
        Some(&r#gen) => r#gen,
        None => self.r#gen,
      };
      if idx as usize + 1 == self.regen_li.len() {
        // The last recorded index is rebuilt, so later appends use the floor.
        // Only the length resets: a later clear refills the same buffer.
        self.regen_li.clear();
      }
      self.entry_li.push(GenEntry {
        state: r#gen,
        val: SlotVal {
          payload: ManuallyDrop::new(val),
        },
      });
      (idx, r#gen)
    } else {
      // SAFETY: `free_head` is only ever populated from indices pushed into `entry_li`.
      let entry = unsafe { self.entry_li.get_unchecked_mut(head as usize) };
      debug_assert!(!entry.is_occupied(), "a free slot holds no value");
      let r#gen = entry.r#gen();
      // SAFETY: a vacant entry holds the free-list link, never a live value.
      let next = unsafe { entry.val.next_free };
      self.free_head = next;
      entry.state = r#gen;
      entry.val = SlotVal {
        payload: ManuallyDrop::new(val),
      };
      (head, r#gen)
    };
    self.live_cnt += 1;
    ReadyKey::new(idx, r#gen)
  }

  /// Resolves `key` to the live entry it names.
  ///
  /// Returns `None` for a key of another generation and an index outside the
  /// table.
  #[inline]
  pub fn get(&self, key: ReadyKey) -> Option<&T> {
    let entry = self.entry_li.get(key.idx as usize)?;
    if !entry.matches_key(key) {
      return None;
    }
    // SAFETY: the guard proved `entry` holds a live value.
    Some(unsafe { &entry.val.payload })
  }

  /// Resolves `key` to the mutable live entry it names.
  #[inline]
  pub fn get_mut(&mut self, key: ReadyKey) -> Option<&mut T> {
    let entry = self.entry_li.get_mut(key.idx as usize)?;
    if !entry.matches_key(key) {
      return None;
    }
    // SAFETY: the guard proved `entry` holds a live value, and
    // `&mut self` excludes every other borrow.
    Some(unsafe { &mut entry.val.payload })
  }

  /// Releases the entry named by `key` and returns its value.
  ///
  /// A stale or foreign key yields `None` and changes nothing. A release at
  /// [`GEN_MAX`] wraps the generation to one, so the index stays reusable.
  #[inline]
  pub fn remove(&mut self, key: ReadyKey) -> Option<T> {
    let head = self.free_head;
    let entry = self.entry_li.get_mut(key.idx as usize)?;
    if !entry.matches_key(key) {
      return None;
    }
    self.live_cnt -= 1;
    // SAFETY: the state guard proved `entry` holds a live value, and the
    // entry is vacated below, so the value is taken exactly once.
    let val = unsafe { ManuallyDrop::take(&mut entry.val.payload) };
    entry.state = key::next_gen(key.r#gen, self.gen_max) | VACANT_BIT;
    entry.val.next_free = head;
    self.free_head = key.idx;
    Some(val)
  }

  /// Whether `key` names a live entry.
  #[inline]
  pub fn contains(&self, key: ReadyKey) -> bool {
    self.get(key).is_some()
  }

  /// Iterates the live entries together with the keys that name them.
  ///
  /// The order is the dense slot order, so a driver can walk its registrations
  /// without materializing a key list.
  #[inline]
  pub fn iter(&self) -> impl Iterator<Item = (ReadyKey, &T)> {
    self
      .entry_li
      .iter()
      .enumerate()
      .filter(|(_, entry)| entry.is_occupied())
      .map(|(idx, entry)| {
        (
          // `insert` panics past `u32::MAX` slots, so `idx` always fits
          // `u32`.
          ReadyKey::new(idx as u32, entry.r#gen()),
          // SAFETY: the occupied bit marks a live value.
          unsafe { &*entry.val.payload },
        )
      })
  }

  /// Mutable sibling of [`Self::iter`].
  #[inline]
  pub fn iter_mut(&mut self) -> impl Iterator<Item = (ReadyKey, &mut T)> {
    self
      .entry_li
      .iter_mut()
      .enumerate()
      .filter(|(_, entry)| entry.is_occupied())
      .map(|(idx, entry)| {
        let r#gen = entry.r#gen();
        (
          // `insert` panics past `u32::MAX` slots, so `idx` always fits
          // `u32`.
          ReadyKey::new(idx as u32, r#gen),
          // SAFETY: the occupied bit marks a live value, and `iter_mut`
          // borrows the whole table exclusively.
          unsafe { &mut *entry.val.payload },
        )
      })
  }

  /// Releases every live entry and returns it together with its key.
  ///
  /// The table is empty once the iterator is created, so a later insert reuses
  /// each index at its own fresh generation; every key held before the call is
  /// stale. Like [`Self::reset`], a compact per-index record survives until each
  /// index is appended again.
  #[inline]
  pub fn drain(&mut self) -> impl Iterator<Item = (ReadyKey, T)> + '_ {
    // A drained entry still carries its old generation, so an append would
    // otherwise reissue it; record a new generation per index first, exactly
    // like `reset`.
    self.rebuild_regen();
    self.r#gen = self.gen_floor();
    self.free_head = FREE_NONE;
    self.live_cnt = 0;
    self
      .entry_li
      .drain(..)
      .enumerate()
      .filter_map(|(idx, mut entry)| {
        entry.is_occupied().then(|| {
          let key = ReadyKey::new(idx as u32, entry.r#gen());
          // Vacate before the value leaves, so dropping the entry after the
          // take cannot drop the same payload a second time.
          entry.state |= VACANT_BIT;
          // SAFETY: the occupied bit marked a live value immediately before it
          // was cleared, and draining removed the entry from the table.
          (key, unsafe { ManuallyDrop::take(&mut entry.val.payload) })
        })
      })
  }

  /// Entries currently bound to a value.
  #[inline]
  pub fn len(&self) -> usize {
    self.live_cnt
  }

  /// Whether the table holds no live entry.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.live_cnt == 0
  }

  /// Number of slots allocated so far, live or free.
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.entry_li.len()
  }

  /// Releases every entry, invalidating every key.
  ///
  /// The next generation of every index advances past the generation it held
  /// before the call, so a rebuilt slot never reissues a key that was live
  /// before the reset, while the array itself is released. Appends past the
  /// recorded indices start on the shared floor. A key can only alias a
  /// rebuilt slot after a full generation cycle.
  ///
  /// The per-index record costs four bytes per cleared slot and survives until
  /// that index is appended again, so `reset` releases the value array but not
  /// this record. Keeping it is the minimum needed to advance each index on its
  /// own ring: with a small `gen_max` the slots already span the whole ring, so
  /// any single shared floor reissues some index's old key. A cap of one cannot
  /// advance at all, so a rebuilt index necessarily reissues its old key there.
  pub fn reset(&mut self) {
    self.rebuild_regen();
    let floor = self.gen_floor();
    self.drop_live();
    self.entry_li.clear();
    self.entry_li.shrink_to_fit();
    self.free_head = FREE_NONE;
    self.live_cnt = 0;
    // Advance the floor only after the values are gone, so a caught destructor
    // panic leaves the generation consistent with the surviving entries.
    self.r#gen = floor;
  }

  /// Rewrites the prefix of the generation record for every slot the table
  /// currently holds, extending the record only when it covers fewer slots.
  ///
  /// A live slot steps one generation, while a vacant slot already carries the
  /// generation its release advanced to, so both leave the index on a new
  /// generation. The record itself keeps its allocation: the loop overwrites in
  /// place, indices past the current slot count keep the generation nobody
  /// re-appended yet, and an empty table costs no write and no allocation.
  fn rebuild_regen(&mut self) {
    let slot_cnt = self.entry_li.len();
    self
      .regen_li
      .reserve(slot_cnt.saturating_sub(self.regen_li.len()));
    for (idx, entry) in self.entry_li.iter().enumerate() {
      let r#gen = entry.rebuild_gen(self.gen_max);
      match self.regen_li.get_mut(idx) {
        Some(record) => *record = r#gen,
        None => self.regen_li.push(r#gen),
      }
    }
  }

  /// Key of the first live entry at or after slot `start`, if any.
  ///
  /// The scan is linear from `start`, so a caller that walks its slots in order
  /// can carry the returned index forward and visit every slot at most once.
  #[inline]
  pub fn first_live_from(&self, start: usize) -> Option<ReadyKey> {
    for (off, entry) in self.entry_li.iter().enumerate().skip(start) {
      if entry.is_occupied() {
        // `enumerate` keeps the absolute index through `skip`, and `insert`
        // panics past `u32::MAX` slots, so the index always fits `u32`.
        return Some(ReadyKey::new(off as u32, entry.r#gen()));
      }
    }
    None
  }

  /// Generation floor for an append after every entry is gone.
  ///
  /// Folds every entry generation into the floor by ring distance, so a partial
  /// wrap is followed forward instead of a plain `max` that stays behind, then
  /// steps one past the newest generation so no old key can be reissued.
  fn gen_floor(&self) -> u32 {
    let floor = key::fold_floor(
      self.r#gen,
      self.entry_li.iter().map(|e| e.r#gen()),
      self.gen_max,
    );
    if !self.entry_li.is_empty() {
      key::next_gen(floor, self.gen_max)
    } else {
      floor
    }
  }

  /// Drops every live value, leaving each entry vacant at its generation.
  fn drop_live(&mut self) {
    for entry in &mut self.entry_li {
      if entry.is_occupied() {
        // Advance the generation and set vacant before the destructor runs. A
        // caught panic discards the pending clear record, so every exited slot
        // must already carry its next generation or a later rebuild would
        // reissue the key that slot held before this call.
        entry.state = key::next_gen(entry.r#gen(), self.gen_max) | VACANT_BIT;
        // Count the entry out before its destructor runs: a caught panic must
        // leave `len` describing only the entries that still hold a value.
        self.live_cnt -= 1;
        // SAFETY: the entry was live before setting `VACANT_BIT`.
        unsafe { ManuallyDrop::drop(&mut entry.val.payload) };
      }
    }
  }
}

impl<T> Drop for GenSlab<T> {
  fn drop(&mut self) {
    // `SlotVal::val` is a `ManuallyDrop`, so the vector alone would leak every
    // live value.
    self.drop_live();
  }
}

impl<T> Default for GenSlab<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
