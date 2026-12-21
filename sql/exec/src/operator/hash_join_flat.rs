/// Empty sentinel of a flat hash table slot and of an intrusive row chain.
const FLAT_EMPTY: u32 = u32::MAX;

/// Compact 8-byte open-addressing slot embedding the 32-bit hash tag inline.
#[derive(Clone, Copy)]
struct FlatSlot {
  tag: u32,
  head: u32,
}

const EMPTY_SLOT: FlatSlot = FlatSlot {
  tag: 0,
  head: FLAT_EMPTY,
};

/// Open-addressing build table with inline hash tags and intrusive row chains.
///
/// Each 8-byte slot keeps the 32-bit hash tag next to the chain head so most
/// probe collisions reject in a single cache-line read. Duplicate hashes use
/// head insertion, removing the `tail_li` array completely. Growth counts
/// occupied slots (50% max load factor) rather than total rows, so heavily
/// duplicated keys never expand the slot array past their distinct-key count.
#[doc(hidden)]
pub struct FlatHashTable {
  slot_li: Vec<FlatSlot>,
  next_li: Vec<u32>,
  slot_cnt: usize,
  mask: usize,
}

impl Default for FlatHashTable {
  fn default() -> Self {
    Self::new(0)
  }
}

impl FlatHashTable {
  const INIT_CAP: usize = 64;

  #[doc(hidden)]
  pub fn new(row_hint: usize) -> Self {
    let cap = row_hint
      .saturating_mul(2)
      .next_power_of_two()
      .max(Self::INIT_CAP);
    Self {
      slot_li: vec![EMPTY_SLOT; cap],
      next_li: Vec::with_capacity(row_hint),
      slot_cnt: 0,
      mask: cap - 1,
    }
  }

  fn clear(&mut self) {
    self.slot_li.fill(EMPTY_SLOT);
    self.next_li.clear();
    self.slot_cnt = 0;
  }

  /// Releases every slot and chain allocation before switching to Grace.
  #[doc(hidden)]
  pub fn release(&mut self) {
    self.slot_li = Vec::new();
    self.next_li = Vec::new();
    self.slot_cnt = 0;
    self.mask = 0;
  }

  /// Appends one batch of build rows, linking every non-null hash via head insertion.
  #[doc(hidden)]
  pub fn push_many(&mut self, hash_li: &[Option<u64>]) {
    if self.slot_li.is_empty() {
      *self = Self::new(hash_li.len());
    }
    self.next_li.reserve(hash_li.len());
    for hash in hash_li {
      let Some(hash) = *hash else {
        self.next_li.push(FLAT_EMPTY);
        continue;
      };
      let tag = hash as u32;
      let mut slot = (tag as usize) & self.mask;
      loop {
        let entry = self.slot_li[slot];
        if entry.head == FLAT_EMPTY {
          if self.slot_cnt.saturating_add(1).saturating_mul(2) > self.slot_li.len() {
            self.grow();
            slot = (tag as usize) & self.mask;
            continue;
          }
          let row = u32::try_from(self.next_li.len()).unwrap_or(FLAT_EMPTY - 1);
          self.next_li.push(FLAT_EMPTY);
          self.slot_li[slot] = FlatSlot { tag, head: row };
          self.slot_cnt = self.slot_cnt.saturating_add(1);
          break;
        }
        if entry.tag == tag {
          let row = u32::try_from(self.next_li.len()).unwrap_or(FLAT_EMPTY - 1);
          self.next_li.push(entry.head);
          self.slot_li[slot].head = row;
          break;
        }
        slot = (slot + 1) & self.mask;
      }
    }
  }

  /// Returns the first build row of one hash chain in a single slot read.
  #[inline]
  fn lookup(&self, hash: u64) -> Option<u32> {
    if self.slot_li.is_empty() {
      return None;
    }
    let tag = hash as u32;
    let mut slot = (tag as usize) & self.mask;
    loop {
      let entry = self.slot_li[slot];
      if entry.head == FLAT_EMPTY {
        return None;
      }
      if entry.tag == tag {
        return Some(entry.head);
      }
      slot = (slot + 1) & self.mask;
    }
  }

  #[inline]
  fn next(&self, row: u32) -> u32 {
    self
      .next_li
      .get(row as usize)
      .copied()
      .unwrap_or(FLAT_EMPTY)
  }

  /// Retained bytes of the inline slot array and chain links.
  #[doc(hidden)]
  pub fn byte(&self) -> usize {
    self
      .slot_li
      .capacity()
      .saturating_mul(size_of::<FlatSlot>())
      .saturating_add(self.next_li.capacity().saturating_mul(size_of::<u32>()))
  }

  /// Worst-case retained bytes after pushing `add_rows` more build rows,
  /// including the transient old and new slot arrays during the last grow.
  #[doc(hidden)]
  pub fn peak_after_push_byte(&self, add_rows: usize) -> usize {
    let final_slots = self.slot_cnt.saturating_add(add_rows);
    let old_cap = self.slot_li.len();
    let mut cap = old_cap.max(Self::INIT_CAP);
    while cap < final_slots.saturating_mul(2) {
      let next = cap.saturating_mul(2);
      if next <= cap {
        break;
      }
      cap = next;
    }
    let slot_peak = if cap > old_cap {
      let previous = if old_cap == 0 {
        if cap > Self::INIT_CAP { cap / 2 } else { 0 }
      } else {
        cap / 2
      };
      previous
        .saturating_add(cap)
        .saturating_mul(size_of::<FlatSlot>())
    } else {
      cap.saturating_mul(size_of::<FlatSlot>())
    };
    let next_cap = grown_vec_cap(self.next_li.capacity(), self.next_li.len(), add_rows);
    slot_peak.saturating_add(next_cap.saturating_mul(size_of::<u32>()))
  }

  /// Peak bytes of a freshly cleared table holding `row_cnt` build rows.
  fn estimate_peak_byte(row_cnt: usize) -> usize {
    let mut cap = Self::INIT_CAP;
    while cap < row_cnt.saturating_mul(2) {
      let next = cap.saturating_mul(2);
      if next <= cap {
        break;
      }
      cap = next;
    }
    let slot_peak = if cap > Self::INIT_CAP {
      (cap / 2)
        .saturating_add(cap)
        .saturating_mul(size_of::<FlatSlot>())
    } else {
      cap.saturating_mul(size_of::<FlatSlot>())
    };
    let chain_cap = grown_vec_cap(0, 0, row_cnt).max(row_cnt.saturating_mul(2));
    slot_peak.saturating_add(chain_cap.saturating_mul(size_of::<u32>()))
  }

  /// Rehashes occupied slot chains after crossing the 50% load factor.
  fn grow(&mut self) {
    let cap = self.slot_li.len().saturating_mul(2);
    let old_slot_li = take(&mut self.slot_li);
    self.slot_li = vec![EMPTY_SLOT; cap];
    self.mask = cap - 1;
    self.slot_cnt = 0;
    for entry in old_slot_li {
      if entry.head == FLAT_EMPTY {
        continue;
      }
      let mut slot = (entry.tag as usize) & self.mask;
      while self.slot_li[slot].head != FLAT_EMPTY {
        slot = (slot + 1) & self.mask;
      }
      self.slot_li[slot] = entry;
      self.slot_cnt = self.slot_cnt.saturating_add(1);
    }
  }
}

/// Conservative next `Vec` capacity when `add` elements are reserved.
fn grown_vec_cap(cap: usize, len: usize, add: usize) -> usize {
  let need = len.saturating_add(add);
  if need <= cap {
    cap
  } else {
    need.max(cap.saturating_mul(2))
  }
}
