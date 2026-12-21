/// Empty sentinel of a flat hash table slot and of an intrusive row chain.
const FLAT_EMPTY: u32 = u32::MAX;

/// Open-addressing build table with an intrusive duplicate chain.
///
/// Each slot stores only the chain head and tail, and each build row keeps a
/// 32-bit hash prefix plus its next link. The hash prefix separates distinct
/// keys in a slot, while exact key equality still validates every candidate.
/// Growth counts occupied slots instead of rows, so a heavily duplicated key
/// never grows the slot matrix beyond its distinct-key count.
struct FlatHashTable {
  head_li: Vec<u32>,
  tail_li: Vec<u32>,
  next_li: Vec<u32>,
  row_hash_li: Vec<u32>,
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

  fn new(row_hint: usize) -> Self {
    let cap = row_hint
      .saturating_mul(2)
      .next_power_of_two()
      .max(Self::INIT_CAP);
    Self {
      head_li: vec![FLAT_EMPTY; cap],
      tail_li: vec![FLAT_EMPTY; cap],
      next_li: Vec::new(),
      row_hash_li: Vec::new(),
      slot_cnt: 0,
      mask: cap - 1,
    }
  }

  fn clear(&mut self) {
    self.head_li.fill(FLAT_EMPTY);
    self.tail_li.fill(FLAT_EMPTY);
    self.next_li.clear();
    self.row_hash_li.clear();
    self.slot_cnt = 0;
  }

  /// Releases every slot and chain allocation before switching to Grace.
  fn release(&mut self) {
    self.head_li = Vec::new();
    self.tail_li = Vec::new();
    self.next_li = Vec::new();
    self.row_hash_li = Vec::new();
    self.slot_cnt = 0;
    self.mask = 0;
  }

  /// Appends one batch of build rows, linking every non-null hash.
  fn push_many(&mut self, hash_li: &[Option<u64>]) {
    if self.head_li.is_empty() {
      *self = Self::new(0);
    }
    self.next_li.reserve(hash_li.len());
    self.row_hash_li.reserve(hash_li.len());
    for hash in hash_li {
      let Some(hash) = *hash else {
        self.next_li.push(FLAT_EMPTY);
        self.row_hash_li.push(0);
        continue;
      };
      let hash = hash as u32;
      let mut slot = (hash as usize) & self.mask;
      loop {
        let head = self.head_li[slot];
        if head == FLAT_EMPTY {
          if self.slot_cnt.saturating_add(1).saturating_mul(4)
            >= self.head_li.len().saturating_mul(3)
          {
            self.grow();
            slot = (hash as usize) & self.mask;
            continue;
          }
          let row = u32::try_from(self.next_li.len()).unwrap_or(FLAT_EMPTY - 1);
          self.next_li.push(FLAT_EMPTY);
          self.row_hash_li.push(hash);
          self.head_li[slot] = row;
          self.tail_li[slot] = row;
          self.slot_cnt = self.slot_cnt.saturating_add(1);
          break;
        }
        if self.row_hash_li.get(head as usize).copied() == Some(hash) {
          let row = u32::try_from(self.next_li.len()).unwrap_or(FLAT_EMPTY - 1);
          self.next_li.push(FLAT_EMPTY);
          self.row_hash_li.push(hash);
          if let Some(tail) = self.next_li.get_mut(self.tail_li[slot] as usize) {
            *tail = row;
          }
          self.tail_li[slot] = row;
          break;
        }
        slot = (slot + 1) & self.mask;
      }
    }
  }

  /// Returns the first build row of one hash chain.
  #[inline]
  fn lookup(&self, hash: u64) -> Option<u32> {
    if self.head_li.is_empty() {
      return None;
    }
    let hash = hash as u32;
    let mut slot = (hash as usize) & self.mask;
    loop {
      let head = self.head_li[slot];
      if head == FLAT_EMPTY {
        return None;
      }
      if self.row_hash_li.get(head as usize).copied() == Some(hash) {
        return Some(head);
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

  /// Retained bytes of the four table arrays.
  fn byte(&self) -> usize {
    self
      .head_li
      .capacity()
      .saturating_add(self.tail_li.capacity())
      .saturating_add(self.next_li.capacity())
      .saturating_add(self.row_hash_li.capacity())
      .saturating_mul(size_of::<u32>())
  }

  /// Worst-case retained bytes after pushing `add_rows` more build rows,
  /// including the transient old and new slot arrays during the last grow.
  fn peak_after_push_byte(&self, add_rows: usize) -> usize {
    let final_slots = self.slot_cnt.saturating_add(add_rows);
    let old_cap = self.head_li.len();
    let mut cap = old_cap.max(Self::INIT_CAP);
    while cap.saturating_mul(3) <= final_slots.saturating_mul(4) {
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
        .saturating_mul(2 * size_of::<u32>())
    } else {
      cap.saturating_mul(2 * size_of::<u32>())
    };
    let next_cap = grown_vec_cap(self.next_li.capacity(), self.next_li.len(), add_rows);
    let hash_cap = grown_vec_cap(
      self.row_hash_li.capacity(),
      self.row_hash_li.len(),
      add_rows,
    );
    slot_peak
      .saturating_add(next_cap.saturating_mul(size_of::<u32>()))
      .saturating_add(hash_cap.saturating_mul(size_of::<u32>()))
  }

  /// Peak bytes of a freshly cleared table holding `row_cnt` build rows.
  fn estimate_peak_byte(row_cnt: usize) -> usize {
    let mut cap = Self::INIT_CAP;
    while cap.saturating_mul(3) <= row_cnt.saturating_mul(4) {
      let next = cap.saturating_mul(2);
      if next <= cap {
        break;
      }
      cap = next;
    }
    let slot_peak = if cap > Self::INIT_CAP {
      (cap / 2)
        .saturating_add(cap)
        .saturating_mul(2 * size_of::<u32>())
    } else {
      cap.saturating_mul(2 * size_of::<u32>())
    };
    let chain_cap = grown_vec_cap(0, 0, row_cnt).max(row_cnt.saturating_mul(2));
    slot_peak.saturating_add(chain_cap.saturating_mul(2 * size_of::<u32>()))
  }

  /// Rehashes the occupied slot chains after the load factor crossed three
  /// quarters. Row links already preserve duplicate order, so each chain
  /// moves as one unit.
  fn grow(&mut self) {
    let cap = self.head_li.len().saturating_mul(2);
    let old_head_li = take(&mut self.head_li);
    let old_tail_li = take(&mut self.tail_li);
    self.head_li = vec![FLAT_EMPTY; cap];
    self.tail_li = vec![FLAT_EMPTY; cap];
    self.mask = cap - 1;
    self.slot_cnt = 0;
    for (head, tail) in old_head_li.into_iter().zip(old_tail_li) {
      if head == FLAT_EMPTY {
        continue;
      }
      let Some(hash) = self.row_hash_li.get(head as usize).copied() else {
        continue;
      };
      let mut slot = (hash as usize) & self.mask;
      while self.head_li[slot] != FLAT_EMPTY {
        slot = (slot + 1) & self.mask;
      }
      self.head_li[slot] = head;
      self.tail_li[slot] = tail;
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

#[cfg(test)]
mod flat_hash_tests {
  use super::FlatHashTable;

  #[test]
  fn released_table_peak_after_push_matches_fresh_table() {
    let hashes: Vec<Option<u64>> = (0..200_u64).map(Some).collect();
    let mut table = FlatHashTable::new(0);
    table.push_many(&hashes);
    table.release();
    let fresh = FlatHashTable::new(0);
    assert_eq!(
      table.peak_after_push_byte(hashes.len()),
      fresh.peak_after_push_byte(hashes.len())
    );
    assert!(table.peak_after_push_byte(hashes.len()) > table.byte());
  }
}
