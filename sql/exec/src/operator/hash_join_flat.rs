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
  const INIT_CAP: usize = 1024;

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

  /// Appends one batch of build rows, linking every non-null hash.
  fn push_many(&mut self, hash_li: &[Option<u64>]) {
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
