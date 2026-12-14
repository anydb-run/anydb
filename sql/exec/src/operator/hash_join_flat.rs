/// Empty sentinel of a flat hash table slot and of an intrusive row chain.
const FLAT_EMPTY: u32 = u32::MAX;

/// Open-addressing build table with an intrusive duplicate chain.
///
/// Every build row owns one `next` slot, so rows that share a hash stay linked
/// without a heap-allocated bucket list. A slot keeps the full 64-bit hash and
/// a 16-bit tag: the tag rejects a wrong slot in one comparison and the full
/// hash rejects tag collisions, so a probe never compares a foreign key.
struct FlatHashTable {
  tag_li: Vec<u16>,
  hash_li: Vec<u64>,
  head_li: Vec<u32>,
  tail_li: Vec<u32>,
  next_li: Vec<u32>,
  row_hash_li: Vec<Option<u64>>,
  mask: usize,
}

impl FlatHashTable {
  const INIT_CAP: usize = 1024;

  fn new(row_hint: usize) -> Self {
    let cap = row_hint
      .saturating_mul(2)
      .next_power_of_two()
      .max(Self::INIT_CAP);
    Self {
      tag_li: vec![0; cap],
      hash_li: vec![0; cap],
      head_li: vec![FLAT_EMPTY; cap],
      tail_li: vec![FLAT_EMPTY; cap],
      next_li: Vec::new(),
      row_hash_li: Vec::new(),
      mask: cap - 1,
    }
  }

  fn clear(&mut self) {
    self.head_li.fill(FLAT_EMPTY);
    self.next_li.clear();
    self.row_hash_li.clear();
  }

  /// Appends one build row and links it under `hash` when the key is non-null.
  fn push(&mut self, hash: Option<u64>) -> u32 {
    if hash.is_some()
      && self.next_li.len().saturating_add(1).saturating_mul(4)
        >= self.head_li.len().saturating_mul(3)
    {
      self.grow();
    }
    let row = u32::try_from(self.next_li.len()).unwrap_or(FLAT_EMPTY - 1);
    self.next_li.push(FLAT_EMPTY);
    self.row_hash_li.push(hash);
    let Some(hash) = hash else {
      return row;
    };
    let tag = hash_tag(hash);
    let mut slot = (hash as usize) & self.mask;
    loop {
      let head = self.head_li[slot];
      if head == FLAT_EMPTY {
        self.head_li[slot] = row;
        self.tail_li[slot] = row;
        self.hash_li[slot] = hash;
        self.tag_li[slot] = tag;
        return row;
      }
      if self.tag_li[slot] == tag && self.hash_li[slot] == hash {
        if let Some(tail) = self.next_li.get_mut(self.tail_li[slot] as usize) {
          *tail = row;
        }
        self.tail_li[slot] = row;
        return row;
      }
      slot = (slot + 1) & self.mask;
    }
  }

  /// Returns the first build row of one hash chain.
  fn lookup(&self, hash: u64) -> Option<u32> {
    let tag = hash_tag(hash);
    let mut slot = (hash as usize) & self.mask;
    loop {
      let head = self.head_li[slot];
      if head == FLAT_EMPTY {
        return None;
      }
      if self.tag_li[slot] == tag && self.hash_li[slot] == hash {
        return Some(head);
      }
      slot = (slot + 1) & self.mask;
    }
  }

  fn next(&self, row: u32) -> u32 {
    self.next_li.get(row as usize).copied().unwrap_or(FLAT_EMPTY)
  }

  /// Rebuilds the slot matrix after the load factor crossed three quarters.
  fn grow(&mut self) {
    let cap = self.head_li.len().saturating_mul(2);
    self.tag_li = vec![0; cap];
    self.hash_li = vec![0; cap];
    self.head_li = vec![FLAT_EMPTY; cap];
    self.tail_li = vec![FLAT_EMPTY; cap];
    self.mask = cap - 1;
    for row in 0..self.next_li.len() {
      let Some(hash) = self.row_hash_li.get(row).copied().flatten() else {
        continue;
      };
      let tag = hash_tag(hash);
      let mut slot = (hash as usize) & self.mask;
      while self.head_li[slot] != FLAT_EMPTY {
        slot = (slot + 1) & self.mask;
      }
      self.head_li[slot] = row as u32;
      self.tail_li[slot] = row as u32;
      self.hash_li[slot] = hash;
      self.tag_li[slot] = tag;
    }
    // Every row sharing a hash was appended to its chain in row order, so a
    // walk over the existing `next` links recovers the last row of each chain.
    for slot in 0..self.head_li.len() {
      let mut tail = self.head_li[slot];
      if tail == FLAT_EMPTY {
        continue;
      }
      let hash = self.hash_li[slot];
      while let Some(next) = self.next_li.get(tail as usize).copied()
        && next != FLAT_EMPTY
        && self.row_hash_li.get(next as usize).copied().flatten() == Some(hash)
      {
        tail = next;
      }
      self.tail_li[slot] = tail;
    }
  }
}

#[inline]
fn hash_tag(hash: u64) -> u16 {
  (hash >> 48) as u16
}
