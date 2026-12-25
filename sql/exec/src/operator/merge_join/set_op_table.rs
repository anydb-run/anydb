// Arena-backed single-probe hash table shared by in-memory and spilled `SetOpExec` paths.

const SETOP_EMPTY_SLOT: u32 = u32::MAX;
const SETOP_INIT_CAP: usize = 16;

#[derive(Clone, Copy)]
struct SetOpEntry {
  off: u32,
  len: u32,
  hash: u64,
  next: u32,
  right_cnt: usize,
  seen: bool,
}

#[derive(Default)]
struct SetOpKeyTable {
  arena: Vec<u8>,
  entry_li: Vec<SetOpEntry>,
  slot_li: Vec<u32>,
  mask: usize,
}

impl SetOpKeyTable {
  fn clear_release(&mut self) {
    self.arena = Vec::new();
    self.entry_li = Vec::new();
    self.slot_li = Vec::new();
    self.mask = 0;
  }

  fn retained_bytes(&self) -> usize {
    self
      .arena
      .capacity()
      .saturating_add(
        self
          .entry_li
          .capacity()
          .saturating_mul(size_of::<SetOpEntry>()),
      )
      .saturating_add(self.slot_li.capacity().saturating_mul(size_of::<u32>()))
  }

  fn ensure_capacity(&mut self, extra_key_len: usize) -> Result<()> {
    let next_arena = self
      .arena
      .len()
      .checked_add(extra_key_len)
      .ok_or(Error::WorkMemExceeded)?;
    let next_entries = self
      .entry_li
      .len()
      .checked_add(1)
      .ok_or(Error::WorkMemExceeded)?;
    if u32::try_from(next_arena).is_err() || u32::try_from(next_entries).is_err() {
      return Err(Error::WorkMemExceeded);
    }
    if self.slot_li.is_empty() {
      self.slot_li.resize(SETOP_INIT_CAP, SETOP_EMPTY_SLOT);
      self.mask = SETOP_INIT_CAP - 1;
    } else if next_entries.saturating_mul(2) > self.slot_li.len() {
      let prev_cap = self.slot_li.len();
      let next_cap = prev_cap.checked_mul(2).ok_or(Error::WorkMemExceeded)?;
      let next_mask = next_cap - 1;
      let mut next_slots = vec![SETOP_EMPTY_SLOT; next_cap];
      for (idx, entry) in self.entry_li.iter_mut().enumerate() {
        let bucket = (entry.hash as usize) & next_mask;
        entry.next = next_slots[bucket];
        next_slots[bucket] = idx as u32;
      }
      self.slot_li = next_slots;
      self.mask = next_mask;
    }
    Ok(())
  }

  fn find_idx(&self, hash: u64, key: &[u8]) -> Option<usize> {
    if self.slot_li.is_empty() {
      return None;
    }
    let mut cur = self.slot_li[(hash as usize) & self.mask];
    while cur != SETOP_EMPTY_SLOT {
      let idx = cur as usize;
      let entry = self.entry_li[idx];
      if entry.hash == hash {
        let start = entry.off as usize;
        let end = start + entry.len as usize;
        if self.arena.get(start..end) == Some(key) {
          return Some(idx);
        }
      }
      cur = entry.next;
    }
    None
  }

  fn insert_entry(
    &mut self,
    hash: u64,
    key: &[u8],
    right_cnt: usize,
    seen: bool,
  ) -> Result<usize> {
    let before = self.retained_bytes();
    self.ensure_capacity(key.len())?;
    let off = self.arena.len() as u32;
    let len = u32::try_from(key.len()).map_err(|_| Error::WorkMemExceeded)?;
    self.arena.extend_from_slice(key);
    let idx = self.entry_li.len() as u32;
    let bucket = (hash as usize) & self.mask;
    let next = self.slot_li[bucket];
    self.slot_li[bucket] = idx;
    self.entry_li.push(SetOpEntry {
      off,
      len,
      hash,
      next,
      right_cnt,
      seen,
    });
    Ok(self.retained_bytes().saturating_sub(before))
  }

  /// Inserts one right-side key in a single lookup, returning newly retained bytes (`0` on duplicate).
  fn insert_right(&mut self, key: &[u8]) -> Result<usize> {
    let hash = ihash::hash64(key);
    if let Some(idx) = self.find_idx(hash, key) {
      let slot = &mut self.entry_li[idx];
      slot.right_cnt = slot.right_cnt.saturating_add(1);
      return Ok(0);
    }
    self.insert_entry(hash, key, 1, false)
  }

  /// Evaluates and updates one left-side row in a single lookup (`emit`, `added_bytes`).
  fn probe_left(&mut self, kind: SetOpKind, all: bool, key: &[u8]) -> Result<(bool, usize)> {
    let hash = ihash::hash64(key);
    match kind {
      SetOpKind::Union => {
        if self.find_idx(hash, key).is_some() {
          return Ok((false, 0));
        }
        let added = self.insert_entry(hash, key, 0, true)?;
        Ok((true, added))
      }
      SetOpKind::Intersect => {
        let Some(idx) = self.find_idx(hash, key) else {
          return Ok((false, 0));
        };
        let entry = &mut self.entry_li[idx];
        if all {
          if entry.right_cnt > 0 {
            entry.right_cnt -= 1;
            return Ok((true, 0));
          }
          Ok((false, 0))
        } else if entry.right_cnt > 0 && !entry.seen {
          entry.seen = true;
          Ok((true, 0))
        } else {
          Ok((false, 0))
        }
      }
      SetOpKind::Except => {
        if let Some(idx) = self.find_idx(hash, key) {
          let entry = &mut self.entry_li[idx];
          if all {
            if entry.right_cnt > 0 {
              entry.right_cnt -= 1;
              return Ok((false, 0));
            }
            return Ok((true, 0));
          }
          if entry.right_cnt > 0 || entry.seen {
            return Ok((false, 0));
          }
          entry.seen = true;
          return Ok((true, 0));
        }
        if all {
          Ok((true, 0))
        } else {
          let added = self.insert_entry(hash, key, 0, true)?;
          Ok((true, added))
        }
      }
    }
  }
}
