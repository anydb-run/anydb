// Arena-backed single-probe hash table shared by in-memory and spilled `SetOpExec` paths.

const SETOP_EMPTY_SLOT: u32 = u32::MAX;
const SETOP_INIT_CAP: usize = 8;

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

enum SetOpProbe {
  Ok { emit: bool, added: usize },
  Overflow,
}

struct SetOpBudget<'a> {
  avail: usize,
  guard: &'a mut MemReservation,
}

impl SetOpKeyTable {
  fn clear_release(&mut self) {
    self.arena = Vec::new();
    self.entry_li = Vec::new();
    self.slot_li = Vec::new();
    self.mask = 0;
  }

  fn next_arena_cap(&self, key_len: usize) -> Result<usize> {
    let next_len = self
      .arena
      .len()
      .checked_add(key_len)
      .ok_or(Error::WorkMemExceeded)?;
    if u32::try_from(next_len).is_err() {
      return Err(Error::WorkMemExceeded);
    }
    if next_len <= self.arena.capacity() {
      return Ok(self.arena.capacity());
    }
    Ok(
      next_len
        .max(self.arena.capacity().saturating_mul(2))
        .max(8),
    )
  }

  fn next_entry_cap(&self) -> Result<usize> {
    let next_len = self
      .entry_li
      .len()
      .checked_add(1)
      .ok_or(Error::WorkMemExceeded)?;
    if u32::try_from(next_len).is_err() {
      return Err(Error::WorkMemExceeded);
    }
    if next_len <= self.entry_li.capacity() {
      return Ok(self.entry_li.capacity());
    }
    Ok(
      next_len
        .max(self.entry_li.capacity().saturating_mul(2))
        .max(4),
    )
  }

  /// Estimates `(peak_delta, steady_delta)` heap bytes before allocating or rehashing.
  ///
  /// When `slot_li` doubles, both old and new slot tables coexist briefly during
  /// rehashing, so `peak_delta` reserves the full new table before allocation and
  /// the old table size is shrunk once dropped.
  fn extra_bytes_for(&self, key_len: usize) -> Result<(usize, usize)> {
    let arena_cap = self.next_arena_cap(key_len)?;
    let entry_cap = self.next_entry_cap()?;
    let arena_delta = arena_cap.saturating_sub(self.arena.capacity());
    let entry_delta = entry_cap
      .saturating_sub(self.entry_li.capacity())
      .saturating_mul(size_of::<SetOpEntry>());
    let next_entries = self.entry_li.len().saturating_add(1);
    let (slot_peak, slot_steady) = if self.slot_li.is_empty() {
      let bytes = SETOP_INIT_CAP.saturating_mul(size_of::<u32>());
      (bytes, bytes)
    } else if next_entries.saturating_mul(2) > self.slot_li.len() {
      let next_cap = self
        .slot_li
        .len()
        .checked_mul(2)
        .ok_or(Error::WorkMemExceeded)?;
      let prev_bytes = self.slot_li.capacity().saturating_mul(size_of::<u32>());
      let next_bytes = next_cap.saturating_mul(size_of::<u32>());
      (next_bytes, next_bytes.saturating_sub(prev_bytes))
    } else {
      (0, 0)
    };
    Ok((
      arena_delta
        .saturating_add(entry_delta)
        .saturating_add(slot_peak),
      arena_delta
        .saturating_add(entry_delta)
        .saturating_add(slot_steady),
    ))
  }

  fn grow_and_rehash(&mut self, key_len: usize) -> Result<()> {
    let arena_cap = self.next_arena_cap(key_len)?;
    if arena_cap > self.arena.capacity() {
      self
        .arena
        .reserve_exact(arena_cap.saturating_sub(self.arena.len()));
    }
    let entry_cap = self.next_entry_cap()?;
    if entry_cap > self.entry_li.capacity() {
      self
        .entry_li
        .reserve_exact(entry_cap.saturating_sub(self.entry_li.len()));
    }
    let next_entries = self.entry_li.len().saturating_add(1);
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

  fn try_insert_entry(
    &mut self,
    hash: u64,
    key: &[u8],
    right_cnt: usize,
    seen: bool,
    budget: SetOpBudget<'_>,
  ) -> Result<Option<usize>> {
    let (peak_delta, steady_delta) = self.extra_bytes_for(key.len())?;
    if peak_delta > budget.avail || (peak_delta > 0 && budget.guard.grow(peak_delta).is_err()) {
      return Ok(None);
    }
    self.grow_and_rehash(key.len())?;
    let transient = peak_delta.saturating_sub(steady_delta);
    if transient > 0 {
      budget.guard.shrink(transient);
    }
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
    Ok(Some(steady_delta))
  }

  /// Inserts one right-side key after reserving worst-case growth bytes upfront.
  fn try_insert_right(
    &mut self,
    key: &[u8],
    avail_budget: usize,
    mem_guard: &mut MemReservation,
  ) -> Result<Option<usize>> {
    let hash = ihash::hash64(key);
    if let Some(idx) = self.find_idx(hash, key) {
      let slot = &mut self.entry_li[idx];
      slot.right_cnt = slot.right_cnt.saturating_add(1);
      return Ok(Some(0));
    }
    self.try_insert_entry(
      hash,
      key,
      1,
      false,
      SetOpBudget {
        avail: avail_budget,
        guard: mem_guard,
      },
    )
  }

  /// Evaluates and updates one left-side row after reserving growth bytes upfront.
  fn try_probe_left(
    &mut self,
    kind: SetOpKind,
    all: bool,
    key: &[u8],
    avail_budget: usize,
    mem_guard: &mut MemReservation,
  ) -> Result<SetOpProbe> {
    let hash = ihash::hash64(key);
    match kind {
      SetOpKind::Union => {
        if self.find_idx(hash, key).is_some() {
          return Ok(SetOpProbe::Ok {
            emit: false,
            added: 0,
          });
        }
        match self.try_insert_entry(
          hash,
          key,
          0,
          true,
          SetOpBudget {
            avail: avail_budget,
            guard: mem_guard,
          },
        )? {
          Some(added) => Ok(SetOpProbe::Ok { emit: true, added }),
          None => Ok(SetOpProbe::Overflow),
        }
      }
      SetOpKind::Intersect => {
        let Some(idx) = self.find_idx(hash, key) else {
          return Ok(SetOpProbe::Ok {
            emit: false,
            added: 0,
          });
        };
        let entry = &mut self.entry_li[idx];
        if all {
          if entry.right_cnt > 0 {
            entry.right_cnt -= 1;
            return Ok(SetOpProbe::Ok {
              emit: true,
              added: 0,
            });
          }
          Ok(SetOpProbe::Ok {
            emit: false,
            added: 0,
          })
        } else if entry.right_cnt > 0 && !entry.seen {
          entry.seen = true;
          Ok(SetOpProbe::Ok {
            emit: true,
            added: 0,
          })
        } else {
          Ok(SetOpProbe::Ok {
            emit: false,
            added: 0,
          })
        }
      }
      SetOpKind::Except => {
        if let Some(idx) = self.find_idx(hash, key) {
          let entry = &mut self.entry_li[idx];
          if all {
            if entry.right_cnt > 0 {
              entry.right_cnt -= 1;
              return Ok(SetOpProbe::Ok {
                emit: false,
                added: 0,
              });
            }
            return Ok(SetOpProbe::Ok {
              emit: true,
              added: 0,
            });
          }
          if entry.right_cnt > 0 || entry.seen {
            return Ok(SetOpProbe::Ok {
              emit: false,
              added: 0,
            });
          }
          entry.seen = true;
          return Ok(SetOpProbe::Ok {
            emit: true,
            added: 0,
          });
        }
        if all {
          Ok(SetOpProbe::Ok {
            emit: true,
            added: 0,
          })
        } else {
          match self.try_insert_entry(
            hash,
            key,
            0,
            true,
            SetOpBudget {
              avail: avail_budget,
              guard: mem_guard,
            },
          )? {
            Some(added) => Ok(SetOpProbe::Ok { emit: true, added }),
            None => Ok(SetOpProbe::Overflow),
          }
        }
      }
    }
  }

  /// Evaluates one left-side row for `all == true` (`Intersect ALL` / `Except ALL`) without allocating.
  fn probe_left_all(&mut self, kind: SetOpKind, key: &[u8]) -> bool {
    let hash = ihash::hash64(key);
    match kind {
      SetOpKind::Intersect => {
        if let Some(idx) = self.find_idx(hash, key) {
          let entry = &mut self.entry_li[idx];
          if entry.right_cnt > 0 {
            entry.right_cnt -= 1;
            return true;
          }
        }
        false
      }
      SetOpKind::Except => {
        if let Some(idx) = self.find_idx(hash, key) {
          let entry = &mut self.entry_li[idx];
          if entry.right_cnt > 0 {
            entry.right_cnt -= 1;
            return false;
          }
        }
        true
      }
      SetOpKind::Union => true,
    }
  }
}
