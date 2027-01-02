//! Adaptive width-tiered open-addressing dictionary with sparse slot clearing.

use super::{
  EncState, MIX, MUL_STEP, SHIFT_LONG, SLOT_INIT, SLOT48_INIT, Slot16B, Slot32B, SlotLong,
  any_hash, hash48_any, idx8, idx16, idx48_mask, pack_slot48,
};
use crate::fast::{load_u64_le, load_u128_le};

trait DictSlot: Copy + Default {
  fn is_empty(&self) -> bool;
  fn clear(&mut self);
}

impl DictSlot for Slot16B {
  #[inline(always)]
  fn is_empty(&self) -> bool {
    self.meta == 0
  }

  #[inline(always)]
  fn clear(&mut self) {
    self.meta = 0;
  }
}

impl DictSlot for Slot32B {
  #[inline(always)]
  fn is_empty(&self) -> bool {
    self.meta == 0
  }

  #[inline(always)]
  fn clear(&mut self) {
    self.meta = 0;
  }
}

impl DictSlot for SlotLong {
  #[inline(always)]
  fn is_empty(&self) -> bool {
    self.meta == 0
  }

  #[inline(always)]
  fn clear(&mut self) {
    self.meta = 0;
  }
}

impl DictSlot for u64 {
  #[inline(always)]
  fn is_empty(&self) -> bool {
    *self == 0
  }

  #[inline(always)]
  fn clear(&mut self) {
    *self = 0;
  }
}

fn grow_slot<T: Copy + Default>(vec: &mut Vec<T>, cap: usize, mask: &mut usize) {
  if vec.len() < cap {
    vec.resize(cap, T::default());
  }
  *mask = cap - 1;
}

/// # Safety
/// Every index in `used_li` must lie within `slot_li`.
#[inline(always)]
unsafe fn clear_slot_li<T: DictSlot>(used_li: &mut Vec<u16>, slot_li: &mut [T]) {
  for &p in used_li.iter() {
    // SAFETY: caller guarantees every recorded index lies inside `slot_li`.
    unsafe { slot_li.get_unchecked_mut(usize::from(p)) }.clear();
  }
  used_li.clear();
}

#[inline(always)]
fn rehash_slot<T: DictSlot>(
  slot_li: &mut Vec<T>,
  used_li: &mut Vec<u16>,
  span_li: &[(u32, u32)],
  cap: usize,
  mask: &mut usize,
  mut init_slot: impl FnMut(u8, u32, usize) -> (usize, T),
) -> Option<bool> {
  if span_li.len() >= cap || !cap.is_power_of_two() {
    return None;
  }
  grow_slot(slot_li, cap, mask);
  let m = *mask;
  let mut collided = false;
  for (id, &(off, len)) in span_li.iter().enumerate() {
    let (p0, entry) = init_slot(id as u8, off, len as usize);
    let mut p = p0;
    let mut inserted = false;
    for _ in 0..cap {
      // SAFETY: `p <= m < slot_li.len()`.
      let e = unsafe { slot_li.get_unchecked_mut(p) };
      if e.is_empty() {
        collided |= p != p0;
        *e = entry;
        used_li.push(p as u16);
        inserted = true;
        break;
      }
      p = (p + 1) & m;
    }
    if !inserted {
      return None;
    }
  }
  Some(collided)
}

#[cold]
fn tune_mul<T: DictSlot>(
  slot_li: &mut [T],
  used_li: &mut Vec<u16>,
  span_li: &[(u32, u32)],
  hash_mul: &mut u64,
  mut init_slot: impl FnMut(u8, u32, usize, u64) -> (usize, T),
) -> bool {
  let base_mul = *hash_mul;
  'outer: for step in 1u64..=32 {
    let mul = base_mul.wrapping_add(MUL_STEP.wrapping_mul(step));
    // SAFETY: `used_li` only holds indices into `slot_li`.
    unsafe { clear_slot_li(used_li, slot_li) };
    for (id, &(off, len)) in span_li.iter().enumerate() {
      let (p, entry) = init_slot(id as u8, off, len as usize, mul);
      // SAFETY: caller returns `p < slot_li.len()`.
      let e = unsafe { slot_li.get_unchecked_mut(p) };
      if !e.is_empty() {
        continue 'outer;
      }
      *e = entry;
      used_li.push(p as u16);
    }
    *hash_mul = mul;
    return true;
  }
  false
}

pub(super) struct SmallDict {
  pub slot16: Vec<Slot16B>,
  pub slot32: Vec<Slot32B>,
  pub slot8: Vec<u64>,
  pub slot_long: Vec<SlotLong>,
  pub used_li: Vec<u16>,
  pub used_state: EncState,
  pub hash_mul: u64,
  pub mask: usize,
  pub arena: Vec<u8>,
  pub span_li: Vec<(u32, u32)>,
}

impl Default for SmallDict {
  fn default() -> Self {
    Self {
      slot16: Vec::new(),
      slot32: Vec::new(),
      slot8: Vec::new(),
      slot_long: Vec::new(),
      used_li: Vec::new(),
      used_state: EncState::Empty,
      hash_mul: MIX,
      mask: SLOT_INIT - 1,
      arena: Vec::new(),
      span_li: Vec::new(),
    }
  }
}

impl SmallDict {
  #[inline(always)]
  pub fn cap(&self) -> usize {
    self.mask + 1
  }

  pub fn clear_used(&mut self) {
    // SAFETY: `used_state` selects the table whose indices populate `used_li`.
    unsafe {
      match self.used_state {
        EncState::Dict8 => clear_slot_li(&mut self.used_li, &mut self.slot16),
        EncState::Dict16 => clear_slot_li(&mut self.used_li, &mut self.slot32),
        EncState::Dict48 => clear_slot_li(&mut self.used_li, &mut self.slot8),
        EncState::DictLong => clear_slot_li(&mut self.used_li, &mut self.slot_long),
        _ => self.used_li.clear(),
      }
    }
    self.used_state = EncState::Empty;
  }

  pub fn reset(&mut self, state: EncState) {
    self.clear_used();
    self.hash_mul = MIX;
    match state {
      EncState::Dict8 => grow_slot(&mut self.slot16, SLOT_INIT, &mut self.mask),
      EncState::Dict16 => grow_slot(&mut self.slot32, SLOT_INIT, &mut self.mask),
      EncState::Dict48 => grow_slot(&mut self.slot8, SLOT48_INIT, &mut self.mask),
      _ => grow_slot(&mut self.slot_long, SLOT_INIT, &mut self.mask),
    }
    self.used_state = state;
    self.arena.clear();
    self.span_li.clear();
  }

  #[cold]
  pub fn rehash8_cap(&mut self, cap: usize) -> Option<bool> {
    self.clear_used();
    self.used_state = EncState::Dict8;
    let mul = self.hash_mul;
    let arena = self.arena.as_ptr();
    rehash_slot(
      &mut self.slot16,
      &mut self.used_li,
      &self.span_li,
      cap,
      &mut self.mask,
      |id, off, n| {
        // SAFETY: `off..off + n` lies inside `arena` and `n <= 8`.
        let word = unsafe { load_u64_le(arena.add(off as usize), n) };
        (idx8(word, n, mul, cap - 1), Slot16B::new(word, n, id))
      },
    )
  }

  #[cold]
  pub fn tune_mul8(&mut self) {
    let cap = self.cap();
    let mask = self.mask;
    let arena = self.arena.as_ptr();
    if !tune_mul(
      &mut self.slot16,
      &mut self.used_li,
      &self.span_li,
      &mut self.hash_mul,
      |id, off, n, mul| {
        // SAFETY: `off..off + n` lies inside `arena` and `n <= 8`.
        let word = unsafe { load_u64_le(arena.add(off as usize), n) };
        (idx8(word, n, mul, mask), Slot16B::new(word, n, id))
      },
    ) {
      self.used_state = EncState::Dict8;
      let _ = self.rehash8_cap(cap);
    }
  }

  #[cold]
  pub fn rehash16_cap(&mut self, cap: usize) -> Option<bool> {
    self.clear_used();
    self.used_state = EncState::Dict16;
    let mul = self.hash_mul;
    let arena = self.arena.as_ptr();
    rehash_slot(
      &mut self.slot32,
      &mut self.used_li,
      &self.span_li,
      cap,
      &mut self.mask,
      |id, off, n| {
        // SAFETY: `off..off + n` lies inside `arena` and `n <= 16`.
        let (lo, hi) = unsafe { load_u128_le(arena.add(off as usize), n) };
        (idx16(lo, hi, mul, cap - 1), Slot32B::new(lo, hi, n, id))
      },
    )
  }

  #[cold]
  pub fn tune_mul16(&mut self) {
    let cap = self.cap();
    let mask = self.mask;
    let arena = self.arena.as_ptr();
    if !tune_mul(
      &mut self.slot32,
      &mut self.used_li,
      &self.span_li,
      &mut self.hash_mul,
      |id, off, n, mul| {
        // SAFETY: `off..off + n` lies inside `arena` and `n <= 16`.
        let (lo, hi) = unsafe { load_u128_le(arena.add(off as usize), n) };
        (idx16(lo, hi, mul, mask), Slot32B::new(lo, hi, n, id))
      },
    ) {
      self.used_state = EncState::Dict16;
      let _ = self.rehash16_cap(cap);
    }
  }

  #[cold]
  pub fn rehash48_cap(&mut self, cap: usize) -> Option<()> {
    self.clear_used();
    self.used_state = EncState::Dict48;
    let arena = self.arena.as_ptr();
    rehash_slot(
      &mut self.slot8,
      &mut self.used_li,
      &self.span_li,
      cap,
      &mut self.mask,
      |id, off, n| {
        // SAFETY: `off..off + n` lies inside `arena` and `n <= 48`.
        let h = unsafe { hash48_any(arena.add(off as usize), n) };
        (idx48_mask(h, cap - 1), pack_slot48(h, off, n, id))
      },
    )
    .map(|_| ())
  }

  #[cold]
  pub fn rehash_long(&mut self, new_cap: usize) -> Option<()> {
    self.clear_used();
    self.used_state = EncState::DictLong;
    let arena = &self.arena;
    rehash_slot(
      &mut self.slot_long,
      &mut self.used_li,
      &self.span_li,
      new_cap,
      &mut self.mask,
      |id, off, n| {
        let h = any_hash(&arena[off as usize..off as usize + n]);
        (
          ((h >> SHIFT_LONG) as usize) & (new_cap - 1),
          SlotLong::new(h, off, n, id),
        )
      },
    )
    .map(|_| ())
  }
}
