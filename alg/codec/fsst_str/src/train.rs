use alloc::{vec, vec::Vec};

use crate::{
  compress::Compressor,
  table::{MAX_SYMBOL, MAX_SYMBOL_LEN, Table, len_mask},
};

const ROUND_COUNT: usize = 5;
const VIRTUAL_CODE_LIMIT: usize = 512;
const SAMPLE_BYTE_BUDGET: usize = 64 * 1024;
const MAX_PAIR_CAP: usize = 1 << 16;

/// Open-addressed counter for adjacent virtual symbol pairs `(prev, curr)`.
struct PairCounter {
  key_li: Vec<u32>,
  cnt_li: Vec<u32>,
  used: usize,
  mask: usize,
}

impl PairCounter {
  fn with_cap(cap: usize) -> Self {
    debug_assert!(cap.is_power_of_two());
    Self {
      key_li: vec![0; cap],
      cnt_li: vec![0; cap],
      used: 0,
      mask: cap - 1,
    }
  }

  fn clear(&mut self) {
    self.key_li.fill(0);
    self.cnt_li.fill(0);
    self.used = 0;
  }

  #[inline(always)]
  fn add(&mut self, prev: usize, curr: usize) {
    // Store key + 1 so 0 remains the empty-slot sentinel.
    let key = (((prev as u32) << 9) | (curr as u32)) + 1;
    if self.used * 10 >= self.key_li.len() * 7 && self.key_li.len() < MAX_PAIR_CAP {
      self.grow();
    }
    let mut slot = hash_u32(key) & self.mask;
    loop {
      let existing = self.key_li[slot];
      if existing == key {
        self.cnt_li[slot] = self.cnt_li[slot].saturating_add(1);
        return;
      }
      if existing == 0 {
        if self.used * 10 >= self.key_li.len() * 9 {
          return;
        }
        self.key_li[slot] = key;
        self.cnt_li[slot] = 1;
        self.used += 1;
        return;
      }
      slot = (slot + 1) & self.mask;
    }
  }

  fn grow(&mut self) {
    let next_cap = self.key_li.len() * 2;
    let mut next = Self::with_cap(next_cap);
    for (&key, &cnt) in self.key_li.iter().zip(self.cnt_li.iter()) {
      if key == 0 {
        continue;
      }
      let mut slot = hash_u32(key) & next.mask;
      while next.key_li[slot] != 0 {
        slot = (slot + 1) & next.mask;
      }
      next.key_li[slot] = key;
      next.cnt_li[slot] = cnt;
      next.used += 1;
    }
    *self = next;
  }

  fn for_each(&self, mut f: impl FnMut(usize, usize, u32)) {
    for (&key, &cnt) in self.key_li.iter().zip(self.cnt_li.iter()) {
      if key == 0 {
        continue;
      }
      let raw = key - 1;
      let prev = (raw >> 9) as usize;
      let curr = (raw & 0x1FF) as usize;
      f(prev, curr, cnt);
    }
  }
}

/// Deduplicating open-addressed table mapping `(word, len)` to accumulated count.
struct CandCounter {
  word_li: Vec<u64>,
  len_li: Vec<u8>,
  cnt_li: Vec<u32>,
  used: usize,
  mask: usize,
}

impl CandCounter {
  fn with_cap(cap: usize) -> Self {
    debug_assert!(cap.is_power_of_two());
    Self {
      word_li: vec![0; cap],
      len_li: vec![0; cap],
      cnt_li: vec![0; cap],
      used: 0,
      mask: cap - 1,
    }
  }

  fn clear(&mut self) {
    self.word_li.fill(0);
    self.len_li.fill(0);
    self.cnt_li.fill(0);
    self.used = 0;
  }

  #[inline(always)]
  fn add(&mut self, word: u64, sym_len: u8, cnt: u32) {
    if sym_len == 0 || sym_len as usize > MAX_SYMBOL_LEN || cnt == 0 {
      return;
    }
    let clean = word & len_mask(sym_len as usize);
    if self.used * 10 >= self.len_li.len() * 7 {
      self.grow();
    }
    let mut slot = hash_cand(clean, sym_len) & self.mask;
    loop {
      let existing_len = self.len_li[slot];
      if existing_len == sym_len && self.word_li[slot] == clean {
        self.cnt_li[slot] = self.cnt_li[slot].saturating_add(cnt);
        return;
      }
      if existing_len == 0 {
        self.word_li[slot] = clean;
        self.len_li[slot] = sym_len;
        self.cnt_li[slot] = cnt;
        self.used += 1;
        return;
      }
      slot = (slot + 1) & self.mask;
    }
  }

  fn grow(&mut self) {
    let mut next = Self::with_cap(self.len_li.len() * 2);
    for idx in 0..self.len_li.len() {
      let sym_len = self.len_li[idx];
      if sym_len == 0 {
        continue;
      }
      let word = self.word_li[idx];
      let cnt = self.cnt_li[idx];
      let mut slot = hash_cand(word, sym_len) & next.mask;
      while next.len_li[slot] != 0 {
        slot = (slot + 1) & next.mask;
      }
      next.word_li[slot] = word;
      next.len_li[slot] = sym_len;
      next.cnt_li[slot] = cnt;
      next.used += 1;
    }
    *self = next;
  }

  fn collect_top(&self, out: &mut Vec<(u64, u8)>) {
    let mut cand_li: Vec<(u64, u64, u8)> = Vec::with_capacity(self.used);
    for idx in 0..self.len_li.len() {
      let sym_len = self.len_li[idx];
      if sym_len == 0 {
        continue;
      }
      let gain = self.cnt_li[idx] as u64 * sym_len as u64;
      cand_li.push((gain, self.word_li[idx], sym_len));
    }

    // Highest gain first, then longer symbols, then canonical byte order.
    cand_li.sort_unstable_by(|a, b| {
      b.0
        .cmp(&a.0)
        .then_with(|| b.2.cmp(&a.2))
        .then_with(|| a.1.to_le_bytes().cmp(&b.1.to_le_bytes()))
    });

    out.clear();
    for &(_, word, sym_len) in cand_li.iter().take(MAX_SYMBOL) {
      out.push((word, sym_len));
    }
  }
}

#[inline(always)]
fn hash_u32(v: u32) -> usize {
  v.wrapping_mul(0x9E37_79B1) as usize
}

#[inline(always)]
fn hash_cand(word: u64, sym_len: u8) -> usize {
  let mixed = word ^ ((sym_len as u64) << 56);
  mixed.wrapping_mul(0x9E37_79B9_7F4A_7C15) as usize
}

#[inline(always)]
fn virtual_symbol(table: &Table, code: usize) -> (u64, u8) {
  if code < 256 {
    (table.word_li[code], table.len_li[code])
  } else {
    ((code - 256) as u64, 1)
  }
}

#[inline(always)]
fn concat_symbol(left: (u64, u8), right: (u64, u8)) -> (u64, u8) {
  let left_len = left.1 as usize;
  let right_len = right.1 as usize;
  let combined_len = (left_len + right_len).min(MAX_SYMBOL_LEN);
  let word = (left.0 | (right.0 << (left_len * 8))) & len_mask(combined_len);
  (word, combined_len as u8)
}

/// Builds a deterministic stride-sampled slice list bounded by `SAMPLE_BYTE_BUDGET`.
fn select_sample_li<S: AsRef<[u8]>>(sample_li: &[S]) -> Vec<&[u8]> {
  let total_len: usize = sample_li
    .iter()
    .map(|s| s.as_ref().len())
    .fold(0usize, usize::saturating_add);
  if total_len == 0 {
    return Vec::new();
  }
  if total_len <= SAMPLE_BYTE_BUDGET {
    return sample_li
      .iter()
      .map(AsRef::as_ref)
      .filter(|s| !s.is_empty())
      .collect();
  }

  let stride = (total_len / SAMPLE_BYTE_BUDGET).max(2);
  let mut picked = Vec::new();
  let mut used = 0usize;
  for (idx, item) in sample_li.iter().enumerate() {
    if idx % stride != 0 {
      continue;
    }
    let slice = item.as_ref();
    if slice.is_empty() {
      continue;
    }
    let remaining = SAMPLE_BYTE_BUDGET.saturating_sub(used);
    if remaining == 0 {
      break;
    }
    let taken = &slice[..slice.len().min(remaining)];
    picked.push(taken);
    used += taken.len();
  }
  picked
}

/// Runs 5-round iterative FSST training (Boncz et al., VLDB 2020).
pub(crate) fn train_table<S: AsRef<[u8]>>(sample_li: &[S]) -> Table {
  let picked_li = select_sample_li(sample_li);
  if picked_li.is_empty() {
    return Table::empty();
  }

  let mut table = Table::empty();
  let mut single_cnt = [0u32; VIRTUAL_CODE_LIMIT];
  let mut pair_cnt = PairCounter::with_cap(1 << 12);
  let mut cand_cnt = CandCounter::with_cap(1 << 11);
  let mut top_li: Vec<(u64, u8)> = Vec::with_capacity(MAX_SYMBOL);

  for round in 0..ROUND_COUNT {
    single_cnt.fill(0);
    pair_cnt.clear();
    cand_cnt.clear();

    let comp = Compressor::from_table(table);
    for &sample in &picked_li {
      let mut pos = 0usize;
      let mut prev: Option<usize> = None;
      let len = sample.len();
      while pos < len {
        let (code, consumed) = if round == 0 {
          (256 + sample[pos] as usize, 1)
        } else {
          comp.match_virtual(&sample[pos..])
        };
        single_cnt[code] = single_cnt[code].saturating_add(1);
        if let Some(prev_code) = prev {
          pair_cnt.add(prev_code, code);
        }
        prev = Some(code);
        pos += consumed;
      }
    }

    let tbl = comp.table();
    for (code, &cnt) in single_cnt.iter().enumerate() {
      if cnt == 0 {
        continue;
      }
      let (word, sym_len) = virtual_symbol(tbl, code);
      cand_cnt.add(word, sym_len, cnt);
    }

    pair_cnt.for_each(|prev, curr, cnt| {
      let left = virtual_symbol(tbl, prev);
      if left.1 as usize >= MAX_SYMBOL_LEN {
        return;
      }
      let right = virtual_symbol(tbl, curr);
      let (word, sym_len) = concat_symbol(left, right);
      cand_cnt.add(word, sym_len, cnt);
    });

    cand_cnt.collect_top(&mut top_li);
    table = Table::from_entry_li(&top_li);
  }

  table
}
