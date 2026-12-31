use std::{
  hash::{Hash, Hasher},
  hint::black_box,
  time::Instant,
};

use hashbrown::HashTable;
use ihash::IHasher;
use wsieve::WSieve;

const NIL: u32 = u32::MAX;
const OPS: usize = 200_000;
const KEY_SPACE_MULT: usize = 8;

struct LruSlot {
  key: u32,
  val: u32,
  weight: usize,
  prev: u32,
  next: u32,
  used: bool,
}

/// Simple doubly-linked LRU baseline sharing the same hashbrown + ihash table.
struct SimpleLru {
  max_entry: usize,
  max_weight: usize,
  weight: usize,
  slot_li: Vec<LruSlot>,
  index: HashTable<u32>,
  head: u32,
  tail: u32,
  free_li: Vec<u32>,
}

#[inline]
fn hash_u32(key: u32) -> u64 {
  let mut h = IHasher::new();
  key.hash(&mut h);
  h.finish()
}

impl SimpleLru {
  fn new(max_entry: usize, max_weight: usize) -> Self {
    Self {
      max_entry,
      max_weight,
      weight: 0,
      slot_li: Vec::with_capacity(max_entry),
      index: HashTable::with_capacity(max_entry),
      head: NIL,
      tail: NIL,
      free_li: Vec::new(),
    }
  }

  fn move_to_front(&mut self, idx: u32) {
    if self.head == idx {
      return;
    }
    let (prev, next) = (
      self.slot_li[idx as usize].prev,
      self.slot_li[idx as usize].next,
    );
    if prev != NIL {
      self.slot_li[prev as usize].next = next;
    }
    if next != NIL {
      self.slot_li[next as usize].prev = prev;
    } else {
      self.tail = prev;
    }
    let old_head = self.head;
    self.slot_li[idx as usize].prev = NIL;
    self.slot_li[idx as usize].next = old_head;
    if old_head != NIL {
      self.slot_li[old_head as usize].prev = idx;
    }
    self.head = idx;
  }

  fn get(&mut self, key: u32) -> Option<u32> {
    let hash = hash_u32(key);
    let idx = *self
      .index
      .find(hash, |&i| self.slot_li[i as usize].key == key)?;
    self.move_to_front(idx);
    Some(self.slot_li[idx as usize].val)
  }

  fn evict_tail(&mut self) {
    let idx = self.tail;
    if idx == NIL {
      return;
    }
    let prev = self.slot_li[idx as usize].prev;
    let key = self.slot_li[idx as usize].key;
    let w = self.slot_li[idx as usize].weight;
    if prev != NIL {
      self.slot_li[prev as usize].next = NIL;
    } else {
      self.head = NIL;
    }
    self.tail = prev;
    self.slot_li[idx as usize].used = false;
    self.weight -= w;
    let hash = hash_u32(key);
    if let Ok(entry) = self.index.find_entry(hash, |&i| i == idx) {
      entry.remove();
    }
    self.free_li.push(idx);
  }

  fn insert(&mut self, key: u32, val: u32, weight: usize) {
    let hash = hash_u32(key);
    if let Some(&idx) = self
      .index
      .find(hash, |&i| self.slot_li[i as usize].key == key)
    {
      self.slot_li[idx as usize].val = val;
      self.move_to_front(idx);
      return;
    }
    let limit_before = self.max_weight - weight;
    while self.index.len() >= self.max_entry || self.weight > limit_before {
      self.evict_tail();
    }
    let idx = if let Some(reused) = self.free_li.pop() {
      self.slot_li[reused as usize] = LruSlot {
        key,
        val,
        weight,
        prev: NIL,
        next: self.head,
        used: true,
      };
      reused
    } else {
      let id = self.slot_li.len() as u32;
      self.slot_li.push(LruSlot {
        key,
        val,
        weight,
        prev: NIL,
        next: self.head,
        used: true,
      });
      id
    };
    if self.head != NIL {
      self.slot_li[self.head as usize].prev = idx;
    } else {
      self.tail = idx;
    }
    self.head = idx;
    self.weight += weight;
    let slot_li = &self.slot_li;
    self
      .index
      .insert_unique(hash, idx, |&i| hash_u32(slot_li[i as usize].key));
  }
}

/// Generates a deterministic Zipf-like workload (s ~ 1.0) using inverse transform sampling.
fn gen_zipf(key_space: usize, count: usize) -> Vec<u32> {
  let mut cdf = Vec::with_capacity(key_space);
  let mut sum = 0.0f64;
  for rank in 1..=key_space {
    sum += 1.0 / rank as f64;
    cdf.push(sum);
  }
  let inv_total = 1.0 / sum;
  for v in &mut cdf {
    *v *= inv_total;
  }

  let mut state = 0x9E37_79B9_7F4A_7C15u64;
  let mut trace = Vec::with_capacity(count);
  for _ in 0..count {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    let u = (state >> 11) as f64 * (1.0 / ((1u64 << 53) as f64));
    let idx = cdf.partition_point(|&p| p < u).min(key_space - 1);
    trace.push(idx as u32);
  }
  trace
}

fn run_case(max_entry: usize) {
  let max_weight = max_entry * 4;
  let key_space = max_entry * KEY_SPACE_MULT;
  let trace = gen_zipf(key_space, OPS);

  // WSieve run
  let mut ws = WSieve::try_new(max_entry, max_weight).unwrap();
  let mut ws_miss = 0usize;
  let mut ws_sink = 0u64;
  let t0 = Instant::now();
  for &k in &trace {
    if let Some(&v) = ws.get(&k) {
      ws_sink = ws_sink.wrapping_add(v as u64);
    } else {
      ws_miss += 1;
      let w = 1 + (k as usize % 7);
      let _ = ws.insert_on_evict(k, k, w, |_, _, _| {});
    }
  }
  let ws_ns = t0.elapsed().as_nanos() as f64 / OPS as f64;
  let ws_miss_pct = ws_miss as f64 * 100.0 / OPS as f64;

  // SimpleLru run
  let mut lru = SimpleLru::new(max_entry, max_weight);
  let mut lru_miss = 0usize;
  let mut lru_sink = 0u64;
  let t1 = Instant::now();
  for &k in &trace {
    if let Some(v) = lru.get(k) {
      lru_sink = lru_sink.wrapping_add(v as u64);
    } else {
      lru_miss += 1;
      let w = 1 + (k as usize % 7);
      lru.insert(k, k, w);
    }
  }
  let lru_ns = t1.elapsed().as_nanos() as f64 / OPS as f64;
  let lru_miss_pct = lru_miss as f64 * 100.0 / OPS as f64;

  black_box((ws_sink, lru_sink));
  println!(
    "max_entry={max_entry} max_weight={max_weight} key_space={key_space} ops={OPS}\n  wsieve: {ws_ns:.2} ns/op ({:.2} Mops/s), miss={ws_miss_pct:.2}%\n  lru:    {lru_ns:.2} ns/op ({:.2} Mops/s), miss={lru_miss_pct:.2}%\n  speedup: {:.2}x",
    1000.0 / ws_ns,
    1000.0 / lru_ns,
    lru_ns / ws_ns
  );
}

fn main() {
  run_case(4096);
  run_case(16384);
}
