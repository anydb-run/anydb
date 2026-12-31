//! PtrHash builder using skewed buckets, cuckoo pilot eviction, and Elias-Fano remapping.

use alloc::{boxed::Box, collections::BinaryHeap, vec, vec::Vec};

use eliasfano::EliasFano;

use crate::{
  error::Error,
  hash::{BucketFn, mix64, slot_of},
};

const MAX_SEED_ATTEMPT: usize = 32;
const RECENT_CAP: usize = 16;
const NONE_BUCKET: u32 = u32::MAX;

/// Owned build output returned by [`build_table`].
pub(crate) struct BuiltTable {
  pub(crate) len: usize,
  pub(crate) slot_count: u64,
  pub(crate) seed: u64,
  pub(crate) bucket_fn: BucketFn,
  pub(crate) pilot_li: Box<[u8]>,
  pub(crate) remap: EliasFano,
}

/// Deterministic xorshift64 generator used only for eviction start-pilot jitter.
struct Rng(u64);

impl Rng {
  #[inline]
  fn new(seed: u64) -> Self {
    Self(if seed == 0 {
      0xD1B5_4A32_D192_ED03
    } else {
      seed
    })
  }

  #[inline]
  fn next_u8(&mut self) -> u8 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    (x >> 56) as u8
  }
}

#[inline]
fn choose_param(len: usize) -> (usize, usize) {
  let bucket_count = if len <= 64 {
    len.div_ceil(2)
  } else {
    // lambda = 3.2 gives ~2.50 bits/key for fixed 8-bit pilots.
    (len.saturating_mul(5)).div_ceil(16)
  };
  let slot_count = if len <= 64 {
    len + (len / 8).max(4)
  } else if len <= 1024 {
    (len.saturating_mul(20)).div_ceil(19)
  } else {
    // alpha = 0.98 keeps overflow remap overhead around ~0.16 bits/key.
    (len.saturating_mul(50)).div_ceil(49)
  };
  (bucket_count, slot_count)
}

fn check_duplicate(hash_li: &[u64]) -> Result<(), Error> {
  let mut sorted = hash_li.to_vec();
  sorted.sort_unstable();
  for pair in sorted.windows(2) {
    if pair[0] == pair[1] {
      return Err(Error::DuplicateKey);
    }
  }
  Ok(())
}

#[inline(always)]
fn bit_is_set(word_li: &[u64], slot: usize) -> bool {
  (word_li[slot >> 6] & (1u64 << (slot & 63))) != 0
}

#[inline(always)]
fn bit_set(word_li: &mut [u64], slot: usize) {
  word_li[slot >> 6] |= 1u64 << (slot & 63);
}

#[inline(always)]
fn bit_clear(word_li: &mut [u64], slot: usize) {
  word_li[slot >> 6] &= !(1u64 << (slot & 63));
}

/// Builds a PtrHash minimal perfect hash table for `hash_li`.
pub(crate) fn build_table(hash_li: &[u64]) -> Result<BuiltTable, Error> {
  let len = hash_li.len();
  if len == 0 {
    let remap = EliasFano::from_sorted(&[]).map_err(|_| Error::BuildFailed)?;
    return Ok(BuiltTable {
      len: 0,
      slot_count: 0,
      seed: 0,
      bucket_fn: BucketFn::new(0),
      pilot_li: Box::new([]),
      remap,
    });
  }
  if len == 1 {
    let remap = EliasFano::from_sorted(&[]).map_err(|_| Error::BuildFailed)?;
    return Ok(BuiltTable {
      len: 1,
      slot_count: 1,
      seed: 0,
      bucket_fn: BucketFn::new(0),
      pilot_li: Box::new([]),
      remap,
    });
  }

  check_duplicate(hash_li)?;

  let (bucket_count, slot_count) = choose_param(len);
  if bucket_count == 0 || bucket_count >= NONE_BUCKET as usize {
    return Err(Error::BuildFailed);
  }
  let bucket_fn = BucketFn::new(bucket_count as u64);

  for attempt in 0..MAX_SEED_ATTEMPT {
    let seed = if attempt == 0 {
      0
    } else {
      mix64((attempt as u64) ^ 0xA24B_AED4_963E_E407)
    };
    if let Some(built) = try_build_once(hash_li, bucket_count, slot_count, seed, bucket_fn)? {
      return Ok(built);
    }
  }

  Err(Error::BuildFailed)
}

fn group_and_sort_bucket(
  hash_li: &[u64],
  bucket_count: usize,
  seed: u64,
  bucket_fn: BucketFn,
) -> (Vec<usize>, Vec<u64>, Vec<usize>, usize) {
  let len = hash_li.len();
  let mut count_li = vec![0usize; bucket_count];
  let mut mixed_li = Vec::with_capacity(len);
  for &raw in hash_li {
    let h = mix64(raw ^ seed);
    let b = bucket_fn.bucket(h);
    count_li[b] += 1;
    mixed_li.push(h);
  }

  let mut start_li = vec![0usize; bucket_count + 1];
  let mut max_bucket_len = 0usize;
  for b in 0..bucket_count {
    let c = count_li[b];
    if c > max_bucket_len {
      max_bucket_len = c;
    }
    start_li[b + 1] = start_li[b] + c;
  }

  let mut cursor_li = start_li[..bucket_count].to_vec();
  let mut bucket_hash_li = vec![0u64; len];
  for h in mixed_li {
    let b = bucket_fn.bucket(h);
    let pos = cursor_li[b];
    bucket_hash_li[pos] = h;
    cursor_li[b] = pos + 1;
  }

  // Counting-sort buckets by descending size for O(bucket_count + max_bucket_len).
  let mut size_count_li = vec![0usize; max_bucket_len + 1];
  for &c in &count_li {
    size_count_li[c] += 1;
  }
  let mut size_offset_li = vec![0usize; max_bucket_len + 1];
  let mut acc = 0usize;
  for size in (1..=max_bucket_len).rev() {
    size_offset_li[size] = acc;
    acc += size_count_li[size];
  }
  let non_empty = acc;
  let mut order_li = vec![0usize; non_empty];
  for (b, &c) in count_li.iter().enumerate() {
    if c > 0 {
      let pos = size_offset_li[c];
      order_li[pos] = b;
      size_offset_li[c] = pos + 1;
    }
  }

  (start_li, bucket_hash_li, order_li, max_bucket_len)
}

#[inline]
fn find_free_pilot(bucket: &[u64], slot_count: u64, taken: &mut [u64]) -> Option<u8> {
  let chunk_end = (bucket.len() / 4) * 4;
  'pilot: for p in 0u16..256 {
    let pilot = p as u8;
    let mut i = 0usize;
    while i < chunk_end {
      let c0 = bit_is_set(taken, slot_of(bucket[i], pilot, slot_count));
      let c1 = bit_is_set(taken, slot_of(bucket[i + 1], pilot, slot_count));
      let c2 = bit_is_set(taken, slot_of(bucket[i + 2], pilot, slot_count));
      let c3 = bit_is_set(taken, slot_of(bucket[i + 3], pilot, slot_count));
      if c0 | c1 | c2 | c3 {
        continue 'pilot;
      }
      i += 4;
    }
    let mut blocked = false;
    for &h in &bucket[chunk_end..] {
      blocked |= bit_is_set(taken, slot_of(h, pilot, slot_count));
    }
    if blocked {
      continue 'pilot;
    }
    if try_take_pilot(bucket, pilot, slot_count, taken) {
      return Some(pilot);
    }
  }
  None
}

#[inline]
fn try_take_pilot(bucket: &[u64], pilot: u8, slot_count: u64, taken: &mut [u64]) -> bool {
  for (idx, &h) in bucket.iter().enumerate() {
    let slot = slot_of(h, pilot, slot_count);
    if bit_is_set(taken, slot) {
      for &prev_h in &bucket[..idx] {
        bit_clear(taken, slot_of(prev_h, pilot, slot_count));
      }
      return false;
    }
    bit_set(taken, slot);
  }
  true
}

#[inline]
fn has_self_collision(
  bucket: &[u64],
  pilot: u8,
  slot_count: u64,
  tmp_slot_li: &mut Vec<usize>,
) -> bool {
  tmp_slot_li.clear();
  for &h in bucket {
    tmp_slot_li.push(slot_of(h, pilot, slot_count));
  }
  tmp_slot_li.sort_unstable();
  tmp_slot_li.windows(2).any(|pair| pair[0] == pair[1])
}

fn try_build_once(
  hash_li: &[u64],
  bucket_count: usize,
  slot_count: usize,
  seed: u64,
  bucket_fn: BucketFn,
) -> Result<Option<BuiltTable>, Error> {
  let len = hash_li.len();
  let slot_count_u64 = slot_count as u64;
  let (start_li, bucket_hash_li, order_li, max_bucket_len) =
    group_and_sort_bucket(hash_li, bucket_count, seed, bucket_fn);

  let mut pilot_li = vec![0u8; bucket_count];
  let mut slot_owner_li = vec![NONE_BUCKET; slot_count];
  let mut taken = vec![0u64; slot_count.div_ceil(64)];
  let mut stack: BinaryHeap<(usize, usize)> = BinaryHeap::new();
  let mut tmp_slot_li = Vec::with_capacity(max_bucket_len);
  let mut recent_buf = [NONE_BUCKET; RECENT_CAP];
  let recent_len = (bucket_count / 4).min(RECENT_CAP);
  let max_eviction = slot_count.saturating_mul(10).max(1024);
  let mut rng = Rng::new(seed ^ (len as u64));

  for &new_b in &order_li {
    let new_len = start_li[new_b + 1] - start_li[new_b];
    stack.push((new_len, new_b));

    let recent = &mut recent_buf[..recent_len];
    recent.fill(NONE_BUCKET);
    let mut recent_idx = 0usize;
    if recent_len > 0 {
      recent[0] = new_b as u32;
    }

    let mut eviction = 0usize;
    while let Some((b_len, b)) = stack.pop() {
      let bucket = &bucket_hash_li[start_li[b]..start_li[b + 1]];

      // Fast path: find a collision-free pilot without evicting any bucket.
      if let Some(pilot) = find_free_pilot(bucket, slot_count_u64, &mut taken) {
        pilot_li[b] = pilot;
        for &h in bucket {
          slot_owner_li[slot_of(h, pilot, slot_count_u64)] = b as u32;
        }
        continue;
      }

      // Eviction path: pick the pilot with minimal squared colliding bucket sizes.
      let p0 = rng.next_u8();
      let mut best_score = usize::MAX;
      let mut best_pilot = 0u8;
      let mut found = false;
      let target_score = b_len.saturating_mul(b_len);

      'search: for delta in 0u16..256 {
        let pilot = p0.wrapping_add(delta as u8);
        let mut score = 0usize;
        for &h in bucket {
          let owner = slot_owner_li[slot_of(h, pilot, slot_count_u64)];
          if owner == NONE_BUCKET {
            continue;
          }
          if recent.contains(&owner) {
            continue 'search;
          }
          let owner_idx = owner as usize;
          let owner_len = start_li[owner_idx + 1] - start_li[owner_idx];
          score = score.saturating_add(owner_len.saturating_mul(owner_len));
          if score >= best_score {
            continue 'search;
          }
        }
        if !has_self_collision(bucket, pilot, slot_count_u64, &mut tmp_slot_li) {
          best_score = score;
          best_pilot = pilot;
          found = true;
          if score <= target_score {
            break;
          }
        }
      }

      if !found {
        return Ok(None);
      }

      pilot_li[b] = best_pilot;
      for &h in bucket {
        let slot = slot_of(h, best_pilot, slot_count_u64);
        let owner = slot_owner_li[slot];
        if owner != NONE_BUCKET {
          let evicted = owner as usize;
          let evicted_len = start_li[evicted + 1] - start_li[evicted];
          stack.push((evicted_len, evicted));
          eviction += 1;
          let evicted_pilot = pilot_li[evicted];
          let evicted_bucket = &bucket_hash_li[start_li[evicted]..start_li[evicted + 1]];
          for &eh in evicted_bucket {
            let eslot = slot_of(eh, evicted_pilot, slot_count_u64);
            slot_owner_li[eslot] = NONE_BUCKET;
            bit_clear(&mut taken, eslot);
          }
        }
        slot_owner_li[slot] = b as u32;
        bit_set(&mut taken, slot);
      }

      if eviction > max_eviction {
        return Ok(None);
      }

      if recent_len > 0 {
        recent_idx = (recent_idx + 1) % recent_len;
        recent[recent_idx] = b as u32;
      }
    }
  }

  let remap = build_remap(&slot_owner_li, len)?;
  Ok(Some(BuiltTable {
    len,
    slot_count: slot_count as u64,
    seed,
    bucket_fn,
    pilot_li: pilot_li.into_boxed_slice(),
    remap,
  }))
}

fn build_remap(slot_owner_li: &[u32], len: usize) -> Result<EliasFano, Error> {
  let last_overflow = slot_owner_li[len..]
    .iter()
    .rposition(|&owner| owner != NONE_BUCKET);
  let Some(last_rel) = last_overflow else {
    return EliasFano::from_sorted(&[]).map_err(|_| Error::BuildFailed);
  };

  let mut free_iter = slot_owner_li[..len]
    .iter()
    .enumerate()
    .filter_map(|(idx, &owner)| (owner == NONE_BUCKET).then_some(idx as u64));

  let mut remap_li = Vec::with_capacity(last_rel + 1);
  let mut last_val = 0u64;
  for &owner in &slot_owner_li[len..=len + last_rel] {
    if owner != NONE_BUCKET {
      last_val = free_iter.next().ok_or(Error::BuildFailed)?;
    }
    remap_li.push(last_val);
  }

  EliasFano::from_sorted(&remap_li).map_err(|_| Error::BuildFailed)
}
