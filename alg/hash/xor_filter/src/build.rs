use alloc::{boxed::Box, vec};

use crate::{
  Desc, Error, Result,
  filter::Fingerprint,
  hash::{hash_of_hash, mix_key, mod3, splitmix64},
  scratch::Scratch,
};

pub(crate) const MAX_KEYS: usize = 1_000_000_000;

/// Below this `n` the builder halves `seg_len` on the first attempt.
const HALVE_MAX_KEYS: usize = 1_000_000;
const RETRIES: usize = 1000;

/// Builds a Binary Fuse filter from distinct hash_li.
pub(crate) fn build<T: Fingerprint>(
  scratch: &mut Scratch,
  hash_li: &[u64],
) -> Result<(Desc, Box<[T]>)> {
  let n = hash_li.len();
  if n == 0 {
    return Ok((Desc::default(), Box::new([])));
  }
  if n > MAX_KEYS {
    return Err(Error::TooLarge);
  }
  debug_assert!(hash_li.windows(2).all(|w| w[0] < w[1]));

  let base = Desc::for_size(n)?;
  let base_seg_len = base.seg_len;
  let base_seg_len_mask = base.seg_len - 1;
  let base_seg_count = (base.seg_count_len / base_seg_len) as usize;
  let fp_len = base.fingerprint_len();

  let max_block_bits = (base_seg_count * 2 + 2)
    .next_power_of_two()
    .trailing_zeros()
    .max(1);
  scratch.prepare(fp_len, n, 1 << max_block_bits);
  let Scratch {
    alone,
    t2count,
    t2hash,
    used,
    reverse_h,
    reverse_order,
    start_pos,
    ..
  } = scratch;

  // The reference construction zero-initializes the fingerprint array; unused
  // slots stay zero. Every query still compares against a fingerprint derived
  // from its own hash, so the 2^-bits false-positive bound is unchanged.
  let mut fingerprint_li: Box<[T]> = vec![T::default(); fp_len].into_boxed_slice();
  let mut rng = 1u64;

  // Base layout; every fourth attempt halves the segment length for mid-size
  // key sets, where the extra segments can rescue peeling.
  let base_layout = (
    base_seg_len,
    base_seg_len_mask,
    base_seg_count,
    base.seg_count_len as usize,
  );

  for attempt in 0..RETRIES {
    let (seg_len, seg_len_mask, seg_count, seg_count_len) = match attempt % 4 {
      2 if n > 4 && n < HALVE_MAX_KEYS => (
        base_seg_len / 2,
        base_seg_len / 2 - 1,
        base_seg_count * 2 + 2,
        (base_seg_count * 2 + 2) * (base_seg_len / 2) as usize,
      ),
      _ => base_layout,
    };

    let block_bits = seg_count.next_power_of_two().trailing_zeros().max(1) as usize;
    let mask = (1usize << block_bits) - 1;
    let seed = splitmix64(&mut rng);

    for (i, pos) in start_pos[..1 << block_bits].iter_mut().enumerate() {
      *pos = ((i as u64 * n as u64) >> block_bits) as usize;
    }

    for &key in hash_li {
      let hash = mix_key(key, seed);
      let mut slot = (hash >> (64 - block_bits)) as usize;
      // SAFETY: start_pos and used are sized from the layout and n.
      unsafe {
        let mut pos = *start_pos.get_unchecked(slot);
        while *used.get_unchecked(pos) != 0 {
          slot = (slot + 1) & mask;
          pos = *start_pos.get_unchecked(slot);
        }
        *reverse_order.get_unchecked_mut(pos) = hash;
        *used.get_unchecked_mut(pos) = 1;
        *start_pos.get_unchecked_mut(slot) = pos + 1;
      }
    }

    let mut overflow = false;
    for &hash in &reverse_order[..n] {
      let (i0, i1, i2) = hash_of_hash(hash, seg_len, seg_len_mask, seg_count_len as u32);
      let (i0, i1, i2) = (i0 as usize, i1 as usize, i2 as usize);
      // SAFETY: every slot is below fp_len, see the descriptor invariants.
      unsafe {
        add_edge(t2count, t2hash, i0, i1, i2, hash);
        overflow |= *t2count.get_unchecked(i0) < 4
          || *t2count.get_unchecked(i1) < 4
          || *t2count.get_unchecked(i2) < 4;
      }
      if overflow {
        break;
      }
    }

    let mut peeled = 0usize;
    if !overflow {
      let mut queue = 0usize;
      for (i, &count) in t2count.iter().enumerate() {
        if count >> 2 == 1 {
          // SAFETY: at most fp_len slots enter the queue.
          unsafe { *alone.get_unchecked_mut(queue) = i as u32 };
          queue += 1;
        }
      }

      while queue > 0 {
        queue -= 1;
        // SAFETY: queue is a valid index into alone.
        let index = unsafe { *alone.get_unchecked(queue) as usize };
        // SAFETY: index came from the t2 arrays.
        unsafe {
          if *t2count.get_unchecked(index) >> 2 != 1 {
            continue;
          }
          let hash = *t2hash.get_unchecked(index);
          let found = *t2count.get_unchecked(index) & 3;
          *reverse_h.get_unchecked_mut(peeled) = found;
          *reverse_order.get_unchecked_mut(peeled) = hash;
          peeled += 1;

          let (i0, i1, i2) = hash_of_hash(hash, seg_len, seg_len_mask, seg_count_len as u32);
          let slots = [i0, i1, i2, i0, i1];
          for offset in [1u8, 2u8] {
            let other = *slots.get_unchecked((found + offset) as usize) as usize;
            if *t2count.get_unchecked(other) >> 2 == 2 {
              *alone.get_unchecked_mut(queue) = other as u32;
              queue += 1;
            }
            *t2count.get_unchecked_mut(other) = t2count.get_unchecked(other).wrapping_sub(4);
            *t2count.get_unchecked_mut(other) ^= mod3(found + offset);
            *t2hash.get_unchecked_mut(other) ^= hash;
          }
        }
      }

      if peeled == n {
        for i in (0..peeled).rev() {
          // SAFETY: the reverse stack holds exactly n entries.
          let hash = unsafe { *reverse_order.get_unchecked(i) };
          let fp = T::from_hash(hash);
          let (i0, i1, i2) = hash_of_hash(hash, seg_len, seg_len_mask, seg_count_len as u32);
          // SAFETY: `i < peeled == n` and `reverse_h` was written for `0..peeled`.
          let found = unsafe { *reverse_h.get_unchecked(i) as usize };
          let slots = [i0, i1, i2, i0, i1];
          // SAFETY: `found < 3` and every slot from `hash_of_hash` is below `fp_len`.
          unsafe {
            let a = *slots.get_unchecked(found) as usize;
            let b = *slots.get_unchecked(found + 1) as usize;
            let c = *slots.get_unchecked(found + 2) as usize;
            *fingerprint_li.get_unchecked_mut(a) =
              fp ^ *fingerprint_li.get_unchecked(b) ^ *fingerprint_li.get_unchecked(c);
          }
        }
        return Ok((
          Desc {
            seed,
            seg_len,
            seg_count_len: seg_count_len as u32,
          },
          fingerprint_li,
        ));
      }
    }

    // A failed attempt leaves partially filled counters; `reverse_order` is
    // rewritten by the next placement pass, so only the occupancy map and the
    // counters need resetting. The fingerprint array needs no reset: the
    // assignment loop runs only when peeling removed every edge, and then
    // completes, so a failed attempt never wrote a fingerprint.
    used[..n].fill(0);
    used[n] = 1;
    t2count.fill(0);
    t2hash.fill(0);
  }

  Err(Error::BuildFailed)
}

/// Adds one edge to the peeling counters.
#[inline(always)]
unsafe fn add_edge(
  t2count: &mut [u8],
  t2hash: &mut [u64],
  i0: usize,
  i1: usize,
  i2: usize,
  hash: u64,
) {
  // SAFETY: caller ensures `i0`, `i1`, and `i2` are in bounds for `t2count` and `t2hash`.
  unsafe {
    *t2count.get_unchecked_mut(i0) = t2count.get_unchecked(i0).wrapping_add(4);
    *t2count.get_unchecked_mut(i1) = t2count.get_unchecked(i1).wrapping_add(4);
    *t2count.get_unchecked_mut(i2) = t2count.get_unchecked(i2).wrapping_add(4);
    *t2count.get_unchecked_mut(i1) ^= 1;
    *t2count.get_unchecked_mut(i2) ^= 2;
    *t2hash.get_unchecked_mut(i0) ^= hash;
    *t2hash.get_unchecked_mut(i1) ^= hash;
    *t2hash.get_unchecked_mut(i2) ^= hash;
  }
}
