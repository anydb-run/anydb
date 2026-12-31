use std::{hint::black_box, time::Instant};

use xor_filter::{
  BLOCK_BYTES, Bf8, FastLocalBloom, FastLocalBloomRef, LocalDesc, Ribbon, RibbonRef,
};

const KEY_N: usize = 262_144;
const QUERY_N: usize = 100_000;
const ROUND_N: usize = 20;

fn make_hash_li(n: usize, seed: u64) -> Vec<u64> {
  let mut buf = [0u8; 16];
  buf[..8].copy_from_slice(&seed.to_le_bytes());
  let mut hash_li: Vec<u64> = (0..n)
    .map(|i| {
      buf[8..].copy_from_slice(&(i as u64).to_le_bytes());
      ihash::hash64(&buf)
    })
    .collect();
  hash_li.sort_unstable();
  hash_li.dedup();
  hash_li
}

fn bloom_scalar_contains(desc: LocalDesc, data: &[u8], hash: u64) -> bool {
  let probe = desc.probe(hash);
  let at = probe.byte_off as usize;
  let Some(block) = data.get(at..at + BLOCK_BYTES) else {
    return false;
  };
  let (word_li, _) = block.as_chunks::<8>();
  probe.bit_li.iter().all(|&bit| {
    let word = u64::from_le_bytes(word_li[(bit >> 6) as usize]);
    (word >> (bit & 63)) & 1 == 1
  })
}

fn ribbon_scalar_contains(view: RibbonRef<'_>, hash: u64) -> bool {
  let desc = view.desc();
  if desc.slot_n == 0 {
    return false;
  }
  let probe = desc.probe(hash);
  let data = view.as_bytes();
  let bits = desc.bits as usize;
  let mut acc = 0u8;
  let mut rest = probe.coeff;
  if bits == 8 {
    while rest != 0 {
      let col = probe.start as usize + rest.trailing_zeros() as usize;
      if let Some(&b) = data.get(col) {
        acc ^= b;
      }
      rest &= rest - 1;
    }
    return acc == probe.result;
  }
  while rest != 0 {
    let col = probe.start as usize + rest.trailing_zeros() as usize;
    let at = col * bits;
    let byte = at >> 3;
    let shift = at & 7;
    if let Some(&lo) = data.get(byte) {
      let hi = data.get(byte + 1).copied().unwrap_or(0);
      acc ^= ((u16::from(lo) | (u16::from(hi) << 8)) >> shift) as u8;
    }
    rest &= rest - 1;
  }
  let mask = (1u8 << desc.bits) - 1;
  (acc & mask) == probe.result
}

fn bench_mqps(name: &str, query_n: usize, mut run: impl FnMut() -> usize) {
  let mut sink = 0usize;
  for _ in 0..3 {
    sink ^= black_box(run());
  }
  let start = Instant::now();
  for _ in 0..ROUND_N {
    sink ^= black_box(run());
  }
  let elapsed = start.elapsed().as_secs_f64();
  let total = (query_n * ROUND_N) as f64;
  let mqps = total / elapsed / 1e6;
  println!("{name:<30} {mqps:9.2} M query/s  (sink={sink})");
}

fn count_bloom_scalar(view: FastLocalBloomRef<'_>, query_li: &[u64]) -> usize {
  let desc = view.desc();
  let data = view.as_bytes();
  query_li
    .iter()
    .filter(|&&h| bloom_scalar_contains(desc, data, black_box(h)))
    .count()
}

fn count_ribbon_scalar(view: RibbonRef<'_>, query_li: &[u64]) -> usize {
  query_li
    .iter()
    .filter(|&&h| ribbon_scalar_contains(view, black_box(h)))
    .count()
}

fn main() {
  let key_li = make_hash_li(KEY_N, 3);
  let mut miss_li = make_hash_li(QUERY_N, 5);
  miss_li.retain(|h| key_li.binary_search(h).is_err());
  let hit_li = &key_li[..QUERY_N];

  let bloom = FastLocalBloom::try_from_hashes(&key_li).unwrap();
  let ribbon7 = Ribbon::try_from_hashes_with_bits(&key_li, 7).unwrap();
  let ribbon8 = Ribbon::try_from_hashes_with_bits(&key_li, 8).unwrap();
  let bf8 = Bf8::from_sorted_hashes(&key_li).unwrap();

  // Deterministic parity checks before timing.
  let bloom_view = bloom.as_ref();
  let r7_view = ribbon7.as_ref();
  let r8_view = ribbon8.as_ref();
  let mut out = vec![false; QUERY_N.max(miss_li.len())];

  for query_li in [hit_li, miss_li.as_slice()] {
    let n = query_li.len();
    bloom_view.contains_batch(query_li, &mut out[..n]);
    for (i, &h) in query_li.iter().enumerate() {
      let s = bloom_scalar_contains(bloom_view.desc(), bloom_view.as_bytes(), h);
      assert_eq!(bloom_view.contains(h), s, "bloom contains parity at {i}");
      assert_eq!(out[i], s, "bloom batch parity at {i}");
    }

    r7_view.contains_batch(query_li, &mut out[..n]);
    for (i, &h) in query_li.iter().enumerate() {
      let s = ribbon_scalar_contains(r7_view, h);
      assert_eq!(r7_view.contains(h), s, "ribbon7 contains parity at {i}");
      assert_eq!(out[i], s, "ribbon7 batch parity at {i}");
    }

    r8_view.contains_batch(query_li, &mut out[..n]);
    for (i, &h) in query_li.iter().enumerate() {
      let s = ribbon_scalar_contains(r8_view, h);
      assert_eq!(r8_view.contains(h), s, "ribbon8 contains parity at {i}");
      assert_eq!(out[i], s, "ribbon8 batch parity at {i}");
    }

    bf8.contains_batch(query_li, &mut out[..n]);
    for (i, &h) in query_li.iter().enumerate() {
      assert_eq!(out[i], bf8.contains(h), "bf8 batch parity at {i}");
    }
  }
  println!("parity: ok (keys={}, queries={})", key_li.len(), QUERY_N);

  for (tag, query_li) in [("hit", hit_li), ("miss", miss_li.as_slice())] {
    let n = query_li.len();
    let mut batch_out = vec![false; n];
    println!("--- {tag} ({n} queries) ---");

    bench_mqps(&format!("fast_bloom_{tag}_scalar"), n, || {
      count_bloom_scalar(bloom_view, black_box(query_li))
    });
    bench_mqps(&format!("fast_bloom_{tag}_simd"), n, || {
      query_li
        .iter()
        .filter(|&&h| bloom_view.contains(black_box(h)))
        .count()
    });
    bench_mqps(&format!("fast_bloom_{tag}_batch"), n, || {
      bloom_view.contains_batch(black_box(query_li), &mut batch_out);
      batch_out.iter().filter(|&&b| b).count()
    });

    bench_mqps(&format!("ribbon7_{tag}_scalar"), n, || {
      count_ribbon_scalar(r7_view, black_box(query_li))
    });
    bench_mqps(&format!("ribbon7_{tag}_simd"), n, || {
      query_li
        .iter()
        .filter(|&&h| r7_view.contains(black_box(h)))
        .count()
    });
    bench_mqps(&format!("ribbon7_{tag}_batch"), n, || {
      r7_view.contains_batch(black_box(query_li), &mut batch_out);
      batch_out.iter().filter(|&&b| b).count()
    });

    bench_mqps(&format!("ribbon8_{tag}_scalar"), n, || {
      count_ribbon_scalar(r8_view, black_box(query_li))
    });
    bench_mqps(&format!("ribbon8_{tag}_simd"), n, || {
      query_li
        .iter()
        .filter(|&&h| r8_view.contains(black_box(h)))
        .count()
    });
    bench_mqps(&format!("ribbon8_{tag}_batch"), n, || {
      r8_view.contains_batch(black_box(query_li), &mut batch_out);
      batch_out.iter().filter(|&&b| b).count()
    });

    bench_mqps(&format!("bf8_{tag}_scalar"), n, || {
      query_li
        .iter()
        .filter(|&&h| bf8.contains(black_box(h)))
        .count()
    });
    bench_mqps(&format!("bf8_{tag}_batch"), n, || {
      bf8.contains_batch(black_box(query_li), &mut batch_out);
      batch_out.iter().filter(|&&b| b).count()
    });
  }
}
