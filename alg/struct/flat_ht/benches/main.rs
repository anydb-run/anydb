use std::{hint::black_box, time::Instant};

use flat_ht::{FlatGroupTable, FlatMultiMap};

fn splitmix(x: u64) -> u64 {
  let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

fn main() {
  let n = 100_000u64;
  let hash_li: Vec<Option<u64>> = (0..n).map(|i| Some(splitmix(i))).collect();
  let query_li: Vec<u64> = (0..n).map(|i| splitmix((i * 7) % n)).collect();

  let t0 = Instant::now();
  let mut map = FlatMultiMap::new(n as usize);
  map.push_many(&hash_li).expect("push");
  let build_elapsed = t0.elapsed();

  let mut hit = 0usize;
  let t1 = Instant::now();
  for &h in &query_li {
    if map.lookup(black_box(h)).is_some() {
      hit += 1;
    }
  }
  let probe_elapsed = t1.elapsed();

  let mut gtab = FlatGroupTable::new(n as usize);
  let t2 = Instant::now();
  for &h in &query_li {
    black_box(
      gtab
        .find_or_insert(black_box(h), |_| false)
        .expect("insert"),
    );
  }
  let group_elapsed = t2.elapsed();

  println!(
    "n={n} hit={hit}: multi_build={build_elapsed:?} multi_probe={probe_elapsed:?} group_insert={group_elapsed:?}"
  );
}
