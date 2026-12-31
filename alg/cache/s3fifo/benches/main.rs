use core::{error::Error as StdError, hint::black_box};
use std::time::{Duration, Instant};

use s3fifo::S3Fifo;

const ZIPF_UNIVERSE: usize = 16_384;
const CACHE_CAP_ITEM: usize = 2_048;
const ITEM_WEIGHT: usize = 64;
const CACHE_MAX_BYTE: usize = CACHE_CAP_ITEM * ITEM_WEIGHT;
const TRACE_LEN: usize = 1 << 16;
const SAMPLE_COUNT: usize = 12;
const WARMUP_ROUND: usize = 2;

struct SplitMix64(u64);

impl SplitMix64 {
  fn next_u64(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }
}

fn build_zipf_cdf(n: usize, s: f64) -> Vec<f64> {
  let mut cdf = Vec::with_capacity(n);
  let mut sum = 0.0_f64;
  for i in 1..=n {
    sum += 1.0_f64 / (i as f64).powf(s);
    cdf.push(sum);
  }
  for v in &mut cdf {
    *v /= sum;
  }
  cdf
}

fn sample_zipf(cdf: &[f64], rng: &mut SplitMix64) -> u64 {
  let u = (rng.next_u64() >> 11) as f64 / ((1_u64 << 53) as f64);
  cdf.partition_point(|&c| c < u).min(cdf.len() - 1) as u64
}

fn build_zipf_trace(seed: u64) -> Vec<u64> {
  let cdf = build_zipf_cdf(ZIPF_UNIVERSE, 1.0);
  let mut rng = SplitMix64(seed);
  (0..TRACE_LEN)
    .map(|_| sample_zipf(&cdf, &mut rng))
    .collect()
}

fn build_scan_mixed_trace(seed: u64) -> Vec<(u64, bool)> {
  let cdf = build_zipf_cdf(ZIPF_UNIVERSE, 1.0);
  let mut rng = SplitMix64(seed);
  let mut scan_seq = 1_000_000_u64;
  (0..TRACE_LEN)
    .map(|_| {
      if (rng.next_u64() % 10) < 3 {
        scan_seq += 1;
        (scan_seq, true)
      } else {
        (sample_zipf(&cdf, &mut rng), false)
      }
    })
    .collect()
}

fn build_string_keys(count: usize) -> Vec<String> {
  (0..count)
    .map(|i| format!("tenant:01:region:us-west:block:{i:08}"))
    .collect()
}

fn summarize(sample_ns_li: &mut [f64]) -> (f64, f64, f64) {
  sample_ns_li.sort_by(f64::total_cmp);
  let median = sample_ns_li[sample_ns_li.len() / 2];
  let p99_idx = ((sample_ns_li.len() * 99) / 100).min(sample_ns_li.len() - 1);
  let p99 = sample_ns_li[p99_idx];
  let mops = if median > 0.0 { 1000.0 / median } else { 0.0 };
  (median, p99, mops)
}

fn bench_zipf_read_write(trace: &[u64]) {
  let mut hit = 0_usize;
  let mut total_get = 0_usize;
  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);

  for round in 0..(WARMUP_ROUND + SAMPLE_COUNT) {
    let mut cache = S3Fifo::new(CACHE_MAX_BYTE);
    for k in 0..CACHE_CAP_ITEM as u64 {
      cache.insert(k, k, ITEM_WEIGHT);
    }
    let mut round_hit = 0_usize;
    let mut round_get = 0_usize;
    let t0 = Instant::now();
    for (idx, &k) in trace.iter().enumerate() {
      if (idx & 3) == 0 {
        black_box(cache.insert(k, k, ITEM_WEIGHT));
      } else {
        round_get += 1;
        if let Some(v) = cache.get(&k) {
          round_hit += 1;
          black_box(*v);
        } else {
          black_box(cache.insert(k, k, ITEM_WEIGHT));
        }
      }
    }
    let dt = t0.elapsed();
    if round >= WARMUP_ROUND {
      hit = round_hit;
      total_get = round_get;
      sample_li.push(dt.as_nanos() as f64 / (trace.len() as f64));
    }
  }

  let (med, p99, mops) = summarize(&mut sample_li);
  let hit_rate = (hit as f64) * 100.0 / (total_get as f64);
  println!(
    "zipf_rw(u64)        : {med:6.2} ns/op | p99 {p99:6.2} ns | {mops:6.2} M ops/s | hit {hit_rate:5.2}%"
  );
}

fn bench_zipf_scan_mixed(trace: &[(u64, bool)]) {
  let mut zipf_hit = 0_usize;
  let mut zipf_get = 0_usize;
  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);

  for round in 0..(WARMUP_ROUND + SAMPLE_COUNT) {
    let mut cache = S3Fifo::new(CACHE_MAX_BYTE);
    for k in 0..CACHE_CAP_ITEM as u64 {
      cache.insert(k, k, ITEM_WEIGHT);
    }
    let mut round_hit = 0_usize;
    let mut round_get = 0_usize;
    let t0 = Instant::now();
    for &(k, is_scan) in trace {
      if is_scan {
        black_box(cache.insert(k, k, ITEM_WEIGHT));
      } else {
        round_get += 1;
        if let Some(v) = cache.get(&k) {
          round_hit += 1;
          black_box(*v);
        } else {
          black_box(cache.insert(k, k, ITEM_WEIGHT));
        }
      }
    }
    let dt = t0.elapsed();
    if round >= WARMUP_ROUND {
      zipf_hit = round_hit;
      zipf_get = round_get;
      sample_li.push(dt.as_nanos() as f64 / (trace.len() as f64));
    }
  }

  let (med, p99, mops) = summarize(&mut sample_li);
  let hit_rate = (zipf_hit as f64) * 100.0 / (zipf_get as f64);
  println!(
    "zipf_scan_mix(u64)  : {med:6.2} ns/op | p99 {p99:6.2} ns | {mops:6.2} M ops/s | zipf hit {hit_rate:5.2}%"
  );
}

fn bench_hot_get_u64() {
  let mut cache = S3Fifo::new(CACHE_MAX_BYTE);
  for k in 0..CACHE_CAP_ITEM as u64 {
    cache.insert(k, k, ITEM_WEIGHT);
  }
  let mask = (CACHE_CAP_ITEM - 1) as u64;
  let ops = 1_usize << 20;
  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);

  for round in 0..(WARMUP_ROUND + SAMPLE_COUNT) {
    let t0 = Instant::now();
    for i in 0..ops {
      let k = (i as u64) & mask;
      black_box(cache.get(black_box(&k)));
    }
    let dt = t0.elapsed();
    if round >= WARMUP_ROUND {
      sample_li.push(dt.as_nanos() as f64 / (ops as f64));
    }
  }

  let (med, p99, mops) = summarize(&mut sample_li);
  println!("hot_get(u64)        : {med:6.2} ns/op | p99 {p99:6.2} ns | {mops:6.2} M ops/s");
}

fn bench_insert_churn_string(key_li: &[String]) {
  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);

  for round in 0..(WARMUP_ROUND + SAMPLE_COUNT) {
    let mut cache = S3Fifo::new(CACHE_MAX_BYTE);
    let t0 = Instant::now();
    for (idx, k) in key_li.iter().enumerate() {
      black_box(cache.insert(k.clone(), idx as u64, ITEM_WEIGHT));
    }
    let dt = t0.elapsed();
    if round >= WARMUP_ROUND {
      sample_li.push(dt.as_nanos() as f64 / (key_li.len() as f64));
    }
  }

  let (med, p99, mops) = summarize(&mut sample_li);
  println!("insert_churn(String): {med:6.2} ns/op | p99 {p99:6.2} ns | {mops:6.2} M ops/s");
}

fn bench_zipf_string(key_li: &[String], trace: &[u64]) {
  let mut hit = 0_usize;
  let mut total_get = 0_usize;
  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);

  for round in 0..(WARMUP_ROUND + SAMPLE_COUNT) {
    let mut cache = S3Fifo::new(CACHE_MAX_BYTE);
    for (idx, k) in key_li.iter().take(CACHE_CAP_ITEM).enumerate() {
      cache.insert(k.clone(), idx as u64, ITEM_WEIGHT);
    }
    let mut round_hit = 0_usize;
    let mut round_get = 0_usize;
    let t0 = Instant::now();
    for (step, &id) in trace.iter().enumerate() {
      let k = &key_li[id as usize];
      if (step & 3) == 0 {
        black_box(cache.insert(k.clone(), id, ITEM_WEIGHT));
      } else {
        round_get += 1;
        if let Some(v) = cache.get(k) {
          round_hit += 1;
          black_box(*v);
        } else {
          black_box(cache.insert(k.clone(), id, ITEM_WEIGHT));
        }
      }
    }
    let dt = t0.elapsed();
    if round >= WARMUP_ROUND {
      hit = round_hit;
      total_get = round_get;
      sample_li.push(dt.as_nanos() as f64 / (trace.len() as f64));
    }
  }

  let (med, p99, mops) = summarize(&mut sample_li);
  let hit_rate = (hit as f64) * 100.0 / (total_get as f64);
  println!(
    "zipf_rw(String)     : {med:6.2} ns/op | p99 {p99:6.2} ns | {mops:6.2} M ops/s | hit {hit_rate:5.2}%"
  );
}

fn main() -> Result<(), Box<dyn StdError>> {
  let _warm = Duration::from_millis(1);
  let zipf_trace = build_zipf_trace(0xDEAD_BEEF_CAFE_BABE);
  let mix_trace = build_scan_mixed_trace(0x0123_4567_89AB_CDEF);
  let key_li = build_string_keys(ZIPF_UNIVERSE);

  println!(
    "s3fifo benchmark (cap_items={CACHE_CAP_ITEM}, weight={ITEM_WEIGHT}B, universe={ZIPF_UNIVERSE})"
  );
  bench_hot_get_u64();
  bench_zipf_read_write(&zipf_trace);
  bench_zipf_scan_mixed(&mix_trace);
  bench_insert_churn_string(&key_li);
  bench_zipf_string(&key_li, &zipf_trace);
  Ok(())
}
