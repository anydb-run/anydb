//! Instruction-count mirror of `benches/filter.rs` for the iai-callgrind gate
//! (doc/perf.md 3). Build sizes are trimmed from the criterion
//! [10k, 100k, 1M] to [10k, 100k] and the query filters from 1M to 100k keys
//! so the whole suite stays a few minutes under valgrind's ~50x slowdown.
//! The competitor implementations stay in: a dependency update that slows the
//! filter path must fail the gate too. The `Bf8Ref` case uses `Filter::as_ref`
//! (same `Ref::contains` path the criterion bench reconstructs).

use std::hint::black_box;

use iai_callgrind::{
  Callgrind, EventKind, LibraryBenchmarkConfig, library_benchmark, library_benchmark_group, main,
};
use xor_filter::{Bf8, Bf16};
use xorf::{BinaryFuse8, BinaryFuse16, Filter as XorfFilter};
use xorfilter::{Fuse8, Fuse16, NoHash};

/// Trimmed from the criterion 1M.
const QUERY_KEY_N: usize = 100_000;
const PROBE_N: usize = 100_000;
/// Instruction regressions above this percentage fail the gate (perf.md 3).
const IR_LIMIT: f64 = 3.0;
/// Build sizes mirrored from the criterion bench's trimmed set.
const SIZE_LI: [usize; 2] = [10_000, 100_000];

fn make_hashes(n: usize, seed: u64) -> Vec<u64> {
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

fn to_byte_key_li(hash_li: &[u64]) -> Vec<[u8; 8]> {
  hash_li.iter().map(|hash| hash.to_le_bytes()).collect()
}

/// Counts hits, keeping each probe opaque to the optimizer.
fn count<T>(hit: impl Fn(&T) -> bool, item_li: &[T]) -> usize {
  item_li.iter().filter(|&item| hit(black_box(item))).count()
}

/// Pre-hashed key set of one build size.
fn hash_set(n: usize) -> Vec<u64> {
  make_hashes(n, 1)
}

fn byte_set(n: usize) -> Vec<[u8; 8]> {
  to_byte_key_li(&make_hashes(n, 1))
}

#[library_benchmark]
#[bench::ikv_bf8_prehashed_10k(hash_set(SIZE_LI[0]))]
#[bench::ikv_bf8_prehashed_100k(hash_set(SIZE_LI[1]))]
fn bf8_prehashed_bench(hash_li: Vec<u64>) -> usize {
  Bf8::from_sorted_hashes(black_box(&hash_li)).unwrap().len()
}

#[library_benchmark]
#[bench::ikv_bf8_keys_10k(byte_set(SIZE_LI[0]))]
#[bench::ikv_bf8_keys_100k(byte_set(SIZE_LI[1]))]
fn bf8_keys_bench(byte_li: Vec<[u8; 8]>) -> usize {
  Bf8::from_keys(black_box(&byte_li)).unwrap().len()
}

#[library_benchmark]
#[bench::xorf_bf8_10k(hash_set(SIZE_LI[0]))]
#[bench::xorf_bf8_100k(hash_set(SIZE_LI[1]))]
fn xorf_bf8_bench(hash_li: Vec<u64>) -> usize {
  BinaryFuse8::try_from(black_box(hash_li.as_slice()))
    .unwrap()
    .len()
}

#[library_benchmark]
#[bench::xorfilter_fuse8_10k(hash_set(SIZE_LI[0]))]
#[bench::xorfilter_fuse8_100k(hash_set(SIZE_LI[1]))]
fn xorfilter_fuse8_bench(hash_li: Vec<u64>) -> usize {
  let mut filter = Fuse8::<NoHash>::new(hash_li.len() as u32);
  filter.build_keys(black_box(&hash_li)).unwrap();
  black_box(filter).finger_prints.len()
}

#[library_benchmark]
#[bench::ikv_bf16_100k(hash_set(SIZE_LI[1]))]
fn bf16_bench(hash_li: Vec<u64>) -> usize {
  Bf16::from_sorted_hashes(black_box(&hash_li)).unwrap().len()
}

#[library_benchmark]
#[bench::xorf_bf16_100k(hash_set(SIZE_LI[1]))]
fn xorf_bf16_bench(hash_li: Vec<u64>) -> usize {
  BinaryFuse16::try_from(black_box(hash_li.as_slice()))
    .unwrap()
    .len()
}

#[library_benchmark]
#[bench::xorfilter_fuse16_100k(hash_set(SIZE_LI[1]))]
fn xorfilter_fuse16_bench(hash_li: Vec<u64>) -> usize {
  let mut filter = Fuse16::<NoHash>::new(hash_li.len() as u32);
  filter.build_keys(black_box(&hash_li)).unwrap();
  black_box(filter).finger_prints.len()
}

/// Key set behind every query filter (one shared distribution).
fn query_key_li() -> Vec<u64> {
  make_hashes(QUERY_KEY_N, 3)
}

/// Hit probes: the first PROBE_N stored hashes.
fn hit_probe_li() -> Vec<u64> {
  query_key_li()[..PROBE_N].to_vec()
}

/// Miss probes: hashes proven absent from the key set.
fn miss_probe_li() -> Vec<u64> {
  let key_li = query_key_li();
  let mut probe_li = make_hashes(PROBE_N, 5);
  probe_li.retain(|hash| key_li.binary_search(hash).is_err());
  probe_li
}

fn probe_li(op: &str) -> Vec<u64> {
  match op {
    "hit" => hit_probe_li(),
    "miss" => miss_probe_li(),
    _ => unreachable!(),
  }
}

/// ikv_bf8 filter plus one probe list.
fn ours_fixture(op: &str) -> (Bf8, Vec<u64>) {
  let ours = Bf8::from_sorted_hashes(&query_key_li()).unwrap();
  (ours, probe_li(op))
}

/// Byte-key variant of the ikv_bf8 fixture.
fn ours_byte_fixture(op: &str) -> (Bf8, Vec<[u8; 8]>) {
  let ours = Bf8::from_sorted_hashes(&query_key_li()).unwrap();
  (ours, to_byte_key_li(&probe_li(op)))
}

/// xorf baseline filter plus one probe list.
fn xorf_fixture(op: &str) -> (BinaryFuse8, Vec<u64>) {
  let xorf = BinaryFuse8::try_from(query_key_li().as_slice()).unwrap();
  (xorf, probe_li(op))
}

/// xorfilter baseline filter plus one probe list.
fn fuse8_fixture(op: &str) -> (Fuse8<NoHash>, Vec<u64>) {
  let key_li = query_key_li();
  let mut fuse8 = Fuse8::<NoHash>::new(key_li.len() as u32);
  fuse8.build_keys(&key_li).unwrap();
  (fuse8, probe_li(op))
}

/// ikv_bf16 filter plus one probe list.
fn ours16_fixture(op: &str) -> (Bf16, Vec<u64>) {
  let ours16 = Bf16::from_sorted_hashes(&query_key_li()).unwrap();
  (ours16, probe_li(op))
}

/// xorf bf16 baseline filter plus one probe list.
fn xorf16_fixture(op: &str) -> (BinaryFuse16, Vec<u64>) {
  let xorf16 = BinaryFuse16::try_from(query_key_li().as_slice()).unwrap();
  (xorf16, probe_li(op))
}

/// xorfilter bf16 baseline filter plus one probe list.
fn fuse16_fixture(op: &str) -> (Fuse16<NoHash>, Vec<u64>) {
  let key_li = query_key_li();
  let mut fuse16 = Fuse16::<NoHash>::new(key_li.len() as u32);
  fuse16.build_keys(&key_li).unwrap();
  (fuse16, probe_li(op))
}

#[library_benchmark]
#[bench::hit(ours_fixture("hit"))]
#[bench::miss(ours_fixture("miss"))]
fn bf8_prehashed_query_bench(fixture: (Bf8, Vec<u64>)) -> usize {
  let (ours, probe_li) = fixture;
  count(|hash| ours.contains(*hash), black_box(&probe_li))
}

#[library_benchmark]
#[bench::hit(ours_byte_fixture("hit"))]
#[bench::miss(ours_byte_fixture("miss"))]
fn bf8_keys_query_bench(fixture: (Bf8, Vec<[u8; 8]>)) -> usize {
  let (ours, probe_li) = fixture;
  count(|key| ours.contains_key(key), black_box(&probe_li))
}

#[library_benchmark]
#[bench::hit(ours_fixture("hit"))]
#[bench::miss(ours_fixture("miss"))]
fn bf8_ref_query_bench(fixture: (Bf8, Vec<u64>)) -> usize {
  let (ours, probe_li) = fixture;
  let view = ours.as_ref();
  count(|hash| view.contains(*hash), black_box(&probe_li))
}

#[library_benchmark]
#[bench::hit(ours_fixture("hit"))]
#[bench::miss(ours_fixture("miss"))]
fn bf8_batch4_query_bench(fixture: (Bf8, Vec<u64>)) -> usize {
  let (ours, probe_li) = fixture;
  let mut out = vec![false; probe_li.len()];
  ours.contains_batch(black_box(&probe_li), &mut out);
  count(|hit| *hit, &out)
}

#[library_benchmark]
#[bench::hit(xorf_fixture("hit"))]
#[bench::miss(xorf_fixture("miss"))]
fn xorf_bf8_query_bench(fixture: (BinaryFuse8, Vec<u64>)) -> usize {
  let (xorf, probe_li) = fixture;
  count(|hash| xorf.contains(hash), black_box(&probe_li))
}

#[library_benchmark]
#[bench::hit(fuse8_fixture("hit"))]
#[bench::miss(fuse8_fixture("miss"))]
fn xorfilter_fuse8_query_bench(fixture: (Fuse8<NoHash>, Vec<u64>)) -> usize {
  let (fuse8, probe_li) = fixture;
  count(|hash| fuse8.contains_key(*hash), black_box(&probe_li))
}

#[library_benchmark]
#[bench::hit(ours16_fixture("hit"))]
#[bench::miss(ours16_fixture("miss"))]
fn bf16_query_bench(fixture: (Bf16, Vec<u64>)) -> usize {
  let (ours16, probe_li) = fixture;
  count(|hash| ours16.contains(*hash), black_box(&probe_li))
}

#[library_benchmark]
#[bench::hit(xorf16_fixture("hit"))]
#[bench::miss(xorf16_fixture("miss"))]
fn xorf_bf16_query_bench(fixture: (BinaryFuse16, Vec<u64>)) -> usize {
  let (xorf16, probe_li) = fixture;
  count(|hash| xorf16.contains(hash), black_box(&probe_li))
}

#[library_benchmark]
#[bench::hit(fuse16_fixture("hit"))]
#[bench::miss(fuse16_fixture("miss"))]
fn xorfilter_fuse16_query_bench(fixture: (Fuse16<NoHash>, Vec<u64>)) -> usize {
  let (fuse16, probe_li) = fixture;
  count(|hash| fuse16.contains_key(*hash), black_box(&probe_li))
}

library_benchmark_group!(
  name = build;
  benchmarks =
    bf8_prehashed_bench,
    bf8_keys_bench,
    xorf_bf8_bench,
    xorfilter_fuse8_bench,
    bf16_bench,
    xorf_bf16_bench,
    xorfilter_fuse16_bench
);
library_benchmark_group!(
  name = query;
  benchmarks =
    bf8_prehashed_query_bench,
    bf8_keys_query_bench,
    bf8_ref_query_bench,
    bf8_batch4_query_bench,
    xorf_bf8_query_bench,
    xorfilter_fuse8_query_bench,
    bf16_query_bench,
    xorf_bf16_query_bench,
    xorfilter_fuse16_query_bench
);

main!(
  config = LibraryBenchmarkConfig::default()
    .tool(Callgrind::default().soft_limits([(EventKind::Ir, IR_LIMIT)]));
  library_benchmark_groups = build, query
);
