use std::{hint::black_box, time::Duration};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use xor_filter::{Bf8, Bf8Ref, Bf16, FastLocalBloom, Ribbon};
use xorf::{BinaryFuse8, BinaryFuse16, Filter as XorfFilter};
use xorfilter::{Fuse8, Fuse16, NoHash};

const BUILD_SIZE_LI: [usize; 3] = [10_000, 100_000, 1_000_000];
const QUERY_KEY_N: usize = 1_000_000;
const PROBE_N: usize = 100_000;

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

fn to_byte_key_li(hash_li: &[u64]) -> Vec<[u8; 8]> {
  hash_li.iter().map(|hash| hash.to_le_bytes()).collect()
}

/// Counts hits, keeping each probe opaque to the optimizer.
fn count<T>(hit: impl Fn(&T) -> bool, item_li: &[T]) -> usize {
  item_li.iter().filter(|&item| hit(black_box(item))).count()
}

/// False-positive rate of `contains` over probes absent from `key_li`.
fn fpr_of(contains: impl Fn(u64) -> bool, key_li: &[u64], probe_li: &[u64]) -> f64 {
  let mut fp = 0usize;
  let mut tested = 0usize;
  for &probe in probe_li {
    if key_li.binary_search(&probe).is_err() {
      tested += 1;
      fp += contains(probe) as usize;
    }
  }
  fp as f64 / tested as f64
}

fn bench_build(c: &mut Criterion) {
  let mut group = c.benchmark_group("build");
  group.sample_size(10);
  group.measurement_time(Duration::from_secs(5));

  for &n in &BUILD_SIZE_LI {
    let key_li = make_hash_li(n, 1);
    let byte_li = to_byte_key_li(&key_li);
    group.throughput(Throughput::Elements(key_li.len() as u64));

    group.bench_with_input(
      BenchmarkId::new("ikv_bf8_prehashed", n),
      &key_li,
      |b, hash_li| {
        b.iter(|| black_box(Bf8::from_sorted_hashes(black_box(hash_li)).unwrap()));
      },
    );
    group.bench_with_input(
      BenchmarkId::new("ikv_bf8_keys", n),
      &byte_li,
      |b, byte_li| {
        b.iter(|| black_box(Bf8::from_keys(black_box(byte_li)).unwrap()));
      },
    );
    group.bench_with_input(
      BenchmarkId::new("ikv_fast_bloom", n),
      &key_li,
      |b, hash_li| {
        b.iter(|| black_box(FastLocalBloom::try_from_hashes(black_box(hash_li)).unwrap()));
      },
    );
    group.bench_with_input(BenchmarkId::new("ikv_ribbon", n), &key_li, |b, hash_li| {
      b.iter(|| black_box(Ribbon::try_from_hashes(black_box(hash_li)).unwrap()));
    });
    group.bench_with_input(BenchmarkId::new("xorf_bf8", n), &key_li, |b, hash_li| {
      b.iter(|| black_box(BinaryFuse8::try_from(black_box(hash_li.as_slice())).ok()));
    });
    group.bench_with_input(
      BenchmarkId::new("xorfilter_fuse8", n),
      &key_li,
      |b, hash_li| {
        b.iter(|| {
          let mut filter = Fuse8::<NoHash>::new(hash_li.len() as u32);
          filter.build_keys(black_box(hash_li)).ok();
          black_box(filter)
        });
      },
    );
  }

  let key_li = make_hash_li(BUILD_SIZE_LI[1], 1);
  group.throughput(Throughput::Elements(key_li.len() as u64));
  group.bench_with_input(
    BenchmarkId::new("ikv_bf16", key_li.len()),
    &key_li,
    |b, hash_li| {
      b.iter(|| black_box(Bf16::from_sorted_hashes(black_box(hash_li)).unwrap()));
    },
  );
  group.bench_with_input(
    BenchmarkId::new("xorf_bf16", key_li.len()),
    &key_li,
    |b, hash_li| {
      b.iter(|| black_box(BinaryFuse16::try_from(black_box(hash_li.as_slice())).ok()));
    },
  );
  group.bench_with_input(
    BenchmarkId::new("xorfilter_fuse16", key_li.len()),
    &key_li,
    |b, hash_li| {
      b.iter(|| {
        let mut filter = Fuse16::<NoHash>::new(hash_li.len() as u32);
        filter.build_keys(black_box(hash_li)).ok();
        black_box(filter)
      });
    },
  );

  group.finish();
}

fn bench_query(c: &mut Criterion) {
  let key_li = make_hash_li(QUERY_KEY_N, 3);
  let byte_li = to_byte_key_li(&key_li);
  let mut probe_li = make_hash_li(PROBE_N, 5);
  probe_li.retain(|hash| key_li.binary_search(hash).is_err());
  let probe_byte_li = to_byte_key_li(&probe_li);

  let flash = FastLocalBloom::try_from_hashes(&key_li).unwrap();
  let ribbon = Ribbon::try_from_hashes(&key_li).unwrap();
  let ours = Bf8::from_sorted_hashes(&key_li).unwrap();
  let ours_desc = ours.desc();
  let ours_ref = Bf8Ref::from_parts(
    ours.len() as u32,
    ours_desc.seed,
    ours_desc.seg_len,
    ours_desc.seg_count_len,
    ours.fingerprint_li(),
  )
  .unwrap();
  let xorf = BinaryFuse8::try_from(key_li.as_slice()).unwrap();
  let mut fuse8 = Fuse8::<NoHash>::new(key_li.len() as u32);
  fuse8.build_keys(&key_li).unwrap();

  let ours16 = Bf16::from_sorted_hashes(&key_li).unwrap();
  let xorf16 = BinaryFuse16::try_from(key_li.as_slice()).unwrap();
  let mut fuse16 = Fuse16::<NoHash>::new(key_li.len() as u32);
  fuse16.build_keys(&key_li).unwrap();

  let hit_hash_li = &key_li[..PROBE_N];
  let hit_byte_li = &byte_li[..PROBE_N];

  println!(
    "fpr bf8={:.4}% fast_bloom={:.4}% ribbon={:.4}%",
    fpr_of(|h| ours.contains(h), &key_li, &probe_li) * 100.0,
    fpr_of(|h| flash.contains(h), &key_li, &probe_li) * 100.0,
    fpr_of(|h| ribbon.contains(h), &key_li, &probe_li) * 100.0,
  );
  println!(
    "bits/key bf8={:.2} fast_bloom={:.2} ribbon={:.2}",
    ours.bits_per_key(),
    flash.bits_per_key(key_li.len()),
    ribbon.bits_per_key(),
  );

  let mut group = c.benchmark_group("query_hit");
  group.sample_size(20);
  group.throughput(Throughput::Elements(PROBE_N as u64));
  group.bench_function("ikv_bf8_prehashed", |b| {
    b.iter(|| count(|hash| ours.contains(*hash), black_box(hit_hash_li)))
  });
  group.bench_function("ikv_bf8_keys", |b| {
    b.iter(|| count(|key| ours.contains_key(key), black_box(hit_byte_li)))
  });
  group.bench_function("ikv_bf8_ref", |b| {
    b.iter(|| count(|hash| ours_ref.contains(*hash), black_box(hit_hash_li)))
  });
  group.bench_function("ikv_fast_bloom", |b| {
    b.iter(|| count(|hash| flash.contains(*hash), black_box(hit_hash_li)))
  });
  group.bench_function("ikv_ribbon", |b| {
    b.iter(|| count(|hash| ribbon.contains(*hash), black_box(hit_hash_li)))
  });
  group.bench_function("ikv_bf8_batch4", |b| {
    let mut out = vec![false; hit_hash_li.len()];
    b.iter(|| {
      ours.contains_batch(black_box(hit_hash_li), &mut out);
      black_box(&out);
    });
  });
  group.bench_function("xorf_bf8", |b| {
    b.iter(|| count(|hash| xorf.contains(hash), black_box(hit_hash_li)))
  });
  group.bench_function("xorfilter_fuse8", |b| {
    b.iter(|| count(|hash| fuse8.contains_key(*hash), black_box(hit_hash_li)))
  });
  group.bench_function("ikv_bf16", |b| {
    b.iter(|| count(|hash| ours16.contains(*hash), black_box(hit_hash_li)))
  });
  group.bench_function("xorf_bf16", |b| {
    b.iter(|| count(|hash| xorf16.contains(hash), black_box(hit_hash_li)))
  });
  group.bench_function("xorfilter_fuse16", |b| {
    b.iter(|| count(|hash| fuse16.contains_key(*hash), black_box(hit_hash_li)))
  });
  group.finish();

  let mut group = c.benchmark_group("query_miss");
  group.sample_size(20);
  group.throughput(Throughput::Elements(probe_li.len() as u64));
  group.bench_function("ikv_bf8_prehashed", |b| {
    b.iter(|| count(|hash| ours.contains(*hash), black_box(&probe_li)))
  });
  group.bench_function("ikv_bf8_keys", |b| {
    b.iter(|| count(|key| ours.contains_key(key), black_box(&probe_byte_li)))
  });
  group.bench_function("ikv_bf8_ref", |b| {
    b.iter(|| count(|hash| ours_ref.contains(*hash), black_box(&probe_li)))
  });
  group.bench_function("ikv_fast_bloom", |b| {
    b.iter(|| count(|hash| flash.contains(*hash), black_box(&probe_li)))
  });
  group.bench_function("ikv_ribbon", |b| {
    b.iter(|| count(|hash| ribbon.contains(*hash), black_box(&probe_li)))
  });
  group.bench_function("ikv_bf8_batch4", |b| {
    let mut out = vec![false; probe_li.len()];
    b.iter(|| {
      ours.contains_batch(black_box(&probe_li), &mut out);
      black_box(&out);
    });
  });
  group.bench_function("xorf_bf8", |b| {
    b.iter(|| count(|hash| xorf.contains(hash), black_box(&probe_li)))
  });
  group.bench_function("xorfilter_fuse8", |b| {
    b.iter(|| count(|hash| fuse8.contains_key(*hash), black_box(&probe_li)))
  });
  group.bench_function("ikv_bf16", |b| {
    b.iter(|| count(|hash| ours16.contains(*hash), black_box(&probe_li)))
  });
  group.bench_function("xorf_bf16", |b| {
    b.iter(|| count(|hash| xorf16.contains(hash), black_box(&probe_li)))
  });
  group.bench_function("xorfilter_fuse16", |b| {
    b.iter(|| count(|hash| fuse16.contains_key(*hash), black_box(&probe_li)))
  });
  group.finish();
}

criterion_group!(benches, bench_build, bench_query);
criterion_main!(benches);
