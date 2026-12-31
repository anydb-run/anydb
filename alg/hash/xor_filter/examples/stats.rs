//! Prints memory and false-positive statistics for the filters we compare.
//!
//! Run with `cargo run -p xorf --example stats --release`.

use std::env::args;

use xor_filter::{Bf8, Bf16};
use xorf::{BinaryFuse8, BinaryFuse16, Filter as XorfFilter};
use xorfilter::{Fuse8, Fuse16, NoHash};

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

struct Row {
  name: &'static str,
  bits_per_key: f64,
  byte_n: usize,
  false_positive_n: usize,
}

fn miss_probe_li(key_li: &[u64], n: usize) -> Vec<u64> {
  let mut probe_li = make_hashes(n, 0xC0FF_EE00);
  probe_li.retain(|hash| key_li.binary_search(hash).is_err());
  probe_li
}

fn main() {
  let tsv = args().any(|arg| arg == "--tsv");
  for &n in &[10_000usize, 100_000, 1_000_000] {
    let key_li = make_hashes(n, 1);
    let probe_li = miss_probe_li(&key_li, 100_000);
    let mut row_li = Vec::new();

    let bf8 = Bf8::from_sorted_hashes(&key_li).unwrap();
    row_li.push(Row {
      name: "ikv Bf8",
      bits_per_key: bf8.bits_per_key(),
      byte_n: bf8.bytes(),
      false_positive_n: probe_li.iter().filter(|&&hash| bf8.contains(hash)).count(),
    });

    let bf16 = Bf16::from_sorted_hashes(&key_li).unwrap();
    row_li.push(Row {
      name: "ikv Bf16",
      bits_per_key: bf16.bits_per_key(),
      byte_n: bf16.bytes(),
      false_positive_n: probe_li.iter().filter(|&&hash| bf16.contains(hash)).count(),
    });

    let xf8 = BinaryFuse8::try_from(key_li.as_slice()).unwrap();
    row_li.push(Row {
      name: "xorf BinaryFuse8",
      bits_per_key: (xf8.fingerprints.len() * 8) as f64 / key_li.len() as f64,
      byte_n: xf8.fingerprints.len(),
      false_positive_n: probe_li.iter().filter(|&&hash| xf8.contains(&hash)).count(),
    });

    let xf16 = BinaryFuse16::try_from(key_li.as_slice()).unwrap();
    row_li.push(Row {
      name: "xorf BinaryFuse16",
      bits_per_key: (xf16.fingerprints.len() * 16) as f64 / key_li.len() as f64,
      byte_n: xf16.fingerprints.len() * 2,
      false_positive_n: probe_li
        .iter()
        .filter(|&&hash| xf16.contains(&hash))
        .count(),
    });

    let mut fuse8 = Fuse8::<NoHash>::new(key_li.len() as u32);
    fuse8.build_keys(&key_li).unwrap();
    row_li.push(Row {
      name: "xorfilter-rs Fuse8",
      bits_per_key: (fuse8.size_of() * 8) as f64 / key_li.len() as f64,
      byte_n: fuse8.size_of(),
      false_positive_n: probe_li
        .iter()
        .filter(|&&hash| fuse8.contains_key(hash))
        .count(),
    });

    let mut fuse16 = Fuse16::<NoHash>::new(key_li.len() as u32);
    fuse16.build_keys(&key_li).unwrap();
    row_li.push(Row {
      name: "xorfilter-rs Fuse16",
      bits_per_key: (fuse16.size_of() * 8) as f64 / key_li.len() as f64,
      byte_n: fuse16.size_of(),
      false_positive_n: probe_li
        .iter()
        .filter(|&&hash| fuse16.contains_key(hash))
        .count(),
    });

    if tsv {
      for row in &row_li {
        println!(
          "{n}\t{}\t{:.4}\t{}\t{:.6}",
          row.name,
          row.bits_per_key,
          row.byte_n,
          row.false_positive_n as f64 / probe_li.len() as f64
        );
      }
      continue;
    }

    println!("\nkeys = {n}, miss probes = {}", probe_li.len());
    println!(
      "{:<22} {:>12} {:>12} {:>12}",
      "filter", "bits/key", "bytes", "fp rate"
    );
    for row in row_li {
      println!(
        "{:<22} {:>12.3} {:>12} {:>12.5}",
        row.name,
        row.bits_per_key,
        row.byte_n,
        row.false_positive_n as f64 / probe_li.len() as f64
      );
    }
  }
}
