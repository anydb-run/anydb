use core::{error::Error as StdError, hint::black_box};
use std::time::{Duration, Instant};

use memento_hash::{MementoHash, NodeId, NodeRing, ShardId};

const NODE_COUNT_LI: [u32; 3] = [16, 128, 1024];
const REMOVE_PCT_LI: [u32; 3] = [0, 10, 30];
const KEY_POOL_LEN: usize = 1024;
const SAMPLE_COUNT: usize = 15;
const WARMUP_DUR: Duration = Duration::from_millis(20);
const SAMPLE_TARGET_DUR: Duration = Duration::from_millis(12);

fn build_byte_keys() -> Vec<Vec<u8>> {
  (0..KEY_POOL_LEN)
    .map(|i| format!("tenant:{}:table:{}:key:{i:06}", i % 17, i % 53).into_bytes())
    .collect()
}

fn build_memento(node_count: u32, remove_pct: u32) -> Result<MementoHash, memento_hash::Error> {
  let mut engine = MementoHash::new(node_count)?;
  let remove_count = (node_count * remove_pct) / 100;
  // Remove evenly spaced interior slots to exercise replacement-table probes.
  for i in 0..remove_count {
    let slot = ((i * 7 + 1) % (node_count - 1)).min(node_count - 2);
    if engine.is_active(slot) {
      engine.remove_bucket(slot)?;
    } else {
      for cand in 0..node_count {
        if engine.is_active(cand) && engine.active_len() > 1 {
          engine.remove_bucket(cand)?;
          break;
        }
      }
    }
  }
  Ok(engine)
}

fn build_ring(node_count: u32, remove_pct: u32) -> Result<NodeRing, memento_hash::Error> {
  let node_li: Vec<NodeId> = (0..node_count)
    .map(|i| NodeId(u64::from(i) * 10 + 100))
    .collect();
  let mut ring = NodeRing::new(&node_li)?;
  let remove_count = (node_count * remove_pct) / 100;
  for i in 0..remove_count {
    let idx = ((i * 7 + 1) % (node_count - 1)) as usize;
    let candidate = node_li[idx];
    if ring.contains(candidate) {
      ring.remove_node(candidate)?;
    } else {
      for &node in &node_li {
        if ring.contains(node) && ring.node_count() > 1 {
          ring.remove_node(node)?;
          break;
        }
      }
    }
  }
  Ok(ring)
}

fn measure_ns_per_op<F>(mut op: F) -> (f64, f64, f64)
where
  F: FnMut(usize),
{
  let mut batch = 4096usize;
  let warm_start = Instant::now();
  while warm_start.elapsed() < WARMUP_DUR {
    let t0 = Instant::now();
    for i in 0..batch {
      op(i);
    }
    let dt = t0.elapsed();
    if dt < Duration::from_millis(2) && batch < (1 << 22) {
      batch *= 2;
    }
  }

  let probe_t0 = Instant::now();
  for i in 0..batch {
    op(i);
  }
  let probe_ns = probe_t0.elapsed().as_nanos() as f64;
  if probe_ns > 0.0 {
    let target_ns = SAMPLE_TARGET_DUR.as_nanos() as f64;
    let scaled = ((batch as f64) * (target_ns / probe_ns)) as usize;
    batch = scaled.clamp(1024, 1 << 22);
  }

  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);
  for _ in 0..SAMPLE_COUNT {
    let t0 = Instant::now();
    for i in 0..batch {
      op(i);
    }
    let elapsed_ns = t0.elapsed().as_nanos() as f64;
    sample_li.push(elapsed_ns / (batch as f64));
  }
  sample_li.sort_by(f64::total_cmp);
  let median = sample_li[sample_li.len() / 2];
  let p99_idx = ((sample_li.len() * 99) / 100).min(sample_li.len() - 1);
  let p99 = sample_li[p99_idx];
  let mops = if median > 0.0 { 1000.0 / median } else { 0.0 };
  (median, p99, mops)
}

fn main() -> Result<(), Box<dyn StdError>> {
  let key_li = build_byte_keys();
  let mask = KEY_POOL_LEN - 1;

  println!("memento_hash benchmark (median ns/op | p99 ns/op | M ops/s)");

  for &n in &NODE_COUNT_LI {
    for &pct in &REMOVE_PCT_LI {
      let engine = build_memento(n, pct)?;
      let ring = build_ring(n, pct)?;

      let (med, p99, mops) = measure_ns_per_op(|i| {
        let key = &key_li[i & mask];
        black_box(engine.bucket(black_box(key.as_slice())));
      });
      println!(
        "MementoHash::bucket      n={n:4} rm={pct:2}% : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
      );

      let (med, p99, mops) = measure_ns_per_op(|i| {
        let k = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        black_box(engine.bucket_u64(black_box(k)));
      });
      println!(
        "MementoHash::bucket_u64  n={n:4} rm={pct:2}% : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
      );

      let (med, p99, mops) = measure_ns_per_op(|i| {
        let key = &key_li[i & mask];
        black_box(ring.route_key(black_box(key.as_slice())));
      });
      println!(
        "NodeRing::route_key      n={n:4} rm={pct:2}% : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
      );

      let (med, p99, mops) = measure_ns_per_op(|i| {
        let shard = ShardId((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        black_box(ring.route_shard(black_box(shard)));
      });
      println!(
        "NodeRing::route_shard    n={n:4} rm={pct:2}% : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
      );
    }
  }

  let sample_node = NodeId(0x0123_4567_89AB_CDEF);
  let sample_shard = ShardId(0xDEAD_BEEF_CAFE_BABE);
  let (med, p99, mops) = measure_ns_per_op(|_| {
    let raw = icode::encode(black_box(&sample_node));
    let decoded = icode::decode::<NodeId>(black_box(&raw)).ok();
    black_box(decoded);
  });
  println!(
    "icode::roundtrip(NodeId)                 : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  let (med, p99, mops) = measure_ns_per_op(|_| {
    let raw = icode::encode(black_box(&sample_shard));
    let decoded = icode::decode::<ShardId>(black_box(&raw)).ok();
    black_box(decoded);
  });
  println!(
    "icode::roundtrip(ShardId)                : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  Ok(())
}
