//! Microbenchmarks for `hio_cache` (`RegionCache` and `HybridCache`).

use core::hint::black_box;
use std::{
  env, fs,
  io::{self, Error as IoError, Write},
  path::PathBuf,
  process,
  rc::Rc,
  time::Instant,
};

use hio_cache::{
  AlwaysAdmit, BlockKey, BlockKind, CacheHint, HybridCache, HybridCfg, RangeLoader, RegionCache,
  RegionCfg, WritePolicy,
};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

#[derive(Clone)]
struct BenchLoader {
  data: Rc<Vec<u8>>,
}

impl RangeLoader for BenchLoader {
  type Err = IoError;

  async fn range_read(&self, _key: &[u8], off: u64, len: usize) -> Result<Vec<u8>, Self::Err> {
    let start = off as usize;
    Ok(self.data[start..start + len].to_vec())
  }
}

fn temp_path(tag: &str) -> PathBuf {
  let p = env::temp_dir().join(format!("hio-cache-bench-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&p);
  p
}

fn bench_mem_hit_rc_vs_clone(out: &mut impl Write) -> io::Result<()> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let payload = vec![0x5au8; 16_384];
    let loader = BenchLoader {
      data: Rc::new(payload),
    };
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new("/bench_mem", 2, 64 * 1024),
    )
    .await
    .expect("disk");
    let cache = HybridCache::new(1024 * 1024, disk, loader);
    let key = BlockKey {
      shard_id: 1,
      obj_id: 1,
      block_off: 0,
      block_len: 16_384,
      block_kind: BlockKind::Data,
    };
    let _ = cache.fetch_block_rc(b"obj", key).await.expect("warm");

    let iters = 100_000usize;
    // Owned Vec clone hit (old behavior).
    let start = Instant::now();
    for _ in 0..iters {
      let v = cache.fetch_block(b"obj", key).await.expect("vec hit");
      black_box(v.len());
    }
    let vec_elapsed = start.elapsed();

    // Zero-copy Rc<[u8]> hit (new Foyer-aligned behavior).
    let start = Instant::now();
    for _ in 0..iters {
      let rc = cache.fetch_block_rc(b"obj", key).await.expect("rc hit");
      black_box(rc.len());
    }
    let rc_elapsed = start.elapsed();

    writeln!(
      out,
      "hybrid_mem_hit_16k: iters={iters} vec_clone_ns/op={:.2} rc_zero_copy_ns/op={:.2}",
      vec_elapsed.as_nanos() as f64 / iters as f64,
      rc_elapsed.as_nanos() as f64 / iters as f64
    )
  })
}

fn bench_region_write_batching_and_single_read(out: &mut impl Write) -> io::Result<()> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let val = vec![0x3cu8; 4096];
    let entries = 64usize;

    // 1. Unbuffered immediate flush per put (`write_buf_byte = 0`).
    let unbuf_dir = temp_path("unbuf");
    let unbuf_cache = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(&unbuf_dir, 4, 512 * 1024)
        .with_direct(false)
        .with_write_buf_byte(0),
    )
    .await
    .expect("open unbuf");
    let start = Instant::now();
    for i in 0..entries {
      let k = format!("key-{i:04}");
      unbuf_cache
        .put(k.as_bytes(), &val)
        .await
        .expect("put unbuf");
    }
    let unbuf_put_elapsed = start.elapsed();

    // 2. Foyer-aligned batched write buffer (`write_buf_byte = 64 KiB` + flush, same mode).
    let batch_dir = temp_path("batch");
    let batch_cache = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(&batch_dir, 4, 512 * 1024)
        .with_direct(false)
        .with_write_buf_byte(64 * 1024),
    )
    .await
    .expect("open batch");
    let start = Instant::now();
    for i in 0..entries {
      let k = format!("key-{i:04}");
      batch_cache
        .put(k.as_bytes(), &val)
        .await
        .expect("put batch");
    }
    batch_cache.flush().await.expect("flush batch");
    let batch_put_elapsed = start.elapsed();

    // 3. Direct + FixedBufPool batched path.
    let direct_dir = temp_path("direct");
    let direct_cache = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(&direct_dir, 4, 512 * 1024).with_write_buf_byte(64 * 1024),
    )
    .await
    .expect("open direct");
    let start = Instant::now();
    for i in 0..entries {
      let k = format!("key-{i:04}");
      direct_cache
        .put(k.as_bytes(), &val)
        .await
        .expect("put direct");
    }
    direct_cache.flush().await.expect("flush direct");
    let direct_put_elapsed = start.elapsed();

    // 4. Legacy baseline: open + 2 reads (hdr + body) + close per lookup.
    let reads = 10_000usize;
    let r0_path = batch_dir.join("region_0000.acache");
    let legacy_start = Instant::now();
    for _ in 0..reads {
      let f = hio_fs::OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .open(&r0_path)
        .await
        .expect("legacy open");
      let (r1, hdr) = f.read_exact_at(vec![0u8; 24], 20).await;
      r1.expect("legacy hdr");
      black_box(&hdr);
      let (r2, body) = f.read_exact_at(vec![0u8; 8 + 4096], 44).await;
      r2.expect("legacy body");
      black_box(body.len());
      f.close().await.expect("legacy close");
    }
    let legacy_get_elapsed = legacy_start.elapsed();

    // 5. Foyer-aligned 1-read `get_rc` with resident fd + `frame_len` index.
    let start = Instant::now();
    for i in 0..reads {
      let idx = i % entries;
      let k = format!("key-{idx:04}");
      let got = batch_cache
        .get_rc(k.as_bytes())
        .await
        .expect("get_rc")
        .expect("hit");
      black_box(got.len());
    }
    let get_elapsed = start.elapsed();

    writeln!(
      out,
      "region_put_4k_x{entries}: unbuffered_ms={:.3} batched_ms={:.3} direct_fixed_ms={:.3}",
      unbuf_put_elapsed.as_secs_f64() * 1000.0,
      batch_put_elapsed.as_secs_f64() * 1000.0,
      direct_put_elapsed.as_secs_f64() * 1000.0
    )?;
    writeln!(
      out,
      "region_get_4k: iters={reads} legacy_open_2read_close_ns/op={:.2} resident_1read_rc_ns/op={:.2}",
      legacy_get_elapsed.as_nanos() as f64 / reads as f64,
      get_elapsed.as_nanos() as f64 / reads as f64
    )
  })
}

fn bench_hybrid_write_on_eviction_and_low_bypass(out: &mut impl Write) -> io::Result<()> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let payload = vec![0x99u8; 256 * 4096];
    let loader = BenchLoader {
      data: Rc::new(payload),
    };

    // WriteOnEviction read loop (never blocks reads on disk.put().await).
    let d1 = RegionCache::open(Rc::clone(&driver), RegionCfg::new("/h_evict", 2, 1024 * 1024))
      .await
      .expect("d1");
    let c_evict = HybridCache::with_cfg(
      HybridCfg::new(64 * 4096).with_write_policy(WritePolicy::WriteOnEviction),
      d1,
      loader.clone(),
      Rc::new(AlwaysAdmit),
    );
    let ops = 256u64;
    let start = Instant::now();
    for i in 0..ops {
      let key = BlockKey {
        shard_id: 1,
        obj_id: 1,
        block_off: i * 4096,
        block_len: 4096,
        block_kind: BlockKind::Data,
      };
      let got = c_evict.fetch_block_rc(b"obj", key).await.expect("fetch");
      black_box(got.len());
    }
    let evict_elapsed = start.elapsed();

    // Hot working set + LowBypass scan preservation.
    let d2 = RegionCache::open(Rc::clone(&driver), RegionCfg::new("/h_bypass", 2, 1024 * 1024))
      .await
      .expect("d2");
    let c_hot = HybridCache::new(16 * 4096, d2, loader);
    for i in 0..16u64 {
      let key = BlockKey {
        shard_id: 2,
        obj_id: 1,
        block_off: i * 4096,
        block_len: 4096,
        block_kind: BlockKind::Meta,
      };
      let _ = c_hot
        .fetch_block_rc_with(b"hot", key, CacheHint::MetaHigh)
        .await
        .expect("warm hot");
    }
    for i in 16..128u64 {
      let scan = BlockKey {
        shard_id: 2,
        obj_id: 2,
        block_off: i * 4096,
        block_len: 4096,
        block_kind: BlockKind::Data,
      };
      let _ = c_hot
        .fetch_block_rc_with(b"scan", scan, CacheHint::LowBypass)
        .await
        .expect("bypass scan");
    }
    let before_obj = c_hot.stats().obj_fetch;
    for i in 0..16u64 {
      let key = BlockKey {
        shard_id: 2,
        obj_id: 1,
        block_off: i * 4096,
        block_len: 4096,
        block_kind: BlockKind::Meta,
      };
      let _ = c_hot.fetch_block_rc(b"hot", key).await.expect("hot check");
    }
    let hot_retained = c_hot.stats().obj_fetch == before_obj;

    writeln!(
      out,
      "hybrid_write_on_eviction_scan: ops={ops} total_ms={:.3} us/op={:.2} hot_retained_after_bypass={hot_retained}",
      evict_elapsed.as_secs_f64() * 1000.0,
      evict_elapsed.as_nanos() as f64 / (ops as f64 * 1000.0)
    )
  })
}

fn main() -> io::Result<()> {
  let stdout = io::stdout();
  let mut out = stdout.lock();
  writeln!(out, "=== hio_cache benchmark ===")?;
  bench_mem_hit_rc_vs_clone(&mut out)?;
  bench_region_write_batching_and_single_read(&mut out)?;
  bench_hybrid_write_on_eviction_and_low_bypass(&mut out)?;
  Ok(())
}
