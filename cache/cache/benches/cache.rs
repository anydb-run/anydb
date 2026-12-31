//! Microbenchmarks for `hio_cache` (`RegionCache` and `HybridCache`).
//!
//! Every path below lives inside the in-memory `MockDriver` filesystem, so a run
//! neither creates nor deletes files on the host.

use core::hint::black_box;
use std::{
  fmt,
  io::{self, Error as IoError, ErrorKind, Write},
  path::Path,
  rc::Rc,
  time::Instant,
};

use hio_buf::{ALIGN_4K, io_align};
use hio_cache::{
  AdmissionPicker, AlwaysAdmit, BATCH_HDR_LEN, BATCH_MAGIC, BlockKey, BlockKind, CacheBytes,
  CacheHint, ENTRY_HDR_LEN, ENTRY_MAGIC, HybridCache, HybridCfg, HybridLoadErr, REGION_HDR_LEN,
  REGION_MAGIC, RegionCache, RegionCfg, WritePolicy,
};
use hio_exec::{Executor, cold_pin};
use hio_fs::OpenOpt;
use hio_mock::MockDriver;
use hio_trait::{DriverCfg, FsExtDriver};

// Region roots inside the in-memory `MockDriver` filesystem.
const BENCH_MEM_DIR: &str = "/bench_mem";
const BENCH_UNBUF_DIR: &str = "/bench_unbuf";
const BENCH_BATCH_DIR: &str = "/bench_batch";
const BENCH_DIRECT_DIR: &str = "/bench_direct";
const HYBRID_EVICT_DIR: &str = "/h_evict";
const HYBRID_BYPASS_DIR: &str = "/h_bypass";

/// Surfaces a cache-layer failure through `io::Result` instead of aborting the run.
fn cache_err<E: fmt::Display>(err: E) -> IoError {
  IoError::other(err.to_string())
}

/// Guards a fixture read against silent layout drift by checking the leading magic.
fn ensure_magic(raw: &[u8], magic: &[u8; 4], label: &str) -> io::Result<()> {
  if raw.starts_with(magic) {
    return Ok(());
  }
  Err(IoError::new(
    ErrorKind::InvalidData,
    format!("legacy baseline read a {label} with an unexpected magic"),
  ))
}

/// Key of entry `idx`; the legacy baseline derives its read lengths from this real key.
fn bench_key(idx: usize) -> String {
  format!("key-{idx:04}")
}

#[derive(Clone)]
struct BenchLoader {
  data: Rc<Vec<u8>>,
}

impl BenchLoader {
  async fn fetch_block_rc<D: FsExtDriver, A: AdmissionPicker>(
    &self,
    cache: &HybridCache<D, A>,
    key: BlockKey,
    hint: CacheHint,
  ) -> Result<CacheBytes, HybridLoadErr> {
    cache
      .get_or_load_with(key, hint, || async {
        let start = key.block_off as usize;
        let len = key.block_len as usize;
        Ok(CacheBytes::Slice(Rc::from(&self.data[start..start + len])))
      })
      .await
  }
}

fn bench_mem_hit_rc_vs_clone(out: &mut impl Write) -> io::Result<()> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.try_block_on(cold_pin(|| async move {
    let payload = vec![0x5au8; 16_384];
    let loader = BenchLoader {
      data: Rc::new(payload),
    };
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(BENCH_MEM_DIR, 2, 64 * 1024),
    )
    .await
    .map_err(cache_err)?;
    let cache = HybridCache::new(1024 * 1024, disk);
    let key = BlockKey {
      shard_id: 1,
      obj_id: 1,
      block_off: 0,
      block_len: 16_384,
      block_kind: BlockKind::Data,
    };
    loader
      .fetch_block_rc(&cache, key, CacheHint::Normal)
      .await
      .map_err(cache_err)?;

    // Heap-allocating Vec<u8> copy hit.
    let iters = 100_000usize;
    let start = Instant::now();
    for _ in 0..iters {
      let rc = loader
        .fetch_block_rc(&cache, key, CacheHint::Normal)
        .await
        .map_err(cache_err)?;
      black_box(rc.to_vec());
    }
    let vec_elapsed = start.elapsed();

    // Zero-copy Rc<[u8]> hit.
    let start = Instant::now();
    for _ in 0..iters {
      let rc = loader
        .fetch_block_rc(&cache, key, CacheHint::Normal)
        .await
        .map_err(cache_err)?;
      black_box((rc.as_ptr(), rc.len()));
    }
    let rc_elapsed = start.elapsed();

    writeln!(
      out,
      "hybrid_mem_hit_16k: iters={iters} vec_clone_ns/op={:.2} rc_zero_copy_ns/op={:.2}",
      vec_elapsed.as_nanos() as f64 / iters as f64,
      rc_elapsed.as_nanos() as f64 / iters as f64
    )?;
    Ok(())
  }))?
}

fn bench_region_write_batching_and_single_read(out: &mut impl Write) -> io::Result<()> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.try_block_on(cold_pin(|| async move {
    let val = vec![0x3cu8; 4096];
    let entries = 64usize;

    // 1. Unbuffered immediate flush per put (`write_buf_byte = 0`).
    let unbuf_cache = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(BENCH_UNBUF_DIR, 4, 512 * 1024)
        .with_direct(false)
        .with_write_buf_byte(0),
    )
    .await
    .map_err(cache_err)?;
    let start = Instant::now();
    for i in 0..entries {
      let k = bench_key(i);
      unbuf_cache
        .put(k.as_bytes(), &val)
        .await
        .map_err(cache_err)?;
    }
    let unbuf_put_elapsed = start.elapsed();

    // 2. Foyer-aligned batched write buffer (`write_buf_byte = 64 KiB` + flush, same mode).
    let batch_cache = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(BENCH_BATCH_DIR, 4, 512 * 1024)
        .with_direct(false)
        .with_write_buf_byte(64 * 1024),
    )
    .await
    .map_err(cache_err)?;
    let start = Instant::now();
    for i in 0..entries {
      let k = bench_key(i);
      batch_cache
        .put(k.as_bytes(), &val)
        .await
        .map_err(cache_err)?;
    }
    batch_cache.flush().await.map_err(cache_err)?;
    let batch_put_elapsed = start.elapsed();

    // 3. Batched path with the default `direct = true` request. The mock driver reports
    // no fixed buffers, so `FixedBufPool` stays off and transfers keep the ordinary form.
    let direct_cache = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(BENCH_DIRECT_DIR, 4, 512 * 1024).with_write_buf_byte(64 * 1024),
    )
    .await
    .map_err(cache_err)?;
    let start = Instant::now();
    for i in 0..entries {
      let k = bench_key(i);
      direct_cache
        .put(k.as_bytes(), &val)
        .await
        .map_err(cache_err)?;
    }
    direct_cache.flush().await.map_err(cache_err)?;
    let direct_put_elapsed = start.elapsed();

    // 4. Legacy baseline: open + 2 reads (entry hdr + body) + close per lookup.
    // The offsets follow the live v3 layout: one `align`-sized sector-0 superblock (the
    // same value `RegionCache::open` derives), then `BatchHdr`, then the first `EntryHdr`,
    // then the real key bytes, then the value.
    let reads = 10_000usize;
    let r0_path = Path::new(BENCH_BATCH_DIR).join("region_0000.acache");
    let first_key = bench_key(0);
    let align = io_align().max(ALIGN_4K);
    let batch_off = align as u64;
    let hdr_off = batch_off + BATCH_HDR_LEN as u64;
    let body_off = hdr_off + ENTRY_HDR_LEN as u64;
    let body_len = first_key.len() + val.len();

    // Pin the derived offsets to the live v3 layout before timing: sector 0 must hold the
    // region superblock and the first batch header must start right after it.
    {
      let f = OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .open(&r0_path)
        .await?;
      let (res, sector) = f.read_exact_at(vec![0u8; REGION_HDR_LEN], 0).await;
      res?;
      ensure_magic(&sector, &REGION_MAGIC, "region superblock")?;
      let (res, batch_hdr) = f.read_exact_at(vec![0u8; BATCH_HDR_LEN], batch_off).await;
      res?;
      ensure_magic(&batch_hdr, &BATCH_MAGIC, "batch header")?;
      f.close().await?;
    }

    let mut last_hdr = Vec::new();
    let mut last_body = Vec::new();
    let legacy_start = Instant::now();
    for _ in 0..reads {
      let f = OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .open(&r0_path)
        .await?;
      let (res, hdr) = f.read_exact_at(vec![0u8; ENTRY_HDR_LEN], hdr_off).await;
      res?;
      black_box(&hdr);
      let (res, body) = f.read_exact_at(vec![0u8; body_len], body_off).await;
      res?;
      black_box(body.len());
      f.close().await?;
      last_hdr = hdr;
      last_body = body;
    }
    let legacy_get_elapsed = legacy_start.elapsed();

    // Guard the derived offsets against a silent layout drift: the header read by the
    // timed loop must carry the entry magic and the body must equal the first key and
    // value exactly as written.
    ensure_magic(&last_hdr, &ENTRY_MAGIC, "entry header")?;
    let mut written = first_key.into_bytes();
    written.extend_from_slice(&val);
    if last_body != written {
      return Err(IoError::new(
        ErrorKind::InvalidData,
        "legacy baseline read a first entry payload that differs from the written bytes",
      ));
    }

    // 5. Foyer-aligned 1-read `get_rc` with resident fd + `frame_len` index.
    let start = Instant::now();
    for i in 0..reads {
      let idx = i % entries;
      let k = bench_key(idx);
      let got = batch_cache
        .get_rc(k.as_bytes())
        .await
        .map_err(cache_err)?
        .ok_or_else(|| IoError::new(ErrorKind::NotFound, "get_rc missed a flushed key"))?;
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
    )?;
    Ok(())
  }))?
}

fn bench_hybrid_write_on_eviction_and_low_bypass(out: &mut impl Write) -> io::Result<()> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.try_block_on(cold_pin(|| async move {
    let payload = vec![0x99u8; 256 * 4096];
    let loader = BenchLoader {
      data: Rc::new(payload),
    };

    // WriteOnEviction read loop (never blocks reads on disk.put().await).
    let d1 = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(HYBRID_EVICT_DIR, 2, 1024 * 1024),
    )
    .await
    .map_err(cache_err)?;
    let c_evict = HybridCache::with_cfg(
      HybridCfg::new(64 * 4096).with_write_policy(WritePolicy::WriteOnEviction),
      d1,
      AlwaysAdmit,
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
      let got = loader
        .fetch_block_rc(&c_evict, key, CacheHint::Normal)
        .await
        .map_err(cache_err)?;
      black_box(got.len());
    }
    let evict_elapsed = start.elapsed();

    // Hot working set + LowBypass scan preservation.
    let d2 = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(HYBRID_BYPASS_DIR, 2, 1024 * 1024),
    )
    .await
    .map_err(cache_err)?;
    let c_hot = HybridCache::new(16 * 4096, d2);
    for i in 0..16u64 {
      let key = BlockKey {
        shard_id: 2,
        obj_id: 1,
        block_off: i * 4096,
        block_len: 4096,
        block_kind: BlockKind::Meta,
      };
      loader
        .fetch_block_rc(&c_hot, key, CacheHint::MetaHigh)
        .await
        .map_err(cache_err)?;
    }
    for i in 16..128u64 {
      let scan = BlockKey {
        shard_id: 2,
        obj_id: 2,
        block_off: i * 4096,
        block_len: 4096,
        block_kind: BlockKind::Data,
      };
      loader
        .fetch_block_rc(&c_hot, scan, CacheHint::LowBypass)
        .await
        .map_err(cache_err)?;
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
      loader
        .fetch_block_rc(&c_hot, key, CacheHint::Normal)
        .await
        .map_err(cache_err)?;
    }
    let hot_retained = c_hot.stats().obj_fetch == before_obj;

    writeln!(
      out,
      "hybrid_write_on_eviction_scan: ops={ops} total_ms={:.3} us/op={:.2} hot_retained_after_bypass={hot_retained}",
      evict_elapsed.as_secs_f64() * 1000.0,
      evict_elapsed.as_nanos() as f64 / (ops as f64 * 1000.0)
    )?;
    Ok(())
  }))?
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
