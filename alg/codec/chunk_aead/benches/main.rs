use std::{hint::black_box, time::Instant};

use chunk_aead::{
  AeadAlg, ChunkCfg, ChunkCoalescer, DEFAULT_CHUNK_PLAIN_LEN, Error, KeyWrapper, LocalKeyWrapper,
  open_chunked_all, seal_chunked_into,
};

fn bench_container(alg: AeadAlg, label: &str, payload: &[u8], iters: u32) -> Result<(), Error> {
  let key = [0x4bu8; 32];
  let aad = b"bench-aad-context";
  let mut sealed = Vec::with_capacity(payload.len() + 1024);
  let mut plain = Vec::with_capacity(payload.len());

  let mb = (payload.len() as f64 * f64::from(iters)) / (1024.0 * 1024.0);

  let t_seal = Instant::now();
  for _ in 0..iters {
    sealed.clear();
    seal_chunked_into(
      alg,
      DEFAULT_CHUNK_PLAIN_LEN,
      &key,
      aad,
      black_box(payload),
      &mut sealed,
    )?;
    black_box(&sealed);
  }
  let dt_seal = t_seal.elapsed();

  let t_open = Instant::now();
  for _ in 0..iters {
    plain.clear();
    open_chunked_all(&key, aad, black_box(&sealed), &mut plain)?;
    black_box(&plain);
  }
  let dt_open = t_open.elapsed();

  println!(
    "[{label}] seal={:.1} MiB/s ({dt_seal:?}) open={:.1} MiB/s ({dt_open:?})",
    mb / dt_seal.as_secs_f64(),
    mb / dt_open.as_secs_f64(),
  );
  Ok(())
}

fn bench_coalescer(payload: &[u8], iters: u32) -> Result<(), Error> {
  let key = [0x7eu8; 32];
  let aad = b"coalesce-bench";
  let cfg = ChunkCfg::default();
  let mb = (payload.len() as f64 * f64::from(iters)) / (1024.0 * 1024.0);

  let t0 = Instant::now();
  for _ in 0..iters {
    let mut co = ChunkCoalescer::new(cfg, Some((&key, aad)), payload.len() as u64)?;
    for chunk in payload.chunks(128 * 1024) {
      co.push_owned_chunk(chunk.to_vec())?;
      while co.pump_pending()? {
        while let Some(block) = co.pop_ready_chunk() {
          black_box(block);
        }
      }
    }
    co.finish()?;
    while let Some(block) = co.pop_ready_chunk() {
      black_box(block);
    }
    black_box(co.into_stats());
  }
  let dt = t0.elapsed();
  println!(
    "[coalescer-1MiB] {:.1} MiB/s ({dt:?})",
    mb / dt.as_secs_f64()
  );
  Ok(())
}

fn bench_hkdf_wrap(iters: u32) -> Result<(), Error> {
  let master = [0x91u8; 32];
  let dek = [0x33u8; 32];
  let aad = b"bucket=7/object=key";
  let wrapper = LocalKeyWrapper::new(AeadAlg::Aes256Gcm, 1, master)?;

  let t0 = Instant::now();
  for _ in 0..iters {
    let env = wrapper.wrap_dek(aad, black_box(&dek))?;
    let unwrapped = wrapper.unwrap_dek(aad, black_box(&env))?;
    black_box(unwrapped);
  }
  let dt = t0.elapsed();
  println!("[hkdf-wrap+unwrap x{iters}] {dt:?}");
  Ok(())
}

fn main() -> Result<(), Error> {
  let payload_256k = vec![0x3du8; 256 * 1024];
  let stream_1m = vec![0x5au8; 1024 * 1024];

  bench_container(AeadAlg::Aes256Gcm, "aes256gcm-256KiB", &payload_256k, 500)?;
  bench_container(
    AeadAlg::ChaCha20Poly1305,
    "chacha20poly1305-256KiB",
    &payload_256k,
    500,
  )?;
  bench_coalescer(&stream_1m, 100)?;
  bench_hkdf_wrap(2_000)?;
  Ok(())
}
