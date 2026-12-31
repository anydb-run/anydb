use std::{hint::black_box, time::Instant};

use fsst_str::Compressor;

fn build_dataset(count: usize) -> Vec<Vec<u8>> {
  let tenant_li = ["acme", "globex", "initech", "umbrella", "soylent", "hooli"];
  let region_li = ["us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"];
  let path_li = [
    "users", "orders", "invoices", "events", "sessions", "metrics",
  ];
  let action_li = ["profile", "settings", "items", "summary", "export", "audit"];

  (0..count)
    .map(|i| {
      let tenant = tenant_li[i % tenant_li.len()];
      let region = region_li[(i / 6) % region_li.len()];
      let path = path_li[(i / 24) % path_li.len()];
      let action = action_li[(i / 144) % action_li.len()];
      match i % 3 {
        0 => format!(
          "https://api.example.com/v2/tenants/{tenant}/{region}/{path}/{id:08}/{action}?limit=50",
          id = i.wrapping_mul(131)
        ),
        1 => format!(
          "/srv/storage/{region}/cluster/node_{node:02}/tenant/{tenant}/{path}/part_{part:04}.dat",
          node = i % 16,
          part = i % 512
        ),
        _ => format!(
          "tenant:{tenant}:region:{region}:schema:public:table:{path}:action:{action}:id:{id:010}",
          id = i.wrapping_mul(977)
        ),
      }
      .into_bytes()
    })
    .collect()
}

fn fnv1a_step(mut hash: u64, data: &[u8]) -> u64 {
  for &b in data {
    hash ^= b as u64;
    hash = hash.wrapping_mul(0x0100_0000_01B3);
  }
  hash
}

fn main() {
  let dataset_li = build_dataset(4096);
  let raw_total: usize = dataset_li.iter().map(Vec::len).sum();

  let train_iter = 20usize;
  let t_train = Instant::now();
  let mut comp = Compressor::train(&dataset_li);
  for _ in 1..train_iter {
    comp = black_box(Compressor::train(black_box(&dataset_li)));
  }
  let train_ms = t_train.elapsed().as_secs_f64() * 1000.0 / train_iter as f64;
  let dec = comp.decompressor();

  let mut enc_li: Vec<Vec<u8>> = Vec::with_capacity(dataset_li.len());
  let mut buf = Vec::new();
  for item in &dataset_li {
    comp.compress(item, &mut buf);
    enc_li.push(buf.clone());
  }
  let enc_total: usize = enc_li.iter().map(Vec::len).sum();
  let ratio = enc_total as f64 / raw_total as f64;

  let round_count = 50usize;
  let t_comp = Instant::now();
  for _ in 0..round_count {
    for item in &dataset_li {
      comp.compress(black_box(item), &mut buf);
      black_box(&buf);
    }
  }
  let comp_ns = t_comp.elapsed().as_secs_f64() * 1e9;
  let comp_mb_s = (raw_total as f64 * round_count as f64) / (comp_ns / 1e9) / (1024.0 * 1024.0);

  let mut out_simd = Vec::new();
  let t_simd = Instant::now();
  let mut simd_hash = 0xCBF2_9CE4_8422_2325u64;
  for r in 0..round_count {
    for enc in &enc_li {
      dec.decompress(black_box(enc), &mut out_simd).expect("simd");
      if r == 0 {
        simd_hash = fnv1a_step(simd_hash, &out_simd);
      }
      black_box(&out_simd);
    }
  }
  let simd_ns = t_simd.elapsed().as_secs_f64() * 1e9;
  let simd_mb_s = (raw_total as f64 * round_count as f64) / (simd_ns / 1e9) / (1024.0 * 1024.0);

  let mut out_scalar = Vec::new();
  let t_scalar = Instant::now();
  let mut scalar_hash = 0xCBF2_9CE4_8422_2325u64;
  for r in 0..round_count {
    for enc in &enc_li {
      dec
        .decompress_scalar(black_box(enc), &mut out_scalar)
        .expect("scalar");
      if r == 0 {
        scalar_hash = fnv1a_step(scalar_hash, &out_scalar);
      }
      black_box(&out_scalar);
    }
  }
  let scalar_ns = t_scalar.elapsed().as_secs_f64() * 1e9;
  let scalar_mb_s = (raw_total as f64 * round_count as f64) / (scalar_ns / 1e9) / (1024.0 * 1024.0);

  let mut raw_hash = 0xCBF2_9CE4_8422_2325u64;
  for item in &dataset_li {
    raw_hash = fnv1a_step(raw_hash, item);
  }
  assert_eq!(simd_hash, raw_hash, "simd parity mismatch");
  assert_eq!(scalar_hash, raw_hash, "scalar parity mismatch");

  println!(
    "symbols={} raw_bytes={raw_total} enc_bytes={enc_total} ratio={ratio:.3} table_bytes={}",
    comp.symbol_count(),
    dec.to_bytes().len()
  );
  println!("train={train_ms:.3}ms compress={comp_mb_s:.1}MB/s");
  println!(
    "decompress_simd={simd_mb_s:.1}MB/s decompress_scalar={scalar_mb_s:.1}MB/s speedup={:.2}x",
    simd_mb_s / scalar_mb_s
  );
  println!("parity={simd_hash:016x}");
}
