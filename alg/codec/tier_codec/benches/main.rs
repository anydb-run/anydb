use std::{hint::black_box, time::Instant};

use tier_codec::{DefaultCodecPolicy, EncodeOpts, LocalTierCodec, TierProfile};

fn run_suite(codec: &mut LocalTierCodec, label: &str, payload: &[u8], iters: u32) {
  let policy = DefaultCodecPolicy::new();
  let mut enc_dst = vec![0_u8; payload.len() + 4096];
  let mut dec_dst = vec![0_u8; payload.len()];
  let mut enc_saved = Vec::new();
  let mut dec_owned = Vec::new();
  let mb = (payload.len() as f64 * f64::from(iters)) / (1024.0 * 1024.0);

  for (name, tier) in [
    ("hot-lz4", TierProfile::Hot),
    ("hot-zstd-neg1", TierProfile::HotZstd),
    ("warm-zstd-l3", TierProfile::Warm),
    ("cold-zstd-l9", TierProfile::Cold),
  ] {
    let t0 = Instant::now();
    let mut stored = 0_usize;
    for _ in 0..iters {
      let enc = codec.encode(black_box(payload), tier, false).unwrap();
      stored = enc.payload.len();
      codec
        .decode_to_vec(enc.codec, &enc.payload, enc.raw_len, &mut dec_owned, None)
        .unwrap();
      black_box(&dec_owned);
    }
    let dt_owned = t0.elapsed();

    let t1 = Instant::now();
    for _ in 0..iters {
      let enc = codec.encode_ref(black_box(payload), tier, false).unwrap();
      let (enc_codec, enc_raw_len) = (enc.codec, enc.raw_len);
      enc_saved.clear();
      enc_saved.extend_from_slice(enc.payload);
      let dec = codec
        .decode_ref(enc_codec, &enc_saved, enc_raw_len, None)
        .unwrap();
      black_box(dec);
    }
    let dt_ref = t1.elapsed();

    let t2 = Instant::now();
    for _ in 0..iters {
      let enc = codec
        .encode_into(
          black_box(payload),
          &mut enc_dst,
          EncodeOpts::new(tier, &policy),
        )
        .unwrap();
      codec
        .decode_into(
          enc.codec,
          &enc_dst[..enc.stored_len],
          payload.len(),
          &mut dec_dst,
          None,
        )
        .unwrap();
      black_box(&dec_dst);
    }
    let dt_into = t2.elapsed();

    let ratio = payload.len() as f64 / stored.max(1) as f64;
    println!(
      "[{label}] {name}: owned={:.1} MiB/s ({dt_owned:?}), ref={:.1} MiB/s ({dt_ref:?}), into={:.1} MiB/s ({dt_into:?}), ratio={ratio:.2}x ({} -> {} B)",
      mb / dt_owned.as_secs_f64(),
      mb / dt_ref.as_secs_f64(),
      mb / dt_into.as_secs_f64(),
      payload.len(),
      stored
    );
  }
}

fn main() {
  let mut codec = LocalTierCodec::new().unwrap();
  let row_40k =
    b"anydb-bench-structured-json-row-{\"id\":12345,\"region\":\"cn-hz\",\"status\":\"active\"}"
      .repeat(512);
  let chunk_384k =
    b"anydb-bench-hot-chunk-json-row-{\"id\":12345,\"region\":\"cn-hz\",\"status\":\"active\"}"
      .repeat(4980);
  run_suite(&mut codec, "40KiB", &row_40k, 200);
  run_suite(&mut codec, "384KiB", &chunk_384k, 50);
}
