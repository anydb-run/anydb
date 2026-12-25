//! SF05 regression tests: EC short tail stripe sizing (`ceil(tail_len / K)` aligned to 16 B),
//! zero all-zero tail padding written to disk, and full `map_range`/reconstruction parity.

use anydb_obj_ec::{EcCodec, EcProfile, map_range};
use anydb_spi_obj::RangeSpec;

fn pattern_bytes(len: usize) -> Vec<u8> {
  (0..len).map(|i| ((i * 41 + 9) & 0xff) as u8).collect()
}

#[test]
fn sf05_short_tail_stripe_reduces_1kib_amplification_under_2x() {
  // 4+2 with 256 KiB stripe -> unit = 64 KiB.
  // Before SF05: 1 KiB payload produced 6 * 64 KiB = 384 KiB (384x).
  // After SF05: tail_unit = ceil(1024 / 4) = 256 B -> 6 * 256 = 1536 B (1.5x <= 2x).
  let profile = EcProfile::new(4, 2, 256 * 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig = pattern_bytes(1024);

  let shards = codec.encode(&orig).unwrap();
  assert_eq!(shards.len(), 6);
  let total_phys: usize = shards.iter().map(Vec::len).sum();
  assert!(
    total_phys <= 2 * orig.len(),
    "expected physical shard bytes <= 2x (2048 B), got {total_phys} B"
  );
  for s in &shards {
    assert_eq!(s.len(), 256);
  }

  // Reconstruct after losing 2 data shards.
  let mut mixed: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
  mixed[0] = None;
  mixed[2] = None;
  assert_eq!(codec.reconstruct(&mut mixed, orig.len()).unwrap(), orig);

  // Degraded data-only recovery after losing 1 data + 1 parity.
  let mut deg: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
  deg[1] = None;
  deg[5] = None;
  assert_eq!(
    codec.reconstruct_data_only(&mut deg, orig.len()).unwrap(),
    orig
  );
}

#[test]
fn sf05_short_tail_stripe_multi_stripe_map_range_and_reconstruct() {
  let profile = EcProfile::new(4, 2, 4096).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let unit = profile.shard_stripe_byte(); // 1024

  // 1 full stripe (4096 B) + short tail (500 B -> ceil(500/4)=125 -> 16B-aligned = 128 B).
  let orig = pattern_bytes(4096 + 500);
  let shards = codec.encode(&orig).unwrap();
  for s in &shards {
    assert_eq!(s.len(), unit + 128);
  }

  for (off, len) in [(0, 100), (4090, 200), (4096, 500), (4400, 196)] {
    let plans = map_range(&profile, orig.len() as u64, RangeSpec { off, len }).unwrap();
    let mut out = vec![0_u8; len as usize];
    for stripe in plans {
      for slice in stripe.slice_li {
        let src =
          &shards[slice.shard_idx][slice.shard_off as usize..slice.shard_off as usize + slice.len];
        out[slice.out_off..slice.out_off + slice.len].copy_from_slice(src);
      }
    }
    assert_eq!(out, orig[off as usize..(off + u64::from(len)) as usize]);
  }

  // Reconstruct losing 2 shards (1 data + 1 parity, and 2 data).
  let mut mixed: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
  mixed[2] = None;
  mixed[3] = None;
  assert_eq!(codec.reconstruct(&mut mixed, orig.len()).unwrap(), orig);

  // Odd small sizes: 1 B, 13 B, 100 B across 8+4.
  let p84 = EcProfile::new(8, 4, 8192).unwrap();
  let c84 = EcCodec::new(p84).unwrap();
  for sz in [1_usize, 13, 100, 1025, 8192 + 77] {
    let data = pattern_bytes(sz);
    let sh = c84.encode(&data).unwrap();
    assert!(sh[0].len() < p84.shard_stripe_byte() * 2);
    let mut rec: Vec<Option<Vec<u8>>> = sh.into_iter().map(Some).collect();
    rec[0] = None;
    rec[3] = None;
    rec[7] = None;
    rec[9] = None;
    assert_eq!(c84.reconstruct(&mut rec, sz).unwrap(), data);
  }
}
