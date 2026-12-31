use ec_stripe::{ByteRange, EcCodec, EcProfile, EcResult, map_range};

fn main() -> EcResult<()> {
  let profile = EcProfile::new(4, 2, 4096)?;
  let codec = EcCodec::new(profile)?;

  let payload: Vec<u8> = (0..4596_usize)
    .map(|i| ((i * 37 + 13) & 0xff) as u8)
    .collect();
  let shards = codec.encode(&payload)?;

  // Map a cross-stripe byte range without reading untouched shards.
  let range = ByteRange::new(4000, 300);
  let plans = map_range(&profile, payload.len() as u64, range)?;
  let mut slice_out = vec![0_u8; range.len as usize];
  for plan in plans {
    for slice in plan.slice_li {
      let off = slice.shard_idx;
      let start = slice.shard_off as usize;
      let src = &shards[off][start..start + slice.len];
      slice_out[slice.out_off..slice.out_off + slice.len].copy_from_slice(src);
    }
  }
  assert_eq!(slice_out, payload[4000..4300]);

  // Recover missing data shards without allocating missing parity shards.
  let mut degraded: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
  degraded[1] = None;
  degraded[5] = None;
  let recovered = codec.reconstruct_data_only(&mut degraded, payload.len())?;
  assert_eq!(recovered, payload);
  assert!(degraded[5].is_none());

  println!(
    "shard_len={} range_bytes={} recovered_bytes={}",
    profile.shard_len(payload.len() as u64),
    slice_out.len(),
    recovered.len()
  );
  Ok(())
}
