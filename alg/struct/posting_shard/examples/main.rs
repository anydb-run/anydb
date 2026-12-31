use posting_shard::{
  CODEC_ELIAS_FANO, CODEC_ROARING, DEFAULT_MAX_EF_CARD, SHARD_VERSION, ShardErr, ShardedDocSet,
  decode_shard, encode_shard, intersect_shard,
};
use roaring::RoaringBitmap;

fn main() -> Result<(), ShardErr> {
  // Sparse shard: Elias-Fano wins on serialized size.
  let mut sparse = RoaringBitmap::new();
  for i in 0..128_u32 {
    sparse.insert(i * 400 + 7);
  }
  let sparse_raw = encode_shard(&sparse, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(sparse_raw[0], SHARD_VERSION);
  assert_eq!(sparse_raw[1], CODEC_ELIAS_FANO);
  println!(
    "sparse: card={} codec={} bytes={}",
    sparse.len(),
    sparse_raw[1],
    sparse_raw.len()
  );

  // Dense shard (> 2048 entries): RoaringBitmap is always selected.
  let mut dense = RoaringBitmap::new();
  dense.insert_range(0..4_096);
  let dense_raw = encode_shard(&dense, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(dense_raw[1], CODEC_ROARING);
  println!(
    "dense: card={} codec={} bytes={}",
    dense.len(),
    dense_raw[1],
    dense_raw.len()
  );

  // Zero-expansion intersection against a sparse Elias-Fano shard.
  let max_offset = ShardedDocSet::<16>::MAX_OFFSET;
  let mut candidate = decode_shard(&dense_raw, max_offset)?;
  intersect_shard(&mut candidate, &sparse_raw, max_offset)?;
  println!("intersection card={}", candidate.len());

  // Bucketed 64-bit document id set algebra.
  let mut docs = ShardedDocSet::<16>::new();
  docs.insert(7);
  docs.insert(65_536 + 407);
  let mut other = ShardedDocSet::<16>::new();
  other.insert(65_536 + 407);
  other.insert(131_072);
  docs.and_assign(&other);
  println!("sharded intersection={:?}", docs.iter().collect::<Vec<_>>());
  Ok(())
}
