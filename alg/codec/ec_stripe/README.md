# ec_stripe

Short-tail aligned Reed-Solomon stripe layout, data-only recovery, and exact byte-range stripe planning built on `ec_simd`.

## Capabilities

- Systematic Cauchy Reed-Solomon encoding and in-place shard reconstruction via `EcCodec` and `EcProfile` for any `data_cnt + parity_cnt <= 255`.
- 16-byte aligned short tail stripe layout (`tail_shard_stripe_byte`, `shard_len`) avoiding full-stripe zero-padding write amplification on small objects.
- Bandwidth-saving `reconstruct_data_only` that recovers only the missing data shards needed for `orig_len` without allocating or repairing missing parity shards.
- Exact `map_range` planner translating `ByteRange` requests into minimal `StripePlan` and `ShardSlice` reads without whole-object amplification.
