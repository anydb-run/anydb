//! Trait-only async conformance checks for `anydb_spi_kv` implementations.

mod cdc;
mod store;

use anydb_spi_kv::{KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
pub use cdc::{verify_cdc_source, verify_cdc_source_with_writes, verify_kv_scan_into_reuse};
pub use store::verify_kv_store;

pub(crate) fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond { Ok(()) } else { Err(Box::from(msg)) }
}

pub(crate) fn put_item(key: &[u8], val: &[u8], cond: WriteCond) -> WriteItem {
  WriteItem {
    key: key.to_vec(),
    op: WriteOp::Put(val.to_vec()),
    cond,
  }
}

pub(crate) fn collect_fences<S: KvStore>(
  store: &S,
  key_li: &[&[u8]],
) -> Result<Vec<ShardFence>, Box<str>> {
  let mut fence_li: Vec<ShardFence> = Vec::new();
  for key in key_li {
    let fence = store
      .shard_fence(key)
      .map_err(|e| format!("shard_fence failed: {e}").into_boxed_str())?;
    if !fence_li
      .iter()
      .any(|existing| existing.shard == fence.shard)
    {
      fence_li.push(fence);
    }
  }
  Ok(fence_li)
}
