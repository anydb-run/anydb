//! Shared probe key discovery and bulk write helpers for the single object namespace tests.

use core::error::Error;

use anydb_spi_kv::{KvStore, ShardFence, WriteCond, WriteItem, WriteOp};

pub(super) type ProbeKeyRes = Result<Vec<Vec<u8>>, Box<dyn Error>>;

pub(super) fn find_keys_for_shard<K: KvStore>(
  kv: &K,
  shard_id: u64,
  prefix: &str,
  want_cnt: usize,
) -> ProbeKeyRes {
  let mut out = Vec::with_capacity(want_cnt);
  for idx in 0..8192_u32 {
    let key = format!("{prefix}-s{shard_id}-{idx}").into_bytes();
    if kv
      .shard_fence(&key)
      .is_ok_and(|fence| fence.shard.0 == shard_id)
    {
      out.push(key);
      if out.len() >= want_cnt {
        return Ok(out);
      }
    }
  }
  Err(format!("failed to find {want_cnt} probe keys for shard {shard_id}").into())
}

pub(super) fn find_key_for_shard<K: KvStore>(
  kv: &K,
  shard_id: u64,
  prefix: &str,
) -> Result<Vec<u8>, Box<dyn Error>> {
  find_keys_for_shard(kv, shard_id, prefix, 1)?
    .into_iter()
    .next()
    .ok_or_else(|| format!("failed to find probe key for shard {shard_id}").into())
}

pub(super) async fn write_shard_bulk<K: KvStore>(
  kv: &K,
  shard_id: u64,
  prefix: &str,
  val_byte: usize,
  rounds: u32,
  fence: &[ShardFence],
) -> Result<(), String> {
  const BULK_KEY_CNT: usize = 48;
  let keys = find_keys_for_shard(kv, shard_id, prefix, BULK_KEY_CNT).map_err(|e| e.to_string())?;
  for round in 0..rounds {
    let val = vec![(round as u8).wrapping_add(0x41); val_byte];
    let batch: Vec<WriteItem> = keys
      .iter()
      .map(|k| WriteItem {
        key: k.clone(),
        op: WriteOp::Put(val.clone()),
        cond: WriteCond::None,
      })
      .collect();
    kv.write_batch(fence, &batch, None)
      .await
      .map_err(|e| format!("{e:?}"))?;
  }
  Ok(())
}
