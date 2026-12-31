//! Regression tests for GV4_06 range authorization and per-page shard fences.

#[path = "support/t06_env.rs"]
mod t06_env;

use std::{error, fs};

use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::Epoch;
use t06_env::{collect_fences, next_dir, open_store};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn find_key_on_shard<O: anydb_spi_obj::ObjStore + anydb_spi_obj::ObjStreamStore>(
  store: &anydb_kv_txn::LsmKvStore<O, anydb_mock_kv::MockWallClock, hio::PlatDriver>,
  shard: anydb_spi_type::ShardId,
) -> TestResult<Vec<u8>> {
  for idx in 0..4_096_u32 {
    let key = format!("gv3:{idx:04}").into_bytes();
    if store.shard_fence(&key)?.shard == shard {
      return Ok(key);
    }
  }
  Err("no key maps to target shard".into())
}

#[hio::test]
async fn gv4_06_delete_range_authorizes_start_and_derives_page_fences() -> TestResult {
  let dir = next_dir("gv3-24-fence");
  let obj = MemObjStore::new();
  let store = open_store(&dir, 4, 1, obj, 30_000).await;
  let fences = collect_fences(&store, 4);
  let start = b"gv3:";
  let end = b"gv3;";
  let start_fence = store.shard_fence(start)?;
  let key_a = find_key_on_shard(&store, fences[0].shard)?;
  let key_b = find_key_on_shard(&store, fences[1].shard)?;

  let items = vec![
    WriteItem {
      key: key_a.clone(),
      op: WriteOp::Put(b"va".to_vec()),
      cond: WriteCond::None,
    },
    WriteItem {
      key: key_b.clone(),
      op: WriteOp::Put(b"vb".to_vec()),
      cond: WriteCond::None,
    },
  ];
  let _ = store.write_batch(&fences, &items, None).await?;

  // A fence for another shard does not authorize the range start.
  let other_fence = fences
    .iter()
    .copied()
    .find(|fence| fence.shard != start_fence.shard)
    .ok_or("expected a fence outside the start shard")?;
  let err_missing = store
    .delete_range(&[other_fence], start, end, None)
    .await
    .err()
    .ok_or("delete_range must reject a fence that does not authorize start")?;
  if err_missing
    != (KvErr::StaleEpoch {
      expected: start_fence.epoch,
      actual: Epoch(0),
    })
  {
    return Err(format!("unexpected missing fence error: {err_missing}").into());
  }
  if store.get(&key_a, None, None).await?.is_none()
    || store.get(&key_b, None, None).await?.is_none()
  {
    return Err("failed delete_range must not remove any key".into());
  }

  // A stale epoch on the start shard must fail with StaleEpoch.
  let stale_start = ShardFence::new(
    start_fence.shard,
    start_fence.owner,
    Epoch::new(start_fence.epoch.0.saturating_add(1)),
  );
  let err_stale = store
    .delete_range(&[stale_start], start, end, None)
    .await
    .err()
    .ok_or("delete_range must reject a stale shard epoch")?;
  if err_stale
    != (KvErr::StaleEpoch {
      expected: start_fence.epoch,
      actual: stale_start.epoch,
    })
  {
    return Err(format!("unexpected stale epoch error: {err_stale}").into());
  }
  if store.get(&key_a, None, None).await?.is_none()
    || store.get(&key_b, None, None).await?.is_none()
  {
    return Err("stale delete_range must not remove any key".into());
  }

  // The start fence authorizes deleting keys derived across multiple shards.
  let deleted = store.delete_range(&[start_fence], start, end, None).await?;
  if deleted != 2 {
    return Err(format!("expected 2 deleted keys, got {deleted}").into());
  }
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
