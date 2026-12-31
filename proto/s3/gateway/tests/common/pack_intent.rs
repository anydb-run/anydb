//! Helper for aging retired pack intents in S3 gateway integration tests.

use anydb_obj_s3::key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX};
use anydb_s3_gateway::meta::WriteIntentRecord;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};

/// Ages persisted retired pack intents past the 120s cross-node grace window.
pub async fn expire_retired_pack_intents<K: KvStore>(kv: &K) {
  let start = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 2];
  let end = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3];
  let pairs = kv
    .scan(&KeyRange::forward(start, end, 64), None, None)
    .await
    .expect("scan retired pack intents");
  for pair in pairs {
    let Ok(mut rec) = icode::decode::<WriteIntentRecord>(&pair.val) else {
      continue;
    };
    rec.created_ms = 0;
    let fence = kv.shard_fence(&pair.key).expect("fence retired intent");
    let item = WriteItem {
      key: pair.key,
      op: WriteOp::Put(icode::encode(&rec)),
      cond: WriteCond::None,
    };
    kv.write_batch(&[fence], &[item], None)
      .await
      .expect("expire retired pack intent");
  }
}
