//! Historical point-read helper backed by a dedicated reader lease.

use std::sync::atomic::{AtomicU64, Ordering};

use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvReaderRegReq, KvReaderReleaseReq, KvRpcErr,
  KvTxnGetLeasedReq, KvTxnGetResp,
};
use anydb_spi_type::{Epoch, ShardId};
use hlc_clock::HlcTs;

const TEST_MEMBER: KvCoverageMember = KvCoverageMember {
  node_id: 1,
  core_id: 0,
  keyspace_id: 0,
};
const TEST_READER_TTL_MS: u64 = 600_000;
const GET_READER_TAG: u64 = 1 << 62;
static NEXT_READER_ID: AtomicU64 = AtomicU64::new(1);

/// Runs a point read at historical `read_ts` through a dedicated reader lease.
pub async fn leased_txn_get<S: KvLocalStore>(
  store: &S,
  shard: ShardId,
  epoch: Epoch,
  key: &[u8],
  read_ts: HlcTs,
) -> Result<KvTxnGetResp, KvRpcErr> {
  let lease = store
    .reader_register(
      shard,
      Some(epoch),
      KvReaderRegReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(epoch.0),
        reader_id: GET_READER_TAG + NEXT_READER_ID.fetch_add(1, Ordering::Relaxed),
        member: TEST_MEMBER,
        read_ms: read_ts.physical_ms,
        read_log: read_ts.logical,
        ttl_ms: TEST_READER_TTL_MS,
      },
    )
    .await?;
  let resp = store
    .txn_get_leased(
      shard,
      Some(epoch),
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        key: key.to_vec(),
      },
    )
    .await;
  store
    .reader_release(
      shard,
      Some(epoch),
      KvReaderReleaseReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
      },
    )
    .await?;
  resp
}
