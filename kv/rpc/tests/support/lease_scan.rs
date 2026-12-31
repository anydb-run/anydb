//! Historical range-scan helper backed by a dedicated reader lease.

use std::sync::atomic::{AtomicU64, Ordering};

use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvReaderRegReq, KvReaderReleaseReq, KvRpcErr,
  KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp,
};
use anydb_spi_type::{Epoch, ShardId};
use hlc_clock::HlcTs;

const TEST_MEMBER: KvCoverageMember = KvCoverageMember {
  node_id: 1,
  core_id: 0,
  keyspace_id: 0,
};
const TEST_READER_TTL_MS: u64 = 600_000;
const SCAN_READER_TAG: u64 = 2 << 62;
static NEXT_READER_ID: AtomicU64 = AtomicU64::new(1);

/// Runs a range scan at the historical timestamp carried by `req` through a dedicated reader lease.
pub async fn leased_txn_scan<S: KvLocalStore>(
  store: &S,
  shard: ShardId,
  epoch: Epoch,
  req: KvTxnScanReq,
) -> Result<KvTxnScanResp, KvRpcErr> {
  let read_ts = HlcTs::new(req.read_ms, req.read_log);
  let lease = store
    .reader_register(
      shard,
      Some(epoch),
      KvReaderRegReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(epoch.0),
        reader_id: SCAN_READER_TAG + NEXT_READER_ID.fetch_add(1, Ordering::Relaxed),
        member: TEST_MEMBER,
        read_ms: read_ts.physical_ms,
        read_log: read_ts.logical,
        ttl_ms: TEST_READER_TTL_MS,
      },
    )
    .await?;
  let resp = store
    .txn_scan_leased(
      shard,
      Some(epoch),
      KvTxnScanLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        start: req.start,
        end: req.end,
        reverse: req.reverse,
        key_only: req.key_only,
        limit: req.limit,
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
