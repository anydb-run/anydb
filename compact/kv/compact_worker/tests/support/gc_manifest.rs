//! Minimal Manifest seeding helper for production SST GC tests.

use anydb_kv_format::{FilterKeyDomain, Manifest, SstMeta, encode_manifest, shard_manifest_key};
use anydb_spi_compact::SstId;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};

/// Writes a minimal Manifest checkpoint for `shard_id` pinning `live_sst_li`.
pub async fn put_gc_manifest<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  edit_seq: u64,
  next_sst_id: u64,
  live_sst_li: &[SstId],
) {
  let manifest = Manifest {
    shard_id,
    epoch: 1,
    edit_seq,
    next_sst_id,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: live_sst_li
      .iter()
      .map(|id| {
        SstMeta::new(
          id.0,
          1,
          b"a".to_vec(),
          b"z".to_vec(),
          64,
          1,
          FilterKeyDomain::FullKey,
        )
      })
      .collect(),
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let key = ObjKey::parse(&shard_manifest_key(shard_id)).unwrap();
  obj
    .put(
      &key,
      &encode_manifest(&manifest).unwrap(),
      PutCond::overwrite(),
    )
    .await
    .unwrap();
}
