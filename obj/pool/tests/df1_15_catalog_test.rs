//! DF1_15 regression tests: flat catalog frames, zero payload clone inline writes,
//! compact chunk rows, single-authority headers, and order-preserving compact shard keys.

use core::fmt::Display;

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, MAX_INLINE_ITEM_BYTES,
  POOL_ALG_EC_SIMD, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec};
use anydb_spi_type::{PoolId, SetId};
use crc32c_simd::crc32c;

fn must<T, E: Display>(res: Result<T, E>, ctx: &str) -> T {
  match res {
    Ok(v) => v,
    Err(err) => panic!("{ctx}: {err}"),
  }
}

fn key(raw: &str) -> ObjKey {
  must(ObjKey::parse(raw), raw)
}

fn make_drives(n: usize) -> Vec<MemObjStore> {
  (0..n).map(|_| MemObjStore::new()).collect()
}

fn make_pool_cfg(pool_id: u32, set_id: u32, drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let profile = must(EcProfile::new(2, 1, 512), "ec profile");
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("df1-15-p{pool_id}-d{i}"), s.clone()))
    .collect();
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(set_id),
      drive_li,
    }],
  )
}

fn reframe_with_crc(mut body: Vec<u8>) -> Vec<u8> {
  let crc = crc32c(&body);
  body.extend_from_slice(&crc.to_le_bytes());
  body
}

#[hio::test]
async fn df1_15_flat_entry_density_and_single_header_validation() {
  let meta = MemObjStore::new();
  let drives = make_drives(3);
  let cfg = make_pool_cfg(1, 0, &drives);
  let cluster = must(
    PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await,
    "open cluster",
  );

  // 1. Typical 1-chunk EC object entry saves >= 12B compared to the legacy 108B layout.
  let k_chunk = key("df1_15/one-chunk.bin");
  let payload_32k = vec![0xab_u8; 32 * 1024];
  must(
    cluster
      .put_ec(
        &k_chunk,
        &payload_32k,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await,
    "put_ec 32k",
  );
  let entry_key = key("sys/pool/obj/df1_15/one-chunk.bin");
  let raw_entry = must(meta.get(&entry_key).await, "get raw 1-chunk entry");
  assert_eq!(&raw_entry.data[..4], b"POBJ");
  assert_eq!(
    u16::from_le_bytes([raw_entry.data[4], raw_entry.data[5]]),
    4
  );
  assert!(
    raw_entry.data.len() <= 96,
    "expected >= 12B reduction below legacy 108B entry, got {}B",
    raw_entry.data.len()
  );
  assert_eq!(
    must(cluster.get_ec(&k_chunk).await, "get_ec 32k"),
    payload_32k
  );

  // 2. 16 KiB inline object writes cleanly and keeps wire overhead compact.
  let k_inline = key("df1_15/inline-16k.bin");
  let payload_16k: Vec<u8> = (0..MAX_INLINE_ITEM_BYTES)
    .map(|i| ((i * 13 + 7) & 0xff) as u8)
    .collect();
  must(
    cluster
      .put_inline(&k_inline, &payload_16k, PutCond::if_absent())
      .await,
    "put_inline 16k",
  );
  let raw_inline = must(
    meta.get(&key("sys/pool/obj/df1_15/inline-16k.bin")).await,
    "get raw inline entry",
  );
  assert!(
    raw_inline.data.len() <= MAX_INLINE_ITEM_BYTES + 128,
    "unexpectedly bloated inline frame: {}B",
    raw_inline.data.len()
  );
  assert_eq!(
    must(cluster.get_ec(&k_inline).await, "get_ec 16k inline"),
    payload_16k
  );

  // 3. Authoritative fixed header flags on POBJ are enforced without inner duplication.
  let mut bad_entry_body = raw_entry.data[..raw_entry.data.len() - 4].to_vec();
  bad_entry_body[6] = POOL_ALG_EC_SIMD + 1;
  let bad_entry = reframe_with_crc(bad_entry_body);
  must(
    meta
      .put(
        &entry_key,
        &bad_entry,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "write bad POBJ alg",
  );
  assert!(matches!(
    cluster.get_ec(&k_chunk).await,
    Err(PoolErr::Obj(ObjErr::Protocol(_)))
  ));

  let mut bad_stripe_body = raw_entry.data[..raw_entry.data.len() - 4].to_vec();
  bad_stripe_body[11] = 1;
  let bad_stripe = reframe_with_crc(bad_stripe_body);
  must(
    meta
      .put(
        &entry_key,
        &bad_stripe,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "write bad POBJ stripe flags",
  );
  assert!(matches!(
    cluster.get_ec(&k_chunk).await,
    Err(PoolErr::Obj(ObjErr::Protocol(_)))
  ));

  // Restore valid entry and verify PTOP single-header validation on reopen.
  must(
    meta
      .put(
        &entry_key,
        &raw_entry.data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "restore valid POBJ",
  );
  let head_key = key("sys/pool/topo/head");
  let raw_topo = must(meta.get(&head_key).await, "get topo head");
  assert_eq!(&raw_topo.data[..4], b"PTOP");
  assert_eq!(u16::from_le_bytes([raw_topo.data[4], raw_topo.data[5]]), 2);

  let mut bad_topo_body = raw_topo.data[..raw_topo.data.len() - 4].to_vec();
  bad_topo_body[7] = 1; // incompat_flags LSB in fixed header
  let bad_topo = reframe_with_crc(bad_topo_body);
  must(
    meta
      .put(
        &head_key,
        &bad_topo,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "write bad PTOP incompat",
  );
  let open_err =
    match PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await {
      Ok(_) => panic!("unknown PTOP incompat_flags must fail open"),
      Err(err) => err,
    };
  assert!(matches!(open_err, PoolErr::Obj(ObjErr::Protocol(_))));

  must(
    meta
      .put(
        &head_key,
        &raw_topo.data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "restore valid PTOP",
  );
  let reopened = must(
    PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await,
    "reopen valid cluster",
  );
  assert_eq!(
    must(reopened.get_ec(&k_chunk).await, "read after reopen"),
    payload_32k
  );
}

#[hio::test]
async fn df1_15_compact_shard_keys_shrink_and_preserve_order() {
  let meta = MemObjStore::new();
  let drives = make_drives(3);
  let cfg = make_pool_cfg(1, 0, &drives);
  let cluster = must(
    PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await,
    "open cluster",
  );

  // Overwrite the same key across version 1..=45 (crossing compact base boundary 36 -> 37).
  let k_seq = key("df1_15/order-obj.dat");
  let body = vec![0x55_u8; 20 * 1024];
  let mut versions = Vec::new();
  for _ in 0..45 {
    let m = must(
      cluster
        .put_ec(
          &k_seq,
          &body,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await,
      "overwrite seq",
    );
    versions.push(m.version);
  }

  let page = must(
    drives[0].list_page(&ListPageReq::prefix("", 256)).await,
    "list drive0 shards",
  );
  assert_eq!(page.item_li.len(), 45);

  let mut old_len_sum = 0_usize;
  let mut new_len_sum = 0_usize;
  let mut seen_keys = Vec::with_capacity(45);
  for (item, ver) in page.item_li.iter().zip(&versions) {
    let s = item.key.as_str();
    assert!(!s.contains("/v/"), "unexpected legacy /v/ segment: {s}");
    assert!(
      ObjKey::parse(s).is_ok(),
      "shard key must remain valid ObjKey: {s}"
    );
    let legacy = format!("p/1/s/0/v/{ver:016x}/o/{}/d/0", k_seq.as_str());
    old_len_sum += legacy.len();
    new_len_sum += s.len();
    seen_keys.push(s.to_owned());
  }
  assert!(
    new_len_sum * 100 <= old_len_sum * 75,
    "expected >= 25% shard key reduction: new={new_len_sum} old={old_len_sum}"
  );
  for pair in seen_keys.windows(2) {
    assert!(
      pair[0] < pair[1],
      "compact shard keys broke version lexicographical order: {} >= {}",
      pair[0],
      pair[1]
    );
  }

  // Multi-chunk object creates compact chunk-0 and chunk-1+ shard keys and serves range reads.
  let multi_key = key("df1_15/multi-chunk.log");
  let multi_len = DEFAULT_HOT_CHUNK_BYTE * 2 + 4096;
  let multi_payload: Vec<u8> = (0..multi_len).map(|i| (i & 0xff) as u8).collect();
  let multi_meta = must(
    cluster
      .put_ec(
        &multi_key,
        &multi_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await,
    "put multi chunk",
  );
  let multi_page = must(
    drives[0].list_page(&ListPageReq::prefix("", 256)).await,
    "list multi chunk shards",
  );
  let multi_shards: Vec<&str> = multi_page
    .item_li
    .iter()
    .map(|it| it.key.as_str())
    .filter(|s| s.contains(multi_key.as_str()))
    .collect();
  assert_eq!(multi_shards.len(), 3);
  for s in &multi_shards {
    let legacy = format!(
      "p/1/s/0/v/{:016x}/c/1/o/{}/d/0",
      multi_meta.version,
      multi_key.as_str()
    );
    assert!(
      s.len() * 100 <= legacy.len() * 75,
      "multi-chunk shard key not >= 25% shorter: new={} ({s}) legacy={}",
      s.len(),
      legacy.len()
    );
  }
  let off = DEFAULT_HOT_CHUNK_BYTE as u64 + 1024;
  let slice = must(
    cluster
      .range_read_ec(&multi_key, RangeSpec { off, len: 2048 })
      .await,
    "range read chunk 1",
  );
  assert_eq!(slice, multi_payload[off as usize..off as usize + 2048]);
}
