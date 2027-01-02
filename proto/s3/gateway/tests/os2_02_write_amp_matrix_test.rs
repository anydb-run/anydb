//! OS2_02 deterministic three-tier write-amplification accounting (64 B..100 GiB),
//! pack volume sealing split, and KV/ObjStore failure-isolation matrix tests.

mod common;
#[path = "os2_02_write_amp_matrix/metered_kv.rs"]
mod metered_kv;
#[path = "os2_02_write_amp_matrix/metered_obj.rs"]
mod metered_obj;
#[path = "common/pack_intent.rs"]
mod pack_intent;

use core::error::Error as StdError;
use std::io::{Error as IoError, ErrorKind};

use anydb_base::crypto::sha256;
use anydb_obj_s3::{
  INLINE_MAX_BYTE, PACK_MAX_BYTE, PackCatalogRecord, Placement,
  key::{object_current_key, pack_catalog_key},
  placement_for,
};
use anydb_s3_gateway::{S3ErrCode, S3Store};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, ListPageReq, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjErr, ObjStore,
};
use hio::Runtime;
use metered_obj::{
  Harness, NEEDLE_HDR_LEN, VOLUME_HDR_LEN, del, get, load_catalog, load_cur, make_payload, put,
  scan_catalogs, volume_key,
};
use pack_intent::expire_retired_pack_intents;

const EC_DATA_SHARDS: u64 = 4;
const EC_TOTAL_SHARDS: u64 = 6;
const EC_BLOCK_BYTES: u64 = 512 * 1024;
const REPLICA_FACTOR: u64 = 3;
const PACK_TARGET_BYTES: usize = 3_670_016;
const GIB: u64 = 1024 * 1024 * 1024;

struct TierPlan {
  placement: Placement,
  stream_frames: u64,
  ec_blocks: u64,
  ec_shard_frames: u64,
  phys_ec_bytes: u64,
  phys_3x_bytes: u64,
  merge_mem_cap: u64,
}

fn project_single_object_tier(size_byte: u64) -> TierPlan {
  let placement = placement_for(size_byte, false);
  let chunk_cap = DEFAULT_CHUNK_BYTE as u64;
  let merge_mem_cap = (MAX_INFLIGHT_CHUNKS as u64) * chunk_cap;
  match placement {
    Placement::Inline => TierPlan {
      placement,
      stream_frames: 0,
      ec_blocks: 0,
      ec_shard_frames: 0,
      phys_ec_bytes: 0,
      phys_3x_bytes: 0,
      merge_mem_cap,
    },
    Placement::Pack => {
      let wire = (VOLUME_HDR_LEN + NEEDLE_HDR_LEN) as u64 + size_byte;
      let phys_ec = wire.div_ceil(EC_DATA_SHARDS) * EC_TOTAL_SHARDS;
      TierPlan {
        placement,
        stream_frames: 1,
        ec_blocks: 1,
        ec_shard_frames: EC_TOTAL_SHARDS,
        phys_ec_bytes: phys_ec,
        phys_3x_bytes: wire * REPLICA_FACTOR,
        merge_mem_cap,
      }
    }
    Placement::Strip => {
      let stream_frames = size_byte.div_ceil(chunk_cap);
      let ec_blocks = size_byte.div_ceil(EC_BLOCK_BYTES);
      let ec_shard_frames = ec_blocks * EC_TOTAL_SHARDS;
      let phys_ec_bytes = size_byte.div_ceil(EC_DATA_SHARDS) * EC_TOTAL_SHARDS;
      TierPlan {
        placement,
        stream_frames,
        ec_blocks,
        ec_shard_frames,
        phys_ec_bytes,
        phys_3x_bytes: size_byte * REPLICA_FACTOR,
        merge_mem_cap,
      }
    }
  }
}

#[test]
fn os2_02_three_tier_64b_to_100gib_frame_net_write_and_amp_accounting() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let h = Harness::start(
      "amp-tier",
      "amptier",
      b"secret-amp-tier",
      Some((PACK_TARGET_BYTES, 40)),
    )
    .await;
    let addr = h.addr;
    let creds = h.creds();
    let bid = h.bucket("amp-bkt").await;

    // 1. Inline tier (64 B..16 KiB): 0 ObjStore puts/streams/packs, bounded KV writes only.
    h.kv.reset_counters();
    h.obj.reset_counters();
    let inline_sizes = [64_usize, 256, 1024, 4096, INLINE_MAX_BYTE as usize];
    let mut inline_logical = 0_u64;
    for (idx, &sz) in inline_sizes.iter().enumerate() {
      let key = format!("inline-{sz}.bin");
      let body = make_payload(idx as u8 + 1, sz);
      let resp = put(addr, &format!("/amp-bkt/{key}"), creds, &[], &body).await;
      assert_eq!(resp.status, 200, "inline PUT {key} failed");
      let cur = load_cur(&h.kv, bid, &key).await;
      assert_eq!(cur.placement, Placement::Inline);
      assert!(cur.blob_ref.is_none());
      inline_logical += sz as u64;
    }
    {
      let s = h.obj.st.borrow();
      assert_eq!(s.put_calls, 0);
      assert_eq!(s.put_stream_calls, 0);
      assert_eq!(s.packed_batch_calls, 0);
    }
    // First write warms the per-core s3_blob epoch window (+1 KV commit); steady-state
    // subsequent inline PUTs commit exactly 1 KV txn per object.
    assert_eq!(h.kv.txn_commits(), inline_sizes.len() as u64 + 1);
    assert!(h.kv.write_bytes() > inline_logical);
    h.kv.reset_counters();
    let warm_resp = put(addr, "/amp-bkt/inline-warm.bin", creds, &[], &[0xab_u8; 64]).await;
    assert_eq!(warm_resp.status, 200);
    assert_eq!(h.kv.txn_commits(), 1);

    // 2. Pack tier (32 x 32 KiB): 1 batched pack (6 EC shards) vs 32 unbatched objects (192 shards).
    h.kv.reset_counters();
    h.obj.reset_counters();
    let mut tasks = Vec::with_capacity(32);
    for i in 0..32_u32 {
      let body = make_payload(20 + i as u8, 32 * 1024);
      tasks.push(h.spawn_put(format!("/amp-bkt/pack32k-{i:02}.bin"), body));
    }
    for task in tasks {
      assert_eq!(task.await.expect("join pack32k").status, 200);
    }
    let pack_logical = 32_u64 * 32 * 1024;
    let pack_wire = h.obj.st.borrow().packed_batch_wire_bytes;
    let pack_calls = h.obj.st.borrow().packed_batch_calls;
    assert_eq!(
      pack_calls, 1,
      "32 x 32 KiB must coalesce into 1 pack volume"
    );
    assert_eq!(h.obj.st.borrow().packed_batch_needles, 32);
    assert_eq!(h.obj.st.borrow().packed_batch_live_bytes, pack_logical);
    let expected_wire = VOLUME_HDR_LEN as u64 + 32 * (NEEDLE_HDR_LEN as u64 + 32 * 1024);
    assert_eq!(pack_wire, expected_wire);
    let unbatched_shards = 32 * EC_TOTAL_SHARDS;
    let batched_shards = pack_calls * EC_TOTAL_SHARDS;
    assert_eq!(unbatched_shards / batched_shards, 32);
    let phys_pack_ec = pack_wire.div_ceil(EC_DATA_SHARDS) * EC_TOTAL_SHARDS;
    assert!(
      phys_pack_ec * 1000 <= pack_logical * 1502,
      "batched 4+2 write amp must converge near 1.5x: phys={phys_pack_ec} logical={pack_logical}"
    );
    let first_pack_id = load_cur(&h.kv, bid, "pack32k-00.bin")
      .await
      .blob_ref
      .expect("pack bref")
      .pack_id;
    assert_ne!(first_pack_id, 0);
    assert_eq!(
      load_catalog(&h.kv, first_pack_id)
        .await
        .expect("cat")
        .live_byte,
      pack_logical
    );

    // 3. Pack boundaries (16 KiB + 1 B, 1 MiB) and Strip streaming (> 1 MiB and > 4 MiB).
    for (name, sz) in [
      ("pack-min.bin", INLINE_MAX_BYTE as usize + 1),
      ("pack-max.bin", PACK_MAX_BYTE as usize),
    ] {
      let body = make_payload(77, sz);
      let resp = put(addr, &format!("/amp-bkt/{name}"), creds, &[], &body).await;
      assert_eq!(resp.status, 200);
      let cur = load_cur(&h.kv, bid, name).await;
      assert_eq!(cur.placement, Placement::Pack);
      assert!(cur.blob_ref.expect("bref").packed);
    }

    h.obj.reset_counters();
    let strip_1m1 = make_payload(88, PACK_MAX_BYTE as usize + 1);
    assert_eq!(
      put(addr, "/amp-bkt/strip-1m1.bin", creds, &[], &strip_1m1)
        .await
        .status,
      200
    );
    let c_1m1 = load_cur(&h.kv, bid, "strip-1m1.bin").await;
    assert_eq!(c_1m1.placement, Placement::Strip);
    assert!(!c_1m1.blob_ref.expect("bref").packed);
    assert_eq!(h.obj.st.borrow().put_stream_calls, 1);

    h.obj.reset_counters();
    let big_len = MAX_SMALL_OBJ_BYTE + 64 * 1024;
    let strip_big = make_payload(99, big_len);
    assert_eq!(
      put(addr, "/amp-bkt/strip-4m64k.bin", creds, &[], &strip_big)
        .await
        .status,
      200
    );
    let c_big = load_cur(&h.kv, bid, "strip-4m64k.bin").await;
    assert_eq!(c_big.placement, Placement::Strip);
    assert!(!c_big.blob_ref.expect("bref").packed);
    {
      let s = h.obj.st.borrow();
      assert_eq!(s.put_stream_calls, 1);
      assert_eq!(s.packed_batch_calls, 0);
      assert_eq!(s.stream_bytes, big_len as u64);
      assert!(s.stream_chunks >= (big_len / DEFAULT_CHUNK_BYTE) as u64);
      assert!(
        s.max_stream_chunk <= DEFAULT_CHUNK_BYTE,
        "stream chunk exceeded O(chunk) bound: {}",
        s.max_stream_chunk
      );
    }

    // 4. Deterministic 64 B..100 GiB frame, net-write, and amplification ladder (no 100 GiB allocation).
    let ladder: &[(u64, Placement)] = &[
      (64, Placement::Inline),
      (256, Placement::Inline),
      (1024, Placement::Inline),
      (4096, Placement::Inline),
      (INLINE_MAX_BYTE, Placement::Inline),
      (INLINE_MAX_BYTE + 1, Placement::Pack),
      (32 * 1024, Placement::Pack),
      (64 * 1024, Placement::Pack),
      (PACK_MAX_BYTE, Placement::Pack),
      (PACK_MAX_BYTE + 1, Placement::Strip),
      (16 * 1024 * 1024, Placement::Strip),
      (GIB, Placement::Strip),
      (100 * GIB, Placement::Strip),
    ];
    let mut prev_amp_milli = u64::MAX;
    for &(sz, expected_tier) in ladder {
      let plan = project_single_object_tier(sz);
      assert_eq!(plan.placement, expected_tier, "tier mismatch at {sz} B");
      assert_eq!(
        plan.merge_mem_cap,
        (MAX_INFLIGHT_CHUNKS * DEFAULT_CHUNK_BYTE) as u64
      );
      if expected_tier == Placement::Pack {
        let amp_milli = plan.phys_ec_bytes * 1000 / sz;
        assert!(amp_milli <= prev_amp_milli, "pack amp must decrease");
        prev_amp_milli = amp_milli;
      }
    }
    let p_100g = project_single_object_tier(100 * GIB);
    assert_eq!(p_100g.stream_frames, 409_600);
    assert_eq!(p_100g.ec_blocks, 204_800);
    assert_eq!(p_100g.ec_shard_frames, 1_228_800);
    assert_eq!(p_100g.phys_ec_bytes, 150 * GIB);
    assert_eq!(p_100g.phys_3x_bytes, 300 * GIB);

    h.shutdown().await;
  }));
}

#[test]
fn os2_02_pack_seal_split_and_catalog_failure_isolation() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let h = Harness::start(
      "seal-split",
      "sealsplit",
      b"secret-seal-split",
      Some((MAX_SMALL_OBJ_BYTE, 60)),
    )
    .await;
    let addr = h.addr;
    let creds = h.creds();
    let bid = h.bucket("seal-bkt").await;

    // 1. Five 1 MiB objects exceed the 4 MiB PACK_BATCH_MAX_BYTE ceiling and split across >= 2 packs.
    let mut payloads = Vec::with_capacity(5);
    let mut tasks = Vec::with_capacity(5);
    for i in 0..5_u8 {
      let body = make_payload(120 + i, PACK_MAX_BYTE as usize);
      payloads.push(body.clone());
      tasks.push(h.spawn_put(format!("/seal-bkt/one-mib-{i}.bin"), body));
    }
    for task in tasks {
      assert_eq!(task.await.expect("join 1m").status, 200);
    }
    let seals = h.obj.st.borrow().packed_batch_calls;
    assert!(
      seals >= 2,
      "5 MiB packed batch must split across >= 2 packs"
    );
    let catalogs = scan_catalogs(&h.kv).await;
    assert_eq!(catalogs.len() as u64, seals);
    let total_live: u64 = catalogs.iter().map(|c| c.live_byte).sum();
    assert_eq!(total_live, 5 * PACK_MAX_BYTE);
    for cat in &catalogs {
      assert!(cat.total_byte <= MAX_SMALL_OBJ_BYTE as u64);
      assert!(cat.sealed);
    }
    for (i, body) in payloads.iter().enumerate() {
      let key = format!("one-mib-{i}.bin");
      let cur = load_cur(&h.kv, bid, &key).await;
      assert_eq!(cur.placement, Placement::Pack);
      assert!(cur.blob_ref.expect("bref").packed);
      let got = get(addr, &format!("/seal-bkt/{key}"), creds).await;
      assert_eq!(got.status, 200);
      assert_eq!(sha256(&got.body), sha256(body));
    }

    // 2. PackCatalog write failure after put_packed_batch rolls back the sealed pack volume cleanly.
    h.kv.fail_next_pack_catalog_put();
    let batch_before = h.obj.st.borrow().packed_batch_calls;
    let deletes_before = h.obj.st.borrow().deletes;
    let fail_body = make_payload(210, 32 * 1024);
    let fail_resp = put(addr, "/seal-bkt/fail-cat.bin", creds, &[], &fail_body).await;
    assert_eq!(
      fail_resp.status,
      503,
      "catalog write error must fail closed: {}",
      fail_resp.body_str()
    );
    assert_eq!(h.obj.st.borrow().packed_batch_calls, batch_before + 1);
    assert_eq!(h.obj.st.borrow().deletes, deletes_before + 1);
    assert_eq!(scan_catalogs(&h.kv).await.len() as u64, seals);
    assert!(
      h.kv
        .get(&object_current_key(bid, "fail-cat.bin"), None, None)
        .await
        .expect("kv")
        .is_none()
    );
    let pack_page = h
      .obj
      .list_page(&ListPageReq::prefix("pack/", 64))
      .await
      .expect("list packs");
    assert_eq!(pack_page.item_li.len(), catalogs.len());

    // Healthy write after the transient fault recovers cleanly.
    let ok_body = make_payload(211, 32 * 1024);
    assert_eq!(
      put(addr, "/seal-bkt/recover.bin", creds, &[], &ok_body)
        .await
        .status,
      200
    );
    let got = get(addr, "/seal-bkt/recover.bin", creds).await;
    assert_eq!(got.status, 200);
    assert_eq!(sha256(&got.body), sha256(&ok_body));

    h.shutdown().await;
  }));
}

#[test]
fn os2_02_pack_pub_abort_and_low_live_compaction_fault_matrix() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let h = Harness::start(
      "fault-mat",
      "faultmat",
      b"secret-fault-mat",
      Some((PACK_TARGET_BYTES, 50)),
    )
    .await;
    let addr = h.addr;
    let creds = h.creds();
    let bid = h.bucket("mat-bkt").await;

    // 1. Single-needle KV publication abort releases live_byte to 0 and deletes the sealed pack.
    h.kv
      .fail_pub_for_key(object_current_key(bid, "solo-abort.bin"));
    let solo_body = make_payload(1, 32 * 1024);
    let solo_resp = put(addr, "/mat-bkt/solo-abort.bin", creds, &[], &solo_body).await;
    assert_eq!(solo_resp.status, 503);
    assert!(scan_catalogs(&h.kv).await.is_empty());
    expire_retired_pack_intents(&h.kv).await;
    let sweeper = S3Store::new(h.kv.clone(), h.obj.clone()).expect("sweeper");
    sweeper.flush_retired_packs().await.expect("flush retired");
    let pack_page = h
      .obj
      .list_page(&ListPageReq::prefix("pack/", 64))
      .await
      .expect("list packs");
    assert!(pack_page.item_li.is_empty());

    // 2. Shared-pack partial KV abort subtracts only the aborted needle while keeping the sibling live.
    h.kv
      .fail_pub_for_key(object_current_key(bid, "shared-fail.bin"));
    h.obj.reset_counters();
    let keep_body = make_payload(2, 32 * 1024);
    let fail_body = make_payload(3, 32 * 1024);
    let t_keep = h.spawn_put(String::from("/mat-bkt/shared-keep.bin"), keep_body.clone());
    let t_fail = h.spawn_put(String::from("/mat-bkt/shared-fail.bin"), fail_body);
    assert_eq!(t_keep.await.expect("join keep").status, 200);
    assert_eq!(t_fail.await.expect("join fail").status, 503);
    assert_eq!(h.obj.st.borrow().packed_batch_calls, 1);
    let shared_bref = load_cur(&h.kv, bid, "shared-keep.bin")
      .await
      .blob_ref
      .expect("shared bref");
    let shared_cat = load_catalog(&h.kv, shared_bref.pack_id)
      .await
      .expect("shared cat");
    assert_eq!(shared_cat.live_byte, 32 * 1024);
    let got_keep = get(addr, "/mat-bkt/shared-keep.bin", creds).await;
    assert_eq!(got_keep.status, 200);
    assert_eq!(sha256(&got_keep.body), sha256(&keep_body));
    assert_eq!(
      del(addr, "/mat-bkt/shared-keep.bin", creds).await.status,
      204
    );
    assert!(scan_catalogs(&h.kv).await.is_empty());
    expire_retired_pack_intents(&h.kv).await;
    sweeper.flush_retired_packs().await.expect("flush retired");

    // 3. Low-live threshold isolation (75% kept vs 25% compacted), unsealed skip, and compact faults.
    let mut high_tasks = Vec::new();
    for i in 0..4_u8 {
      high_tasks.push(h.spawn_put(
        format!("/mat-bkt/high-{i}.bin"),
        make_payload(10 + i, 32 * 1024),
      ));
    }
    for task in high_tasks {
      assert_eq!(task.await.expect("join high").status, 200);
    }
    let high_pack = load_cur(&h.kv, bid, "high-0.bin")
      .await
      .blob_ref
      .expect("high bref")
      .pack_id;
    assert_eq!(del(addr, "/mat-bkt/high-3.bin", creds).await.status, 204);

    let mut low_tasks = Vec::new();
    let low0_body = make_payload(40, 32 * 1024);
    low_tasks.push(h.spawn_put(String::from("/mat-bkt/low-0.bin"), low0_body.clone()));
    for i in 1..4_u8 {
      low_tasks.push(h.spawn_put(
        format!("/mat-bkt/low-{i}.bin"),
        make_payload(40 + i, 32 * 1024),
      ));
    }
    for task in low_tasks {
      assert_eq!(task.await.expect("join low").status, 200);
    }
    let low_pack = load_cur(&h.kv, bid, "low-0.bin")
      .await
      .blob_ref
      .expect("low bref")
      .pack_id;
    assert_ne!(high_pack, low_pack);
    for i in 1..4_u8 {
      assert_eq!(
        del(addr, &format!("/mat-bkt/low-{i}.bin"), creds)
          .await
          .status,
        204
      );
    }

    // Plant an unsealed pack catalog row; compaction must skip it cleanly.
    let unsealed_key = pack_catalog_key(8_888);
    let unsealed_rec = PackCatalogRecord {
      bucket_id: 0,
      pack_id: 8_888,
      total_byte: 4096,
      live_byte: 512,
      sealed: false,
    };
    let fence = h.kv.shard_fence(&unsealed_key).expect("fence");
    let item = WriteItem {
      key: unsealed_key,
      op: WriteOp::Put(icode::encode(&unsealed_rec)),
      cond: WriteCond::IfAbsent,
    };
    h.kv
      .write_batch(&[fence], &[item], None)
      .await
      .expect("plant unsealed");

    let store = S3Store::new(h.kv.clone(), h.obj.clone()).expect("store");
    assert!(
      store
        .compact_packed_volume_by_id(8_888)
        .await
        .expect("unsealed compact")
        .is_none()
    );

    // ObjStore ENOSPC during compaction preserves old catalog, volume, and survivor payload.
    h.obj.fail_next_compact(ObjErr::Io(Box::new(IoError::new(
      ErrorKind::StorageFull,
      "ENOSPC",
    ))));
    let err = store
      .compact_low_live_packs(50, 10)
      .await
      .expect_err("ENOSPC compact must fail");
    assert_eq!(err.code(), S3ErrCode::InternalError);
    assert!(load_catalog(&h.kv, low_pack).await.is_some());
    assert!(h.obj.head(&volume_key(low_pack)).await.is_ok());

    // Healthy compaction migrates only the 25%-live pack and leaves the 75%-live pack untouched.
    let compacted = store
      .compact_low_live_packs(50, 10)
      .await
      .expect("compact low-live pack");
    assert_eq!(compacted.len(), 1);
    let new_low_pack = compacted[0];
    assert_ne!(new_low_pack, low_pack);
    assert!(load_catalog(&h.kv, low_pack).await.is_none());
    assert_eq!(
      load_catalog(&h.kv, new_low_pack)
        .await
        .expect("new low cat")
        .live_byte,
      32 * 1024
    );
    assert_eq!(
      load_catalog(&h.kv, high_pack)
        .await
        .expect("high cat")
        .live_byte,
      3 * 32 * 1024
    );
    let got_low = get(addr, "/mat-bkt/low-0.bin", creds).await;
    assert_eq!(got_low.status, 200);
    assert_eq!(sha256(&got_low.body), sha256(&low0_body));
    for i in 0..3_u8 {
      let got = get(addr, &format!("/mat-bkt/high-{i}.bin"), creds).await;
      assert_eq!(got.status, 200);
      assert_eq!(sha256(&got.body), sha256(&make_payload(10 + i, 32 * 1024)));
    }

    // KV commit failure during compaction cleans up the uncommitted new volume without leaking it.
    let mut low2_tasks = Vec::new();
    for i in 0..2_u8 {
      low2_tasks.push(h.spawn_put(
        format!("/mat-bkt/low2-{i}.bin"),
        make_payload(70 + i, 32 * 1024),
      ));
    }
    for task in low2_tasks {
      assert_eq!(task.await.expect("join low2").status, 200);
    }
    let low2_pack = load_cur(&h.kv, bid, "low2-0.bin")
      .await
      .blob_ref
      .expect("low2 bref")
      .pack_id;
    assert_eq!(del(addr, "/mat-bkt/low2-1.bin", creds).await.status, 204);
    h.kv.fail_next_compact_commit();
    let err = store
      .compact_packed_volume_by_id(low2_pack)
      .await
      .expect_err("compact KV fault must fail");
    assert_eq!(err.code(), S3ErrCode::ServiceUnavailable);
    assert!(load_catalog(&h.kv, low2_pack).await.is_some());
    let pack_page = h
      .obj
      .list_page(&ListPageReq::prefix("pack/", 64))
      .await
      .expect("list packs");
    assert_eq!(
      pack_page.item_li.len(),
      2,
      "only high_pack and new_low_pack should remain, with zero orphan new_pack"
    );

    h.shutdown().await;
  }));
}

#[hio::test]
async fn os2_02_pack_undetermined_commit_keeps_pack_and_reclaims_rollback()
-> Result<(), Box<dyn StdError>> {
  let h = Harness::start(
    "undet-pack",
    "undetpack",
    b"secret-undet-pack",
    Some((PACK_TARGET_BYTES, 20)),
  )
  .await;
  let outcome = run_undetermined_commit_case(&h).await;
  h.shutdown().await;
  outcome
}

async fn run_undetermined_commit_case(h: &Harness) -> Result<(), Box<dyn StdError>> {
  let addr = h.addr;
  let creds = h.creds();
  let bid = h.bucket("undet-bkt").await;

  // 1. Commit landed but the reply was lost: the packed needle must stay readable.
  let keep_body = make_payload(201, 24 * 1024);
  h.kv
    .fail_pub_undetermined_committed_for_key(object_current_key(bid, "keep.bin"));
  let resp = put(addr, "/undet-bkt/keep.bin", creds, &[], &keep_body).await;
  assert_eq!(
    resp.status,
    500,
    "undetermined committed PUT must fail closed: {}",
    resp.body_str()
  );
  let cur = load_cur(&h.kv, bid, "keep.bin").await;
  assert_eq!(cur.placement, Placement::Pack);
  let keep_bref = cur.blob_ref.clone().ok_or("packed keep blob_ref missing")?;
  assert!(keep_bref.packed);
  assert_ne!(keep_bref.pack_id, 0);
  assert_eq!(
    load_catalog(&h.kv, keep_bref.pack_id)
      .await
      .map(|cat| cat.live_byte),
    Some(24 * 1024)
  );
  let got = get(addr, "/undet-bkt/keep.bin", creds).await;
  assert_eq!(
    got.status,
    200,
    "committed packed object must stay readable: {}",
    got.body_str()
  );
  assert_eq!(sha256(&got.body), sha256(&keep_body));

  let store = S3Store::new(h.kv.clone(), h.obj.clone())?;
  assert_eq!(store.sweep_write_intents().await.ok(), Some(0));
  assert_eq!(
    load_catalog(&h.kv, keep_bref.pack_id)
      .await
      .map(|cat| cat.live_byte),
    Some(24 * 1024)
  );
  let got = get(addr, "/undet-bkt/keep.bin", creds).await;
  assert_eq!(got.status, 200);
  assert_eq!(sha256(&got.body), sha256(&keep_body));

  // 2. Commit rolled back but the reply was lost: revocation releases the packed needle.
  let gone_body = make_payload(202, 24 * 1024);
  h.kv
    .fail_pub_undetermined_rollback_for_key(object_current_key(bid, "gone.bin"));
  let resp = put(addr, "/undet-bkt/gone.bin", creds, &[], &gone_body).await;
  assert_eq!(
    resp.status,
    500,
    "undetermined rolled-back PUT must fail: {}",
    resp.body_str()
  );
  assert!(matches!(
    h.kv
      .get(&object_current_key(bid, "gone.bin"), None, None)
      .await,
    Ok(None)
  ));
  let cats_before = scan_catalogs(&h.kv).await;
  let gone_pack = cats_before
    .iter()
    .find(|cat| cat.pack_id != keep_bref.pack_id)
    .map(|cat| cat.pack_id)
    .ok_or("rolled-back pack catalog missing")?;
  assert_eq!(
    load_catalog(&h.kv, gone_pack)
      .await
      .map(|cat| cat.live_byte),
    Some(24 * 1024)
  );
  assert_eq!(store.sweep_write_intents().await.ok(), Some(1));
  assert!(h.obj.head(&volume_key(gone_pack)).await.is_ok());
  assert_eq!(store.sweep_write_intents().await.ok(), Some(1));
  assert!(load_catalog(&h.kv, gone_pack).await.is_none());
  assert_eq!(
    store.sweep_write_intents().await.ok(),
    Some(0),
    "already released packed needle must not be reclaimed twice"
  );
  assert_eq!(
    load_catalog(&h.kv, keep_bref.pack_id)
      .await
      .map(|cat| cat.live_byte),
    Some(24 * 1024)
  );
  expire_retired_pack_intents(&h.kv).await;
  store.flush_retired_packs().await?;
  assert!(matches!(
    h.obj.head(&volume_key(gone_pack)).await,
    Err(ObjErr::NotFound)
  ));
  let got = get(addr, "/undet-bkt/keep.bin", creds).await;
  assert_eq!(got.status, 200);
  assert_eq!(sha256(&got.body), sha256(&keep_body));

  Ok(())
}
