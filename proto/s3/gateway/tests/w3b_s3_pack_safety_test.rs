//! Regression tests for W3-B pack lifecycle, Undetermined fault safety, and grace invariants:
//! - `GV6_86`: Compaction `KvErr::Undetermined` preserves sealed target volume & ownership claim
//! - `GV6_90`: Dropped writer does not bypass the retired-pack grace window
//! - `GV6_104`: `arm_packed_intent` `KvErr::Undetermined` avoids double-free on `PUT` and `CopyObject`
//! - `GV6_110`: `seal_pack_chunk` survives `Undetermined` without `pack_live_delta` pollution and
//!   reclaims orphan volumes via `flush_retired_packs` after future drop

mod common;
#[path = "common/gw_plane.rs"]
mod gw_plane;
#[path = "w3b_s3_pack_safety/harness.rs"]
mod harness;
#[path = "common/pack_intent.rs"]
mod pack_intent;
#[path = "os2_02_pack_e2e/pack_store.rs"]
mod pack_store;

use core::{error::Error, pin::pin, time::Duration};
use std::rc::Rc;

use anydb_obj_s3::{
  PackCatalogRecord,
  key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX, pack_catalog_key},
};
use anydb_s3_gateway::{
  S3ErrCode, S3Store,
  meta::{
    BLOB_KIND_OBJECT, DEFAULT_BUCKET_NS, ScopedBlobCoord, WriteIntentRecord, WriteIntentState,
  },
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_obj::{ObjStorageStats, ObjStore};
use anydb_spi_type::EngineId;
use common::{send_signed, setup_tenant_owner};
use gw_plane::init_plane;
use harness::{
  FaultKind, PackFaultKv, PackFaultObjStore, pack_vol_key, scan_pack_catalogs, scan_write_intents,
  start_gw,
};
use hio::{
  Either, select,
  sync::Notify,
  time::{sleep, timeout},
};
use pack_intent::expire_retired_pack_intents;

#[hio::test]
async fn gv6_90_110_retired_grace_undetermined_catalog_and_future_drop()
-> Result<(), Box<dyn Error>> {
  let kv = PackFaultKv::default();
  let obj = PackFaultObjStore::default();
  let inner_kv = kv.inner.clone();

  // 1. GV6_110 (Rollback + GV6_90 grace): Undetermined failure on seal_pack_chunk catalog write
  //    retains retired_pack_intent and leaves the physical volume intact until expired flush.
  let writer = S3Store::new(kv.clone(), obj.clone())?;
  kv.arm(FaultKind::CatalogUndeterminedRollback);
  let fail_seal = writer
    .submit_packed_needle(101, vec![0x11_u8; 20 * 1024])
    .await;
  assert!(fail_seal.is_err(), "Undetermined catalog commit must fail");

  let retired_rows = inner_kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 2],
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3],
        16,
      ),
      None,
      None,
    )
    .await?;
  assert_eq!(
    retired_rows.len(),
    1,
    "pre-armed retired_pack_intent must survive Undetermined catalog write"
  );
  let rec: WriteIntentRecord = icode::decode(&retired_rows[0].val)?;
  let pack_vol = pack_vol_key(rec.coord.ver);
  assert!(
    obj.head(&pack_vol).await.is_ok(),
    "pack volume must not be deleted on Undetermined catalog outcome"
  );

  // GV6_90: dropping writer MUST NOT bypass the grace window before expiration.
  drop(writer);
  let peer = S3Store::new(kv.clone(), obj.clone())?;
  assert_eq!(peer.flush_retired_packs().await?, 0);
  assert!(obj.head(&pack_vol).await.is_ok());

  // GV6_110: if catalog still shows live_byte > 0, reclaim_empty_pack refuses deletion.
  let fake_cat = PackCatalogRecord {
    bucket_id: 0,
    pack_id: rec.coord.ver,
    live_byte: 4096,
    total_byte: 20_480,
    sealed: true,
  };
  let cat_key = pack_catalog_key(rec.coord.ver);
  let f = inner_kv.shard_fence(&cat_key)?;
  let mut t_cat = inner_kv.begin(None).await?;
  t_cat.put(cat_key.clone(), icode::encode(&fake_cat))?;
  t_cat.commit(&[f], None).await?;
  expire_retired_pack_intents(&inner_kv).await;
  let refuse = peer
    .flush_retired_packs()
    .await
    .expect_err("reclaim_empty_pack must refuse live_byte > 0 catalog");
  assert_eq!(refuse.code(), S3ErrCode::InternalError);
  assert!(obj.head(&pack_vol).await.is_ok());

  // Remove synthetic live catalog -> flush_retired_packs now deletes the truly empty volume.
  let mut t_del = inner_kv.begin(None).await?;
  t_del.delete(cat_key)?;
  t_del.commit(&[f], None).await?;
  assert!(peer.flush_retired_packs().await? >= 1);
  assert!(obj.head(&pack_vol).await.is_err());

  // 2. GV6_110 (Committed catalog + Undetermined): pack_key is NOT deleted and subsequent GC
  //    emits exactly one cancelling -live_byte delta without polluting pack_live_delta.
  let kv_c = PackFaultKv::default();
  let obj_c = PackFaultObjStore::default();
  let inner_kv_c = kv_c.inner.clone();
  let store_c = S3Store::new(kv_c.clone(), obj_c.clone())?;
  let _ = obj_c.take_pack_deltas();
  kv_c.arm(FaultKind::CatalogUndeterminedCommitted);
  let res_c = store_c
    .submit_packed_needle(202, vec![0x22_u8; 20 * 1024])
    .await;
  assert!(res_c.is_err(), "Undetermined catalog write must error");
  let cats_c = scan_pack_catalogs(&inner_kv_c).await?;
  assert_eq!(cats_c.len(), 1);
  assert_eq!(cats_c[0].live_byte, 20 * 1024);
  let pack_vol_c = pack_vol_key(cats_c[0].pack_id);
  assert!(
    obj_c.head(&pack_vol_c).await.is_ok(),
    "pack_key must not be deleted on Undetermined catalog commit"
  );
  assert!(
    obj_c.take_pack_deltas().is_empty(),
    "no pack_live_delta emitted before GC"
  );
  assert_eq!(obj_c.stats().pack_live_bytes, 20 * 1024);

  // Compaction GC observes zero live PackObjRefs and emits exactly -(20 * 1024) once.
  assert_eq!(
    store_c
      .compact_packed_volume_by_id(cats_c[0].pack_id)
      .await?,
    None
  );
  let gc_deltas = obj_c.take_pack_deltas();
  assert_eq!(gc_deltas, vec![(0, -(20 * 1024))]);
  assert_eq!(obj_c.stats().pack_live_bytes, 0);
  expire_retired_pack_intents(&inner_kv_c).await;
  assert!(store_c.flush_retired_packs().await? >= 1);
  assert!(obj_c.head(&pack_vol_c).await.is_err());
  assert_eq!(obj_c.stats(), ObjStorageStats::default());

  // 3. GV6_110 (Future drop): drop submit_packed_needle after put_packed_batch completes and before
  //    write_pack_catalog_row returns; flush_retired_packs reclaims the orphan pack_key after grace.
  let kv_d = PackFaultKv::default();
  let obj_d = PackFaultObjStore::default();
  let inner_kv_d = kv_d.inner.clone();
  let store_d = S3Store::new(kv_d.clone(), obj_d.clone())?;
  let ready = Rc::new(Notify::new());
  kv_d.arm(FaultKind::PauseCatalogWrite(Rc::clone(&ready)));
  {
    let mut submit_fut = pin!(store_d.submit_packed_needle(303, vec![0x33_u8; 24 * 1024]));
    let mut wait_ready = pin!(timeout(Duration::from_secs(3), ready.notified()));
    match select(submit_fut.as_mut(), wait_ready.as_mut()).await {
      Either::Left(_) => panic!("submit_packed_needle must pause in write_pack_catalog_row"),
      Either::Right(res) => res.expect("write_pack_catalog_row entered write_batch"),
    }
    // Dropping submit_fut here simulates cancelling leader after put_packed_batch completed.
  }
  assert!(scan_pack_catalogs(&inner_kv_d).await?.is_empty());
  let orphan_intents = inner_kv_d
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 2],
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3],
        16,
      ),
      None,
      None,
    )
    .await?;
  assert_eq!(orphan_intents.len(), 1);
  let orphan_rec: WriteIntentRecord = icode::decode(&orphan_intents[0].val)?;
  let orphan_vol = pack_vol_key(orphan_rec.coord.ver);
  assert!(obj_d.head(&orphan_vol).await.is_ok());

  // Before grace expires, flush_retired_packs keeps the volume; after grace, it deletes it.
  assert_eq!(store_d.flush_retired_packs().await?, 0);
  assert!(obj_d.head(&orphan_vol).await.is_ok());
  expire_retired_pack_intents(&inner_kv_d).await;
  assert!(store_d.flush_retired_packs().await? >= 1);
  assert!(obj_d.head(&orphan_vol).await.is_err());

  Ok(())
}

#[hio::test]
async fn gv6_104_arm_packed_intent_undetermined_put_and_copy_no_double_free()
-> Result<(), Box<dyn Error>> {
  let kv = PackFaultKv::default();
  let obj = PackFaultObjStore::default();
  let inner_kv = kv.inner.clone();
  let plane = init_plane(inner_kv.clone()).await;
  let (tid, _sess, ak, sk) = setup_tenant_owner(&plane, "gvp", "gvp", b"gvp-sec").await;
  let (addr, host, stop, srv) = start_gw(kv.clone(), obj.clone(), Some((64 * 1024, 50))).await?;
  let sweeper = S3Store::new(kv.clone(), obj.clone())?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/p-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let res = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "p-bkt")
    .await?
    .ok_or("missing bucket")?;
  let bucket_id = res.resource_id;

  // Path 1: PUT (`pack_ingest`) sharing one pack volume between live `a.bin` and aborted `b.bin`.
  let payload_a = vec![0x5a_u8; 24 * 1024];
  let payload_b = vec![0x6b_u8; 24 * 1024];
  let b_hash = ScopedBlobCoord::new(tid, bucket_id, BLOB_KIND_OBJECT, "b.bin", 0).key_hash;
  kv.arm(FaultKind::IntentUndeterminedCommitted(b_hash));

  let (resp_a, resp_b) = hio::join(
    send_signed((addr, &host), "PUT", "/p-bkt/a.bin", creds, &[], &payload_a),
    send_signed((addr, &host), "PUT", "/p-bkt/b.bin", creds, &[], &payload_b),
  )
  .await;
  assert_eq!(resp_a.status, 200, "live PUT must succeed");
  assert!(
    resp_b.status >= 500,
    "Undetermined intent PUT must return 5xx, got {}",
    resp_b.status
  );

  let cats_1 = scan_pack_catalogs(&inner_kv).await?;
  assert_eq!(cats_1.len(), 1, "both needles must share one pack volume");
  let pack1_id = cats_1[0].pack_id;
  assert_eq!(
    cats_1[0].live_byte,
    48 * 1024,
    "Undetermined arm_packed_write_intent must NOT prematurely decrement cat.live_byte"
  );
  assert_eq!(scan_write_intents(&inner_kv).await?.len(), 1);

  // Round 1 sweep: Armed -> Revoked, live_byte remains 48 KiB.
  assert_eq!(sweeper.sweep_write_intents().await?, 1);
  let intents_r1 = scan_write_intents(&inner_kv).await?;
  assert_eq!(intents_r1.len(), 1);
  assert_eq!(intents_r1[0].state, WriteIntentState::Revoked);
  let cats_r1 = scan_pack_catalogs(&inner_kv).await?;
  assert_eq!(cats_r1[0].live_byte, 48 * 1024);

  // Round 2 sweep: Revoked releases needle B once -> cat.live_byte == 24 KiB, pack intact, A readable.
  assert_eq!(sweeper.sweep_write_intents().await?, 1);
  assert!(scan_write_intents(&inner_kv).await?.is_empty());
  let cats_r2 = scan_pack_catalogs(&inner_kv).await?;
  assert_eq!(cats_r2.len(), 1);
  assert_eq!(cats_r2[0].pack_id, pack1_id);
  assert_eq!(cats_r2[0].live_byte, 24 * 1024);
  assert!(obj.head(&pack_vol_key(pack1_id)).await.is_ok());
  let got_a = send_signed((addr, &host), "GET", "/p-bkt/a.bin", creds, &[], b"").await;
  assert_eq!(got_a.status, 200);
  assert_eq!(got_a.body, payload_a);

  // Path 2: CopyObject (`pack_ops`) sharing one pack volume between live `ca.bin` and aborted `cb.bin`.
  let src_plain = vec![0x7c_u8; 24 * 1024];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/p-bkt/src.bin",
      creds,
      &[],
      &src_plain
    )
    .await
    .status,
    200
  );

  let payload_ca = vec![0x8d_u8; 24 * 1024];
  let cb_hash = ScopedBlobCoord::new(tid, bucket_id, BLOB_KIND_OBJECT, "cb.bin", 0).key_hash;
  // SSE-C destination triggers re-encrypting copy through pack_ops::write_packed_for_copy.
  let copy_hdrs = [
    ("x-amz-copy-source", "/p-bkt/src.bin"),
    ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
    (
      "x-amz-server-side-encryption-customer-key",
      "KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=",
    ),
    (
      "x-amz-server-side-encryption-customer-key-MD5",
      "SaaDheEjzuynJH8eW6AEpQ==",
    ),
  ];
  kv.arm(FaultKind::IntentUndeterminedCommitted(cb_hash));
  let (resp_ca, resp_cb) = hio::join(
    send_signed(
      (addr, &host),
      "PUT",
      "/p-bkt/ca.bin",
      creds,
      &[],
      &payload_ca,
    ),
    send_signed(
      (addr, &host),
      "PUT",
      "/p-bkt/cb.bin",
      creds,
      &copy_hdrs,
      b"",
    ),
  )
  .await;
  assert_eq!(resp_ca.status, 200, "live PUT in copy batch must succeed");
  assert!(
    resp_cb.status >= 500,
    "Undetermined intent CopyObject must return 5xx, got {}",
    resp_cb.status
  );

  // CHKAEAD1 36B header + 24 KiB plaintext + 16B GCM tag = 24_628B.
  let cb_stored_len = 24 * 1024 + 36 + 16;
  let cats_c0 = scan_pack_catalogs(&inner_kv).await?;
  let shared_cat = cats_c0
    .iter()
    .find(|c| c.live_byte == 24 * 1024 + cb_stored_len)
    .ok_or("missing shared pack catalog for CopyObject batch")?;
  let pack2_id = shared_cat.pack_id;

  // Two rounds of sweep_write_intents release only cb.bin, leaving ca.bin intact and readable.
  assert_eq!(sweeper.sweep_write_intents().await?, 1);
  assert_eq!(sweeper.sweep_write_intents().await?, 1);
  assert!(scan_write_intents(&inner_kv).await?.is_empty());

  let cats_c2 = scan_pack_catalogs(&inner_kv).await?;
  let pack2_cat = cats_c2
    .iter()
    .find(|c| c.pack_id == pack2_id)
    .ok_or("shared CopyObject pack_id must not be deleted")?;
  assert_eq!(pack2_cat.live_byte, 24 * 1024);
  assert!(obj.head(&pack_vol_key(pack2_id)).await.is_ok());

  let got_ca = send_signed((addr, &host), "GET", "/p-bkt/ca.bin", creds, &[], b"").await;
  assert_eq!(got_ca.status, 200);
  assert_eq!(got_ca.body, payload_ca);

  // Small sleep allows any background tasks to settle cleanly before shutdown.
  sleep(Duration::from_millis(5)).await;
  stop.trigger();
  srv.await.expect("join srv");
  Ok(())
}

#[hio::test]
async fn gv6_86_compaction_undetermined_retains_target_volume_and_claim()
-> Result<(), Box<dyn Error>> {
  let kv = PackFaultKv::default();
  let obj = PackFaultObjStore::default();
  let inner_kv = kv.inner.clone();
  let plane = init_plane(inner_kv.clone()).await;
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "gvc", "gvc", b"gvc-sec").await;
  let (addr, host, stop, srv) = start_gw(kv.clone(), obj.clone(), None).await?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/c-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  for name in ["keep.bin", "drop1.bin", "drop2.bin"] {
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        &format!("/c-bkt/{name}"),
        creds,
        &[],
        &vec![0x77_u8; 32 * 1024],
      )
      .await
      .status,
      200
    );
  }
  for name in ["drop1.bin", "drop2.bin"] {
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/c-bkt/{name}"),
        creds,
        &[],
        b"",
      )
      .await
      .status,
      204
    );
  }
  let cats = scan_pack_catalogs(&inner_kv).await?;
  assert_eq!(cats.len(), 1);
  let old_cat = cats[0].clone();

  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let dels_before = obj.deletes();
  kv.arm(FaultKind::CompactCommitUndeterminedRollback);
  let res = compactor.compact_packed_volume_by_id(old_cat.pack_id).await;
  assert!(
    res.is_err(),
    "Undetermined compaction commit must surface error"
  );

  // GV6_86: target claim and new volume must NOT be discarded on Undetermined commit!
  let targets = inner_kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3],
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 4],
        16,
      ),
      None,
      None,
    )
    .await?;
  assert_eq!(
    targets.len(),
    1,
    "CompactTarget claim must remain intact across KvErr::Undetermined"
  );
  assert_eq!(
    obj.deletes(),
    dels_before,
    "target volume delete must not run on Undetermined"
  );

  // Live object keep.bin remains readable.
  let got = send_signed((addr, &host), "GET", "/c-bkt/keep.bin", creds, &[], b"").await;
  assert_eq!((got.status, got.body.len()), (200, 32 * 1024));

  stop.trigger();
  srv.await.expect("join srv");
  Ok(())
}
