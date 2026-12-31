//! OS2_02 ST1 fault-injection matrix for pack volume writes, reads, and compaction.

use std::{
  io::{Error as IoError, ErrorKind},
  net::SocketAddr,
};

use anydb_base::crypto::sha256;
use anydb_mock_kv::MemKvStore;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{object_current_key, pack_catalog_key, pack_catalog_range},
};
use anydb_s3_gateway::{S3ErrCode, S3Store};
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjErr, ObjStore, PutCond};
use hio::Runtime;

use super::{
  Harness, NEEDLE_HDR_LEN,
  common::{HttpResp, send_signed},
  load_catalog, load_cur, make_payload,
  pack_intent::expire_retired_pack_intents,
  volume_key,
};

pub(super) async fn req(
  addr: SocketAddr,
  method: &str,
  path: &str,
  creds: (&str, &[u8]),
  hdrs: &[(&str, &str)],
  body: &[u8],
) -> HttpResp {
  let host = addr.to_string();
  send_signed((addr, &host), method, path, creds, hdrs, body).await
}

pub(super) async fn put(
  addr: SocketAddr,
  path: &str,
  creds: (&str, &[u8]),
  hdrs: &[(&str, &str)],
  body: &[u8],
) -> HttpResp {
  req(addr, "PUT", path, creds, hdrs, body).await
}

pub(super) async fn get(addr: SocketAddr, path: &str, creds: (&str, &[u8])) -> HttpResp {
  req(addr, "GET", path, creds, &[], b"").await
}

pub(super) async fn del(addr: SocketAddr, path: &str, creds: (&str, &[u8])) -> HttpResp {
  req(addr, "DELETE", path, creds, &[], b"").await
}

pub(super) async fn copy_obj(
  addr: SocketAddr,
  dst: &str,
  src: &str,
  creds: (&str, &[u8]),
) -> HttpResp {
  req(addr, "PUT", dst, creds, &[("x-amz-copy-source", src)], b"").await
}

#[test]
fn os2_02_pack_fault_put_io_enospc_and_short_write_leaves_clean_state() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let h = Harness::start(
      "fault-put",
      "faultput",
      b"secret-fault-put",
      false,
      Some((64 * 1024, 0)),
    )
    .await;
    let addr = h.addr;
    let creds = h.creds();
    let bid = h.bucket("fault-put-bkt").await;

    *h.obj.fail_batch_put.borrow_mut() = Some(ObjErr::Io(Box::new(IoError::new(
      ErrorKind::StorageFull,
      "ENOSPC",
    ))));
    let body = make_payload(81, 20 * 1024);
    let resp = put(addr, "/fault-put-bkt/k-enospc", creds, &[], &body).await;
    assert_eq!(
      resp.status,
      500,
      "ENOSPC pack seal must fail closed: {}",
      resp.body_str()
    );
    let (start, end) = pack_catalog_range();
    let rows = h
      .kv
      .scan(&KeyRange::forward(start, end, 64), None, None)
      .await
      .expect("scan catalog");
    assert!(
      rows.is_empty(),
      "failed pack seal must not write a catalog row"
    );
    assert!(
      h.kv
        .get(&object_current_key(bid, "k-enospc"), None, None)
        .await
        .expect("kv")
        .is_none(),
      "failed pack seal must not publish the object row"
    );

    *h.obj.fail_batch_put.borrow_mut() = Some(ObjErr::Io(Box::new(IoError::new(
      ErrorKind::WriteZero,
      "short write",
    ))));
    let resp = put(addr, "/fault-put-bkt/k-short", creds, &[], &body).await;
    assert_eq!(
      resp.status,
      500,
      "short-write pack seal must fail closed: {}",
      resp.body_str()
    );
    let (start, end) = pack_catalog_range();
    let rows = h
      .kv
      .scan(&KeyRange::forward(start, end, 64), None, None)
      .await
      .expect("scan catalog");
    assert!(
      rows.is_empty(),
      "short-write pack seal must not write a catalog row"
    );
    assert!(
      h.kv
        .get(&object_current_key(bid, "k-short"), None, None)
        .await
        .expect("kv")
        .is_none(),
      "short-write pack seal must not publish the object row"
    );

    let ok_body = make_payload(82, 20 * 1024);
    let resp = put(addr, "/fault-put-bkt/k-ok", creds, &[], &ok_body).await;
    assert_eq!(
      resp.status,
      200,
      "healthy pack PUT after cleared faults failed: {}",
      resp.body_str()
    );
    let got = get(addr, "/fault-put-bkt/k-ok", creds).await;
    assert_eq!(
      got.status,
      200,
      "healthy packed GET after cleared faults failed: {}",
      got.body_str()
    );
    assert_eq!(sha256(&got.body), sha256(&ok_body));
    h.shutdown().await;
  }));
}

#[test]
fn os2_02_pack_fault_get_detects_needle_crc_and_short_read_corruption() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let h = Harness::start(
      "fault-get",
      "faultget",
      b"secret-fault-get",
      false,
      Some((64 * 1024, 0)),
    )
    .await;
    let addr = h.addr;
    let creds = h.creds();
    let bid = h.bucket("fault-get-bkt").await;
    let body = make_payload(91, 20 * 1024);
    let resp = put(addr, "/fault-get-bkt/corrupt.bin", creds, &[], &body).await;
    assert_eq!(resp.status, 200, "packed PUT failed: {}", resp.body_str());
    let bref = load_cur(&h.kv, bid, "corrupt.bin")
      .await
      .blob_ref
      .expect("bref");
    let volume = volume_key(bref.pack_id);
    let orig = h.obj.inner.get(&volume).await.expect("volume").data;

    let mut bad = orig.clone();
    let flip_idx = (bref.offset as usize) + NEEDLE_HDR_LEN;
    bad[flip_idx] ^= 0xff;
    h.obj
      .inner
      .put(&volume, &bad, PutCond::overwrite())
      .await
      .expect("overwrite corrupt volume");
    let resp = get(addr, "/fault-get-bkt/corrupt.bin", creds).await;
    assert_eq!(
      resp.status,
      500,
      "needle CRC corruption must fail closed: {}",
      resp.body_str()
    );

    let short = &orig[..orig.len() - 64];
    h.obj
      .inner
      .put(&volume, short, PutCond::overwrite())
      .await
      .expect("overwrite truncated volume");
    let resp = get(addr, "/fault-get-bkt/corrupt.bin", creds).await;
    assert_eq!(
      resp.status,
      500,
      "truncated pack volume must fail closed: {}",
      resp.body_str()
    );

    h.obj
      .inner
      .put(&volume, &orig, PutCond::overwrite())
      .await
      .expect("restore volume");
    h.obj.corrupt_next_needle_payload.set(true);
    let resp = get(addr, "/fault-get-bkt/corrupt.bin", creds).await;
    assert_eq!(
      resp.status,
      500,
      "gateway payload CRC check must fail closed: {}",
      resp.body_str()
    );
    let got = get(addr, "/fault-get-bkt/corrupt.bin", creds).await;
    assert_eq!(
      got.status,
      200,
      "healthy packed GET after restoring volume failed: {}",
      got.body_str()
    );
    assert_eq!(sha256(&got.body), sha256(&body));
    h.shutdown().await;
  }));
}

#[test]
fn os2_02_pack_fault_compact_handles_corrupt_catalog_and_cleans_crash_orphan() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let h = Harness::start(
      "fault-compact",
      "faultcompact",
      b"secret-fault-compact",
      false,
      Some((1024 * 1024, 30)),
    )
    .await;
    let addr = h.addr;
    let creds = h.creds();
    let bid = h.bucket("fault-compact-bkt").await;

    let keep_body = make_payload(93, 20 * 1024);
    let drop_body = make_payload(94, 20 * 1024);
    let t1 = h.spawn_put("/fault-compact-bkt/keep.bin", &[], keep_body.clone());
    let t2 = h.spawn_put("/fault-compact-bkt/drop.bin", &[], drop_body);
    assert_eq!(t1.await.expect("put keep").status, 200);
    assert_eq!(t2.await.expect("put drop").status, 200);
    let keep_bref = load_cur(&h.kv, bid, "keep.bin")
      .await
      .blob_ref
      .expect("keep bref");
    let drop_bref = load_cur(&h.kv, bid, "drop.bin")
      .await
      .blob_ref
      .expect("drop bref");
    assert_eq!(
      keep_bref.pack_id, drop_bref.pack_id,
      "both objects must share one pack volume"
    );
    let valid_pack_id = keep_bref.pack_id;
    assert_eq!(
      del(addr, "/fault-compact-bkt/drop.bin", creds).await.status,
      204
    );

    let corrupt_key = pack_catalog_key(9_001);
    let fence = h.kv.shard_fence(&corrupt_key).expect("fence");
    let item = WriteItem {
      key: corrupt_key.clone(),
      op: WriteOp::Put(b"corrupt-catalog-bytes".to_vec()),
      cond: WriteCond::IfAbsent,
    };
    h.kv
      .write_batch(&[fence], &[item], None)
      .await
      .expect("plant corrupt catalog");

    let orphan_key = pack_catalog_key(9_002);
    let orphan = PackCatalogRecord {
      bucket_id: 0,
      pack_id: 9_002,
      total_byte: 4096,
      live_byte: 512,
      sealed: true,
    };
    let fence = h.kv.shard_fence(&orphan_key).expect("fence");
    let item = WriteItem {
      key: orphan_key.clone(),
      op: WriteOp::Put(icode::encode(&orphan)),
      cond: WriteCond::IfAbsent,
    };
    h.kv
      .write_batch(&[fence], &[item], None)
      .await
      .expect("plant orphan catalog");
    let orphan_volume = volume_key(9_002);
    h.obj
      .inner
      .put(
        &orphan_volume,
        b"crash-orphan-pack-volume",
        PutCond::overwrite(),
      )
      .await
      .expect("plant orphan volume");

    let compactor = S3Store::new(h.kv.clone(), h.obj.clone()).expect("compactor");
    let err = compactor
      .compact_packed_volume_by_id(9_001)
      .await
      .expect_err("corrupt catalog row must fail compaction");
    assert_eq!(
      err.code(),
      S3ErrCode::InternalError,
      "unexpected error: {}",
      err.message()
    );
    assert!(
      h.kv
        .get(&corrupt_key, None, None)
        .await
        .expect("kv")
        .is_some(),
      "corrupt catalog row must remain after failed compaction"
    );

    let batch_err = compactor
      .compact_low_live_packs(60, 10)
      .await
      .expect_err("corrupt catalog row must be reported after the whole batch");
    assert_eq!(
      batch_err.code(),
      S3ErrCode::InternalError,
      "unexpected batch error: {}",
      batch_err.message()
    );
    assert!(
      batch_err.message().contains("9001"),
      "batch error must locate the corrupt pack: {}",
      batch_err.message()
    );
    let compacted_pack_id = load_cur(&h.kv, bid, "keep.bin")
      .await
      .blob_ref
      .expect("keep bref after compaction")
      .pack_id;
    assert_ne!(
      compacted_pack_id, valid_pack_id,
      "healthy low-live pack must compact despite the corrupt catalog row"
    );
    assert!(
      load_catalog(&h.kv, valid_pack_id).await.is_none(),
      "old valid pack catalog must be retired"
    );
    assert!(
      load_catalog(&h.kv, 9_002).await.is_none(),
      "crash-orphan catalog must be cleaned"
    );
    assert_eq!(
      h.kv.get(&corrupt_key, None, None).await.expect("kv"),
      Some(b"corrupt-catalog-bytes".to_vec()),
      "corrupt catalog row must stay untouched"
    );
    let second_err = compactor
      .compact_low_live_packs(60, 10)
      .await
      .expect_err("corrupt catalog row must still be reported on the next pass");
    assert!(
      second_err.message().contains("9001"),
      "second batch error must locate the corrupt pack: {}",
      second_err.message()
    );
    assert_eq!(
      load_cur(&h.kv, bid, "keep.bin")
        .await
        .blob_ref
        .expect("keep bref after second pass")
        .pack_id,
      compacted_pack_id,
      "healthy compacted pack must migrate only once"
    );
    expire_retired_pack_intents(&h.kv).await;
    compactor
      .flush_retired_packs()
      .await
      .expect("flush retired packs");
    assert!(
      matches!(h.obj.inner.get(&orphan_volume).await, Err(ObjErr::NotFound)),
      "crash-orphan volume must be deleted"
    );
    let got = get(addr, "/fault-compact-bkt/keep.bin", creds).await;
    assert_eq!(
      got.status,
      200,
      "compacted packed GET failed: {}",
      got.body_str()
    );
    assert_eq!(sha256(&got.body), sha256(&keep_body));
    h.shutdown().await;
  }));
}

/// Writes one raw `PackCatalog` row with unchanged bytes and returns its encoded key.
async fn plant_raw_catalog(kv: &MemKvStore, pack_id: u64, val: &[u8]) -> Vec<u8> {
  let key = pack_catalog_key(pack_id);
  let fence = kv.shard_fence(&key).expect("fence");
  let item = WriteItem {
    key: key.clone(),
    op: WriteOp::Put(val.to_vec()),
    cond: WriteCond::IfAbsent,
  };
  kv.write_batch(&[fence], &[item], None)
    .await
    .expect("plant catalog row");
  key
}

#[test]
fn os2_02_pack_fault_batch_compact_isolates_head_and_tail_corrupt_catalogs() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let h = Harness::start(
      "fault-edges",
      "faultedges",
      b"secret-fault-edges",
      false,
      Some((1024 * 1024, 30)),
    )
    .await;
    let addr = h.addr;
    let creds = h.creds();
    let bid = h.bucket("fault-edges-bkt").await;
    const HEAD_CORRUPT_PACK: u64 = 0;
    const TAIL_CORRUPT_PACK: u64 = u64::MAX;

    let keep_body = make_payload(95, 20 * 1024);
    let drop_body = make_payload(96, 20 * 1024);
    let t1 = h.spawn_put("/fault-edges-bkt/keep.bin", &[], keep_body.clone());
    let t2 = h.spawn_put("/fault-edges-bkt/drop.bin", &[], drop_body);
    assert_eq!(t1.await.expect("put keep").status, 200);
    assert_eq!(t2.await.expect("put drop").status, 200);
    let keep_bref = load_cur(&h.kv, bid, "keep.bin")
      .await
      .blob_ref
      .expect("keep bref");
    let drop_bref = load_cur(&h.kv, bid, "drop.bin")
      .await
      .blob_ref
      .expect("drop bref");
    assert_eq!(
      keep_bref.pack_id, drop_bref.pack_id,
      "both objects must share one pack volume"
    );
    let valid_pack_id = keep_bref.pack_id;
    assert_eq!(
      del(addr, "/fault-edges-bkt/drop.bin", creds).await.status,
      204
    );

    let head_corrupt = b"head-corrupt-catalog-bytes".to_vec();
    let tail_corrupt = b"tail-corrupt-catalog-bytes".to_vec();
    // Allocated pack ids carry the epoch high bit, so pack 0 and `u64::MAX` are the extremes.
    let head_key = plant_raw_catalog(&h.kv, HEAD_CORRUPT_PACK, &head_corrupt).await;
    let tail_key = plant_raw_catalog(&h.kv, TAIL_CORRUPT_PACK, &tail_corrupt).await;
    let head_volume = volume_key(HEAD_CORRUPT_PACK);
    h.obj
      .inner
      .put(
        &head_volume,
        b"corrupt-head-pack-volume",
        PutCond::overwrite(),
      )
      .await
      .expect("plant head volume");
    let tail_volume = volume_key(TAIL_CORRUPT_PACK);
    h.obj
      .inner
      .put(
        &tail_volume,
        b"corrupt-tail-pack-volume",
        PutCond::overwrite(),
      )
      .await
      .expect("plant tail volume");

    let orphan_key = pack_catalog_key(9_002);
    let orphan = PackCatalogRecord {
      bucket_id: 0,
      pack_id: 9_002,
      total_byte: 4096,
      live_byte: 512,
      sealed: true,
    };
    let fence = h.kv.shard_fence(&orphan_key).expect("fence");
    let item = WriteItem {
      key: orphan_key.clone(),
      op: WriteOp::Put(icode::encode(&orphan)),
      cond: WriteCond::IfAbsent,
    };
    h.kv
      .write_batch(&[fence], &[item], None)
      .await
      .expect("plant orphan catalog");
    let orphan_volume = volume_key(9_002);
    h.obj
      .inner
      .put(
        &orphan_volume,
        b"crash-orphan-pack-volume",
        PutCond::overwrite(),
      )
      .await
      .expect("plant orphan volume");

    let compactor = S3Store::new(h.kv.clone(), h.obj.clone()).expect("compactor");
    let mut first_pack_id: Option<u64> = None;
    for round in 1..=2 {
      let err = compactor
        .compact_low_live_packs(60, 10)
        .await
        .expect_err("corrupt catalog rows must be reported after the batch");
      assert_eq!(
        err.code(),
        S3ErrCode::InternalError,
        "round {round} unexpected batch error: {}",
        err.message()
      );
      let msg = err.message();
      assert!(
        msg.contains(&format!("pack {}:", HEAD_CORRUPT_PACK)),
        "round {round} head corrupt row must be located: {msg}"
      );
      assert!(
        msg.contains(&format!("pack {}:", TAIL_CORRUPT_PACK)),
        "round {round} tail corrupt row must be located: {msg}"
      );
      assert_eq!(
        h.kv.get(&head_key, None, None).await.expect("kv"),
        Some(head_corrupt.clone()),
        "round {round} head corrupt row must stay untouched"
      );
      assert_eq!(
        h.kv.get(&tail_key, None, None).await.expect("kv"),
        Some(tail_corrupt.clone()),
        "round {round} tail corrupt row must stay untouched"
      );
      assert_eq!(
        h.obj
          .inner
          .get(&head_volume)
          .await
          .expect("head volume")
          .data,
        b"corrupt-head-pack-volume".as_slice(),
        "round {round} corrupt head volume must stay untouched"
      );
      assert_eq!(
        h.obj
          .inner
          .get(&tail_volume)
          .await
          .expect("tail volume")
          .data,
        b"corrupt-tail-pack-volume".as_slice(),
        "round {round} corrupt tail volume must stay untouched"
      );
      let cur_pack_id = load_cur(&h.kv, bid, "keep.bin")
        .await
        .blob_ref
        .expect("keep bref after round")
        .pack_id;
      assert_ne!(
        cur_pack_id, valid_pack_id,
        "round {round} healthy low-live pack must compact behind the corrupt rows"
      );
      if let Some(first) = first_pack_id {
        assert_eq!(
          cur_pack_id, first,
          "round {round} healthy low-live pack must migrate only once"
        );
      } else {
        first_pack_id = Some(cur_pack_id);
      }
    }

    let compacted_pack_id = first_pack_id.expect("round 1 compacted pack id");
    assert!(
      load_catalog(&h.kv, valid_pack_id).await.is_none(),
      "old valid pack catalog must be retired"
    );
    assert!(
      load_catalog(&h.kv, 9_002).await.is_none(),
      "crash-orphan catalog must be cleaned"
    );
    let (start, end) = pack_catalog_range();
    let rows = h
      .kv
      .scan(&KeyRange::forward(start, end, 64), None, None)
      .await
      .expect("scan catalog");
    let live_ids: Vec<u64> = rows
      .iter()
      .filter_map(|pair| icode::decode::<PackCatalogRecord>(&pair.val).ok())
      .map(|cat| cat.pack_id)
      .collect();
    assert_eq!(
      live_ids,
      vec![compacted_pack_id],
      "healthy pack must migrate exactly once across both rounds"
    );
    assert_eq!(
      rows.len(),
      3,
      "only the compacted pack and the two corrupt rows may remain"
    );
    expire_retired_pack_intents(&h.kv).await;
    compactor
      .flush_retired_packs()
      .await
      .expect("flush retired packs");
    assert!(
      matches!(h.obj.inner.get(&orphan_volume).await, Err(ObjErr::NotFound)),
      "crash-orphan volume must be deleted"
    );
    let got = get(addr, "/fault-edges-bkt/keep.bin", creds).await;
    assert_eq!(
      got.status,
      200,
      "compacted packed GET failed: {}",
      got.body_str()
    );
    assert_eq!(sha256(&got.body), sha256(&keep_body));
    h.shutdown().await;
  }));
}
