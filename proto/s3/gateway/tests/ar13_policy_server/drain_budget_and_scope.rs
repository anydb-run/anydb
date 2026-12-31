use super::*;

#[hio::test]
async fn ar42_01_shared_quota_cursors_isolated_and_scan_error_preserves_cursor() {
  let quota = Rc::new(S3QuotaLedger::default());
  let (kv_a, obj_a) = (FailScanKvStore::new(), FailDeleteObjStore::new());
  let (kv_b, obj_b) = (MemKvStore::new(), FailDeleteObjStore::new());
  let (u_a, u_b) = (
    Rc::new(S3UsageAccumulator::default()),
    Rc::new(S3UsageAccumulator::default()),
  );
  let s_a =
    S3Store::new_with_hooks(kv_a.clone(), obj_a.clone(), u_a, Rc::clone(&quota)).expect("a");
  let s_b = S3Store::new_with_hooks(kv_b.clone(), obj_b.clone(), u_b, quota).expect("b");

  // 8246 = 266 * 31 (> 8192) lands the cursor cleanly on the tail entry without mixing
  // remaining failing prefix entries into the final sweep round.
  let tail_a_mk = seed_tail_upload(&kv_a.inner, &obj_a, 8246, 9001).await;
  let _ = seed_tail_upload(&kv_b, &obj_b, 8246, 9002).await;
  assert!(
    sweep_err!(s_a) == S3ErrCode::InvalidArgument && sweep_err!(s_b) == S3ErrCode::InvalidArgument
  );
  sweep_until_ok!(s_b, 300);
  drop(s_b);

  kv_a.fail_on_nth_scan.set(1);
  assert!(sweep_err!(s_a) == S3ErrCode::ServiceUnavailable && kv_a.fail_on_nth_scan.get() == 0);
  sweep_until_ok!(s_a, 300);
  assert_drained(&kv_a.inner, &obj_a, &tail_a_mk, None).await;
}

#[hio::test]
async fn ar42_01_retired_bucket_budget_bounded_and_corrupt_upload_discarded() {
  let (kv, obj, store) = mem_store!();
  let bid = 42u64;
  let good_coord = part_coord(bid, 2, 1);
  put_coord(&obj, good_coord, b"blob").await;
  let (bkt_mk, mut items) = (cleanup_bucket_key(bid), Vec::with_capacity(35 * 256 + 4));
  items.extend([
    (bkt_mk.clone(), Vec::new()),
    (mp_upload_key(bid, 1), vec![0xff, 0x00, 0xfe]),
    (mp_upload_key(bid, 2), up_rec!()),
    (mp_part_key(bid, 2, 1), part_rec_val(1, Some(good_coord))),
  ]);
  items.extend(
    (0..(35 * 256usize)).map(|i| (mp_upload_index_key(bid, &format!("k-{i:05}"), 1), vec![1])),
  );
  put_kv_batches(&kv, items).await;

  let b0 = kv.scan_call_cnt();
  assert!(sweep_ok!(store) == 0 && kv.scan_call_cnt() - b0 <= 64);
  assert!(kv_get(&kv, &bkt_mk).await.is_some());
  for u in [1u64, 2u64] {
    assert_eq!(kv_get(&kv, &mp_upload_key(bid, u)).await, None);
  }
  assert!(blob_count(&obj, 16).await == 0 && sweep_ok!(store) == 1);
  assert_drained(&kv, &obj, &bkt_mk, Some(mp_upload_index_bucket_range(bid))).await;
}

#[hio::test]
async fn ar52_01_40_page_part_drain_bounded_and_resumes() {
  let (kv, obj, store) = mem_store!();
  let (bid, uid) = (55u64, 40u64);
  let huge_coord = part_coord(bid, uid, 1);
  put_coord(&obj, huge_coord, b"p1").await;
  let (mk, mut items) = (
    cleanup_upload_key(bid, uid),
    Vec::with_capacity(40 * 256 + 1),
  );
  items.extend([
    (mk.clone(), Vec::new()),
    (mp_part_key(bid, uid, 1), part_rec_val(1, Some(huge_coord))),
  ]);
  items.extend((2..=(40 * 256u32)).map(|pn| (mp_part_key(bid, uid, pn), part_rec_val(pn, None))));
  put_kv_batches(&kv, items).await;

  let b0 = kv.scan_call_cnt();
  assert!(
    sweep_ok!(store) == 0 && kv.scan_call_cnt() - b0 <= 64 && kv_get(&kv, &mk).await.is_some()
  );
  assert_eq!(sweep_ok!(store), 1);
  assert_drained(&kv, &obj, &mk, Some(mp_part_range(bid, uid))).await;
}

#[hio::test]
async fn ar52_01_corrupt_part_and_invalid_obj_key_discarded_without_blocking() {
  let (kv, obj, store) = mem_store!();
  let (bid, uid) = (66u64, 66u64);
  let good3 = part_coord(bid, uid, 3);
  put_coord(&obj, good3, b"ok").await;
  let mk = cleanup_upload_key(bid, uid);
  let items = vec![
    (mk.clone(), Vec::new()),
    (mp_part_key(bid, uid, 1), vec![0xff, 0x00, 0xaa]),
    (mp_part_key(bid, uid, 2), part_rec_val(2, None)),
    (mp_part_key(bid, uid, 3), part_rec_val(3, Some(good3))),
  ];
  put_kv_batches(&kv, items).await;
  assert_eq!(sweep_ok!(store), 1);
  assert_drained(&kv, &obj, &mk, Some(mp_part_range(bid, uid))).await;
}

#[hio::test]
async fn ar52_01_page2_scan_error_resumes_from_page2_without_rescanning_page1() {
  let (kv, obj) = (FailScanKvStore::new(), FailDeleteObjStore::new());
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  // 279 = 9 * 31 (> 256) drains all bucket-0 failing uploads across 9 rounds and parks on page 2.
  let tail_mk = seed_tail_upload(&kv.inner, &obj, 279, 9999).await;
  for _ in 0..9 {
    assert_eq!(sweep_err!(store), S3ErrCode::InvalidArgument);
  }
  *kv.fail_prefix.borrow_mut() = cleanup_upload_all_range().0;
  kv.fail_on_nth_scan.set(1);
  assert_eq!(sweep_err!(store), S3ErrCode::ServiceUnavailable);
  assert_eq!(kv.fail_on_nth_scan.get(), 0);
  kv.scan_starts.borrow_mut().clear();
  assert_eq!(sweep_ok!(store), 1);
  assert!(kv.scan_starts.borrow()[0] > cleanup_upload_key(0, 255));
  assert_drained(&kv.inner, &obj, &tail_mk, None).await;
}

async fn seed_ar62_parts(
  kv: &MemKvStore,
  obj: &FailDeleteObjStore,
  bid: u64,
  bkt: bool,
  parts: u32,
) -> Vec<u8> {
  let tail_mk = if bkt {
    cleanup_bucket_key(bid)
  } else {
    cleanup_upload_key(bid, 255)
  };
  let mut items = Vec::with_capacity(256 * (parts as usize + 1) + 1);
  if bkt {
    items.push((tail_mk.clone(), Vec::new()));
  }
  for i in 0..256u64 {
    let rec = if bkt {
      (mp_upload_key(bid, i), up_rec!())
    } else {
      (cleanup_upload_key(bid, i), Vec::new())
    };
    items.push(rec);
    for pn in 1..=parts {
      let c = part_coord(bid, i, pn);
      put_coord(obj, c, b"p").await;
      items.push((mp_part_key(bid, i, pn), part_rec_val(pn, Some(c))));
    }
  }
  put_kv_batches(kv, items).await;
  tail_mk
}

#[hio::test]
async fn ar62_01_nonfull_part_pages_respect_round_scan_budget() {
  let (kv, obj, store) = mem_store!();
  let b0 = kv.scan_call_cnt();
  let last_up = seed_ar62_parts(&kv, &obj, 70, false, 10).await;
  // 32 upload/part pages + 1 empty retired-bucket scan + 1 empty write-intent scan = 34.
  assert!(sweep_ok!(store) < 256 && kv.scan_call_cnt() - b0 <= 34);
  assert!(kv_get(&kv, &last_up).await.is_some());
  let b1 = kv.scan_call_cnt();
  let bkt_mk = seed_ar62_parts(&kv, &obj, 71, true, 10).await;
  assert!(sweep_ok!(store) < 256 && kv.scan_call_cnt() - b1 <= 64);
  // A contiguous bucket scan drains 256 small uploads in one round.
  assert!(kv_get(&kv, &bkt_mk).await.is_none());
  assert!(kv_scan(&kv, mp_part_range(71, 255)).await.is_empty());
  // More than 32 full pages must leave a resumable marker.
  let bkt_mk = seed_ar62_parts(&kv, &obj, 72, true, 34).await;
  let b2 = kv.scan_call_cnt();
  // 32 upload/part pages + 32 retired-bucket pages + 1 empty write-intent scan = 65.
  assert!(sweep_ok!(store) < 256 && kv.scan_call_cnt() - b2 <= 65);
  assert!(kv_get(&kv, &bkt_mk).await.is_some());
  assert!(kv_scan(&kv, mp_part_range(72, 0)).await.is_empty());
  assert!(kv_get(&kv, &mp_part_key(72, 255, 34)).await.is_some());
  for _ in 0..32 {
    if sweep_ok!(store) == 0 && kv_get(&kv, &bkt_mk).await.is_none() {
      break;
    }
  }
  assert_drained(&kv, &obj, &bkt_mk, Some(cleanup_upload_all_range())).await;
}

#[hio::test]
async fn retiring_bucket_must_not_clean_up_replacement_cors_route() {
  let (kv, _obj, store) = mem_store!();
  let old = 42u64;
  let tenant = 7u64;
  let route = cors_route_key("renew", tenant);
  let replacement = 43u64.to_be_bytes().to_vec();
  // A retired bucket's reverse record (CFG_CORS_ROUTE) outlives its name.
  let reverse = bucket_cfg_key(old, 10);
  put_kv_batches(
    &kv,
    vec![
      (cleanup_bucket_key(old), Vec::new()),
      (
        reverse.clone(),
        icode::encode(&(tenant, String::from("renew"))),
      ),
      (route.clone(), replacement.clone()),
    ],
  )
  .await;
  assert_eq!(sweep_ok!(store), 1);
  assert_eq!(kv_get(&kv, &reverse).await, None);
  assert_eq!(kv_get(&kv, &route).await, Some(replacement));
}

#[hio::test]
async fn corrupt_reverse_route_must_keep_the_cleanup_marker() {
  let (kv, _obj, store) = mem_store!();
  let key = cleanup_bucket_key(45);
  let reverse = bucket_cfg_key(45, 10);
  put_kv_batches(
    &kv,
    vec![(key.clone(), Vec::new()), (reverse.clone(), vec![0xff])],
  )
  .await;
  assert_eq!(sweep_err!(store), S3ErrCode::InternalError);
  assert!(kv_get(&kv, &key).await.is_some());
  assert_eq!(kv_get(&kv, &reverse).await, Some(vec![0xff]));
}

#[hio::test]
async fn retired_bucket_closes_upload_before_drain_and_resumes_orphan_parts() {
  let (kv, obj, store) = mem_store!();
  let bid = 43;
  let marker = cleanup_bucket_key(bid);
  let upload = mp_upload_key(bid, 7);
  let part = mp_part_key(bid, 7, 1);
  let orphan = mp_part_key(bid, 8, 1);
  let adjacent = mp_part_key(bid + 1, 7, 1);
  let first = part_coord(bid, 7, 1);
  let late = part_coord(bid, 8, 1);
  put_coord(&obj, first, b"a").await;
  put_coord(&obj, late, b"b").await;
  put_kv_batches(
    &kv,
    vec![
      (marker.clone(), Vec::new()),
      (upload.clone(), up_rec!()),
      (part.clone(), part_rec_val(1, Some(first))),
      (orphan.clone(), part_rec_val(1, Some(late))),
      (adjacent.clone(), part_rec_val(1, None)),
    ],
  )
  .await;
  *obj.fail_key_substr.borrow_mut() = Some(first.to_obj_key().unwrap().as_str().to_owned());
  store
    .sweep_pending_cleanups(None)
    .await
    .expect_err("injected object delete failure");
  assert!(
    kv_get(&kv, &upload).await.is_none(),
    "late UploadPart can still publish during drain"
  );
  assert!(kv_get(&kv, &part).await.is_some());
  assert!(kv_get(&kv, &marker).await.is_some());
  *obj.fail_key_substr.borrow_mut() = None;
  let cold = S3Store::new(kv.clone(), obj.clone()).unwrap();
  assert_eq!(sweep_ok!(cold), 1);
  assert_drained(&kv, &obj, &marker, Some(mp_part_range(bid, 7))).await;
  assert!(kv_get(&kv, &orphan).await.is_none());
  assert!(kv_get(&kv, &adjacent).await.is_some());
  assert_eq!(sweep_ok!(cold), 0);
}

#[hio::test]
async fn part_cleanup_must_not_delete_a_blob_outside_its_scope() {
  let bid = 43;
  let retired = cleanup_bucket_key(bid);
  let upload = cleanup_upload_key(bid, 7);
  for (marker, number, coord) in [
    (&retired, 1, part_coord(bid + 1, 7, 1)),
    (
      &retired,
      1,
      ScopedBlobCoord::new(TenantId::ROOT, bid, BLOB_KIND_OBJECT, "object", 1),
    ),
    (&upload, 1, part_coord(bid, 8, 1)),
    (&upload, 1, part_coord(bid, 7, 2)),
    // Even a consistent record and coordinate cannot override the KV key.
    (&upload, 2, part_coord(bid, 7, 2)),
  ] {
    let (kv, obj, store) = mem_store!();
    let key = mp_part_key(bid, 7, 1);
    let row = part_rec_val(number, Some(coord));
    put_coord(&obj, coord, b"keep").await;
    put_kv_batches(
      &kv,
      vec![(marker.clone(), Vec::new()), (key.clone(), row.clone())],
    )
    .await;

    assert_eq!(sweep_err!(store), S3ErrCode::InternalError);
    assert_eq!(obj.delete_calls.get(), 0);
    let blob = obj.get(&coord.to_obj_key().unwrap()).await.unwrap();
    assert_eq!(blob.data, b"keep");
    assert_eq!(kv_get(&kv, &key).await, Some(row));
    assert!(kv_get(&kv, marker).await.is_some());
  }
}

#[hio::test]
async fn gateway_cleanup_scope_preserves_live_object_across_restart() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = gw::init_plane(kv.clone()).await;
  let (_tid, _session, ak, sk) =
    setup_tenant_owner(&plane, "ar13-scope", "ar13sc", b"secret").await;
  let (addr, host, stop, srv) = gw::start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());

  let mk_bkt = send_signed((addr, &host), "PUT", "/sc-bkt", creds, &[], b"").await;
  assert_eq!(mk_bkt.status, 200);
  let put = send_signed(
    (addr, &host),
    "PUT",
    "/sc-bkt/keep.txt",
    creds,
    &[],
    b"live",
  )
  .await;
  assert_eq!(put.status, 200);
  let miss = send_signed((addr, &host), "GET", "/sc-bkt/missing.txt", creds, &[], b"").await;
  assert_s3_err(&miss, 404, "NoSuchKey", "missing object");

  let init = send_signed(
    (addr, &host),
    "POST",
    "/sc-bkt/aborted?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
  let part = send_signed(
    (addr, &host),
    "PUT",
    &format!("/sc-bkt/aborted?partNumber=1&uploadId={uid}"),
    creds,
    &[],
    b"part-1",
  )
  .await;
  assert_eq!(part.status, 200);
  let abort = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/sc-bkt/aborted?uploadId={uid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(abort.status, 204);

  let store = S3Store::new(kv, obj).expect("store");
  let _ = sweep_ok!(store);
  let got = send_signed((addr, &host), "GET", "/sc-bkt/keep.txt", creds, &[], b"").await;
  assert_eq!((got.status, got.body.as_slice()), (200, b"live".as_slice()));

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn gv1_24_partial_cleanup_error_not_swallowed_and_retired_obj_committed_before_delete() {
  // 1. Even when done > 0 cleanups succeed, sweep_pending_cleanups surfaces first_err.
  let (kv, obj, store) = mem_store!();
  let p1 = part_coord(51, 1, 1);
  let p2 = part_coord(52, 2, 1);
  put_coord(&obj, p1, b"ok").await;
  put_coord(&obj, p2, b"fail").await;
  put_kv_batches(
    &kv,
    vec![
      (cleanup_upload_key(51, 1), Vec::new()),
      (mp_part_key(51, 1, 1), part_rec_val(1, Some(p1))),
      (cleanup_upload_key(52, 2), Vec::new()),
      (mp_part_key(52, 2, 1), part_rec_val(1, Some(p2))),
    ],
  )
  .await;
  *obj.fail_key_substr.borrow_mut() = Some(p2.to_obj_key().unwrap().as_str().to_owned());
  assert_eq!(sweep_err!(store), S3ErrCode::InvalidArgument);
  assert!(kv_get(&kv, &cleanup_upload_key(51, 1)).await.is_none());
  assert!(kv_get(&kv, &cleanup_upload_key(52, 2)).await.is_some());
  assert_eq!(blob_count(&obj, 16).await, 1);

  *obj.fail_key_substr.borrow_mut() = None;
  assert_eq!(sweep_ok!(store), 1);
  assert_eq!(blob_count(&obj, 16).await, 0);

  // 2. drain_retired_bucket_objects commits KV deletions + revoked intents BEFORE obj.delete.
  let (kv2, obj2, ak, sk) = setup_sweep_env("gv124-ret", "gv124r", b"secret-gv124-retired").await;
  let (addr, host, stop, srv) = gw::start_gateway_with_obj(kv2.clone(), obj2.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());
  assert_eq!(
    send_signed((addr, &host), "PUT", "/ret-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let big = vec![0x5a_u8; 300 * 1024];
  assert_eq!(
    send_signed((addr, &host), "PUT", "/ret-bkt/big1.bin", creds, &[], &big)
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/ret-bkt/big2.bin", creds, &[], &big)
      .await
      .status,
    200
  );
  let puts = obj2.recorded_puts.borrow().clone();
  assert_eq!(puts.len(), 2);
  let mut segs = puts[0].split('/');
  assert_eq!(segs.next(), Some("tenant"));
  let _ = segs.next();
  assert_eq!(segs.next(), Some("bucket"));
  let bid: u64 = segs.next().expect("bid seg").parse().expect("u64");
  *obj2.fail_key_substr.borrow_mut() = Some(puts[1].clone());
  put_kv_batches(&kv2, vec![(cleanup_bucket_key(bid), Vec::new())]).await;

  let store2 = S3Store::new(kv2.clone(), obj2.clone()).expect("store2");
  assert_eq!(sweep_err!(store2), S3ErrCode::InvalidArgument);
  // KV rows were already committed before remote ObjStore deletes ran.
  assert!(kv_scan(&kv2, bucket_object_range(bid)).await.is_empty());
  assert_eq!(blob_count(&obj2, 16).await, 1);

  *obj2.fail_key_substr.borrow_mut() = None;
  let _ = sweep_ok!(store2);
  assert_eq!(blob_count(&obj2, 16).await, 0);

  stop.trigger();
  let _ = srv.await;
}
