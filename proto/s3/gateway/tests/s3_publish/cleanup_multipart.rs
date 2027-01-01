use super::*;

#[hio::test]
async fn cleanup_intent_and_resource_retirement_are_atomic() {
  let kv = PublishStore {
    inner: MemKvStore::new(),
    fault: Rc::default(),
  };
  let plane = init_plane(kv.inner.clone()).await;
  let (tid, _, ak, sk) = setup_tenant_owner(&plane, "retiring", "retiring", b"retire-secret").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), MemObjStore::new(), None).await;
  assert_eq!(
    send_signed((addr, &host), "PUT", "/retiring", creds, &[], b"")
      .await
      .status,
    200
  );
  let bucket = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "retiring")
    .await
    .unwrap()
    .unwrap();
  let cors = b"<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
  assert_eq!(
    send_signed((addr, &host), "PUT", "/retiring?cors", creds, &[], cors)
      .await
      .status,
    200
  );
  let store = S3Store::new(kv.inner.clone(), MemObjStore::new()).unwrap();
  for (fault, committed) in [(PublishFault::Reject, false), (PublishFault::Lost, true)] {
    kv.fault.set(Some(fault));
    let resp = send_signed((addr, &host), "DELETE", "/retiring", creds, &[], b"").await;
    assert_s3_err(&resp, 500, "InternalError", "delete retiring bucket");
    assert!(kv.fault.take().is_none());
    let marker = kv
      .inner
      .get(&cleanup_bucket_key(bucket.resource_id), None, None)
      .await
      .unwrap();
    let active = plane.get_resource(tid, bucket.resource_id).await.unwrap();
    assert_eq!(marker.is_some(), committed);
    assert_eq!(
      active.is_none(),
      committed,
      "a visible cleanup marker must never target an active bucket"
    );
    store.sweep_pending_cleanups(None).await.unwrap();
    assert!(
      kv.inner
        .get(&cleanup_bucket_key(bucket.resource_id), None, None)
        .await
        .unwrap()
        .is_none()
    );
    let route = kv
      .inner
      .get(&cors_route_key("retiring", tid.get()), None, None)
      .await
      .unwrap();
    assert_eq!(route.is_none(), committed);
    if !committed {
      assert_eq!(
        send_signed((addr, &host), "GET", "/retiring?cors", creds, &[], b"")
          .await
          .status,
        200
      );
    }
  }
  let cold = TenantPlane::new(kv.inner.clone()).unwrap();
  let hub = EngineHub::new(S3BucketAdapter);
  assert_eq!(cold.recover_resources(&hub, tid).await.unwrap(), 1);
  assert_eq!(cold.recover_resources(&hub, tid).await.unwrap(), 0);
  assert!(
    cold
      .pending_retire_resources_of(tid)
      .await
      .unwrap()
      .is_empty()
  );
  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn complete_rejects_replaced_part_even_after_commit_retry() {
  let kv = PublishStore {
    inner: MemKvStore::new(),
    fault: Rc::default(),
  };
  let plane = init_plane(kv.inner.clone()).await;
  let (_, _, ak, sk) = setup_tenant_owner(&plane, "replaced", "replaced", b"replace-secret").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), MemObjStore::new(), None).await;
  assert_eq!(
    send_signed((addr, &host), "PUT", "/parts", creds, &[], b"")
      .await
      .status,
    200
  );
  let init = send_signed(
    (addr, &host),
    "POST",
    "/parts/item?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
  let target = format!("/parts/item?uploadId={uid}");
  let part_path = format!("{target}&partNumber=1");
  let xml = |tag: &str| {
    format!(
      "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
      tag.trim_matches('"')
    )
  };
  let old = send_signed((addr, &host), "PUT", &part_path, creds, &[], b"old").await;
  let body = xml(old.header("etag").unwrap());
  let ready = Rc::new(Notify::new());
  let resume = Rc::new(Notify::new());
  kv.fault.set(Some(PublishFault::Retry(
    Rc::clone(&ready),
    Rc::clone(&resume),
  )));
  let stale = send_signed((addr, &host), "POST", &target, creds, &[], body.as_bytes());
  let replace = async {
    timeout(Duration::from_secs(3), ready.notified())
      .await
      .expect("complete reached publication");
    let new = send_signed((addr, &host), "PUT", &part_path, creds, &[], b"new").await;
    assert_eq!(new.status, 200);
    resume.notify_one();
    xml(new.header("etag").unwrap())
  };
  let (answer, current) = hio::join(stale, replace).await;
  assert_s3_err(&answer, 412, "PreconditionFailed", "replaced part");
  let missing = send_signed((addr, &host), "GET", "/parts/item", creds, &[], b"").await;
  assert_s3_err(&missing, 404, "NoSuchKey", "uncommitted multipart target");
  assert_eq!(
    send_signed(
      (addr, &host),
      "POST",
      &target,
      creds,
      &[],
      current.as_bytes()
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "GET", "/parts/item", creds, &[], b"")
      .await
      .body,
    b"new"
  );
  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn replacing_or_completing_a_part_must_not_use_another_blob() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, _, ak, sk) =
    setup_tenant_owner(&plane, "partcoord", "partcoord", b"coord-secret").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let body = vec![b'x'; 64 * 1024];
  let create = send_signed((addr, &host), "PUT", "/parts", creds, &[], b"").await;
  assert_eq!(create.status, 200);
  let put = send_signed((addr, &host), "PUT", "/parts/keep", creds, &[], &body).await;
  assert_eq!(put.status, 200);
  let init = send_signed(
    (addr, &host),
    "POST",
    "/parts/item?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  let uid = xml_tag(init.body_str(), "UploadId").unwrap();
  let path = format!("/parts/item?uploadId={uid}&partNumber=1");
  let old = send_signed((addr, &host), "PUT", &path, creds, &[], &body).await;
  assert_eq!(old.status, 200);

  let second = send_signed(
    (addr, &host),
    "POST",
    "/parts/item?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  let other_uid = xml_tag(second.body_str(), "UploadId").unwrap();
  assert_ne!(uid, other_uid);
  let bucket = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "parts")
    .await
    .unwrap()
    .unwrap();
  let cur_key = object_current_key(bucket.resource_id, "keep");
  let raw = kv.get(&cur_key, None, None).await.unwrap().unwrap();
  let cur: ObjectCurrentRecord = icode::decode(&raw).unwrap();
  let object: ObjectExtraMeta = icode::decode(&cur.http_meta_raw).unwrap();
  let key = mp_part_key(bucket.resource_id, parse_upload_id(&uid).unwrap(), 1);
  let raw = kv.get(&key, None, None).await.unwrap().unwrap();
  let mut part: MultipartPartRecord = icode::decode(&raw).unwrap();
  let xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
    part.etag_str()
  );
  let target = format!("/parts/item?uploadId={uid}");
  let mut foreign = Vec::with_capacity(3);
  // Identical bytes make the ETag and length insufficient to identify the owner.
  for (id, pn) in [(&other_uid, 1), (&uid, 2)] {
    let other_path = format!("/parts/item?uploadId={id}&partNumber={pn}");
    let put = send_signed((addr, &host), "PUT", &other_path, creds, &[], &body).await;
    assert_eq!(put.status, 200);
    let other = mp_part_key(bucket.resource_id, parse_upload_id(id).unwrap(), pn);
    let raw = kv.get(&other, None, None).await.unwrap().unwrap();
    let rec: MultipartPartRecord = icode::decode(&raw).unwrap();
    foreign.push(rec.blob_coord.expect("out-of-line part"));
  }
  foreign.push(object.blob_coord.expect("out-of-line object"));
  let list = ListPageReq::prefix("", 10);
  let before = obj.list_page(&list).await.unwrap();
  for coord in foreign {
    part.blob_coord = Some(coord);
    let corrupt = icode::encode(&part);
    let mut txn = kv.begin(None).await.unwrap();
    txn.put(key.clone(), corrupt.clone()).unwrap();
    txn
      .commit(&[kv.shard_fence(&key).unwrap()], None)
      .await
      .unwrap();
    let replacement = send_signed((addr, &host), "PUT", &path, creds, &[], &body).await;
    assert_s3_err(&replacement, 500, "InternalError", "invalid previous part");
    let complete = send_signed((addr, &host), "POST", &target, creds, &[], xml.as_bytes()).await;
    assert_s3_err(&complete, 500, "InternalError", "invalid selected part");
    assert_eq!(kv.get(&key, None, None).await.unwrap(), Some(corrupt));
    assert_eq!(obj.list_page(&list).await.unwrap(), before);
  }
  let read = send_signed((addr, &host), "GET", "/parts/keep", creds, &[], b"").await;
  assert_eq!(read.status, 200);
  assert_eq!(read.body, body);
  stop.trigger();
  let _ = srv.await;
}
