use super::*;

#[hio::test]
async fn object_and_part_publication_survive_lost_commit_reply() {
  let kv = PublishStore {
    inner: MemKvStore::new(),
    fault: Rc::default(),
  };
  let plane = init_plane(kv.inner.clone()).await;
  let (_, _, ak, sk) = setup_tenant_owner(&plane, "publish", "publish", b"publish-secret").await;
  let creds = (ak.as_str(), sk.as_slice());
  let obj = MemObjStore::new();
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let body = vec![b'x'; 64 * 1024];
  let src = "/publish/src";
  assert_eq!(
    send_signed((addr, &host), "PUT", "/publish", creds, &[], b"")
      .await
      .status,
    200
  );

  // The same HTTP status for a definite abort must still clean up the rejected body.
  kv.fault.set(Some(PublishFault::Reject));
  let rejected = send_signed((addr, &host), "PUT", src, creds, &[], &body).await;
  assert_s3_err(&rejected, 500, "InternalError", "rejected PUT");
  assert!(kv.fault.take().is_none());
  assert!(
    obj
      .list_page(&ListPageReq::prefix("", 100))
      .await
      .expect("objects")
      .item_li
      .is_empty()
  );

  kv.fault.set(Some(PublishFault::Lost));
  let put = send_signed((addr, &host), "PUT", src, creds, &[], &body).await;
  assert_s3_err(&put, 500, "InternalError", "PUT");
  assert!(kv.fault.take().is_none());
  let read = send_signed((addr, &host), "GET", src, creds, &[], b"").await;
  assert_eq!(read.status, 200);
  assert_eq!(read.body, body);

  // Force a fresh encrypted destination instead of sharing the source blob.
  let copy = [
    ("x-amz-copy-source", src),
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
  kv.fault.set(Some(PublishFault::Lost));
  let copied = send_signed((addr, &host), "PUT", "/publish/copy", creds, &copy, b"").await;
  assert_s3_err(&copied, 500, "InternalError", "CopyObject");
  assert!(kv.fault.take().is_none());
  let read = send_signed(
    (addr, &host),
    "GET",
    "/publish/copy",
    creds,
    &copy[1..],
    b"",
  )
  .await;
  assert_eq!(read.status, 200);
  assert_eq!(read.body, body);

  // Completing each upload forces the gateway to read the published part by its KV coordinate.
  for (path, headers, payload) in [
    ("/publish/direct", &copy[..0], body.as_slice()),
    ("/publish/copied", &copy[..1], b"".as_slice()),
  ] {
    let init = send_signed(
      (addr, &host),
      "POST",
      &format!("{path}?uploads"),
      creds,
      &[],
      b"",
    )
    .await;
    let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
    let target = format!("{path}?uploadId={uid}");
    kv.fault.set(Some(PublishFault::Lost));
    let part = send_signed(
      (addr, &host),
      "PUT",
      &format!("{path}?partNumber=1&uploadId={uid}"),
      creds,
      headers,
      payload,
    )
    .await;
    assert_s3_err(&part, 500, "InternalError", "part publication");
    assert!(kv.fault.take().is_none());
    let list = send_signed((addr, &host), "GET", &target, creds, &[], b"").await;
    let etag = xml_tag(list.body_str(), "ETag")
      .expect("part etag")
      .replace("&quot;", "");
    let xml = format!(
      "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    kv.fault.set(Some(PublishFault::Lost));
    let complete = send_signed((addr, &host), "POST", &target, creds, &[], xml.as_bytes()).await;
    assert_s3_err(&complete, 500, "InternalError", "CompleteMultipartUpload");
    assert!(kv.fault.take().is_none());
    let read = send_signed((addr, &host), "GET", path, creds, &[], b"").await;
    assert_eq!(read.status, 200);
    assert_eq!(read.body, body);
  }
  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn lost_publication_does_not_return_possibly_spent_quota() {
  let kv = PublishStore {
    inner: MemKvStore::new(),
    fault: Rc::default(),
  };
  let plane = init_plane(kv.inner.clone()).await;
  let (tid, _, ak, sk) = setup_tenant_owner(&plane, "quota", "quota", b"quota-secret").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), MemObjStore::new(), None).await;
  assert_eq!(
    send_signed((addr, &host), "PUT", "/single", creds, &[], b"")
      .await
      .status,
    200
  );
  let limit = b"<QuotaConfiguration><MaxLogicalBytes>1000</MaxLogicalBytes><MaxObjectCount>1</MaxObjectCount></QuotaConfiguration>";
  assert_eq!(
    send_signed((addr, &host), "PUT", "/single?quota", creds, &[], limit)
      .await
      .status,
    200
  );
  kv.fault.set(Some(PublishFault::Reject));
  let rejected = send_signed(
    (addr, &host),
    "PUT",
    "/single/rejected",
    creds,
    &[],
    b"none",
  )
  .await;
  assert_s3_err(&rejected, 500, "InternalError", "aborted PUT");
  kv.fault.set(Some(PublishFault::Lost));
  let lost = send_signed((addr, &host), "PUT", "/single/a", creds, &[], b"held").await;
  assert_s3_err(&lost, 500, "InternalError", "first PUT");
  assert_eq!(
    send_signed((addr, &host), "GET", "/single/a", creds, &[], b"")
      .await
      .body,
    b"held"
  );
  let second = send_signed((addr, &host), "PUT", "/single/b", creds, &[], b"more").await;
  assert_s3_err(&second, 507, "QuotaExceeded", "second PUT");
  let usage = send_signed((addr, &host), "GET", "/single?usage", creds, &[], b"").await;
  assert_eq!(
    xml_tag(usage.body_str(), "ObjectCount").as_deref(),
    Some("1")
  );
  assert_eq!(
    send_signed((addr, &host), "DELETE", "/single/a", creds, &[], b"")
      .await
      .status,
    204
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/single/b", creds, &[], b"more")
      .await
      .status,
    200
  );
  // An overwrite reserved no object. A retry after deletion needs a fresh slot.
  let ready = Rc::new(Notify::new());
  let resume = Rc::new(Notify::new());
  kv.fault.set(Some(PublishFault::Retry(
    Rc::clone(&ready),
    Rc::clone(&resume),
  )));
  let overwrite = send_signed((addr, &host), "PUT", "/single/b", creds, &[], b"next");
  let replace = async {
    ready.notified().await;
    assert_eq!(
      send_signed((addr, &host), "DELETE", "/single/b", creds, &[], b"")
        .await
        .status,
      204
    );
    assert_eq!(
      send_signed((addr, &host), "PUT", "/single/c", creds, &[], b"held")
        .await
        .status,
      200
    );
    resume.notify_one();
  };
  let (retried, ()) = hio::join(overwrite, replace).await;
  assert_s3_err(&retried, 507, "QuotaExceeded", "retry after replacement");
  assert_eq!(
    send_signed((addr, &host), "GET", "/single/b", creds, &[], b"")
      .await
      .status,
    404
  );
  // Removing the policy invalidates the old credit, before the retry.
  let ready = Rc::new(Notify::new());
  let resume = Rc::new(Notify::new());
  kv.fault.set(Some(PublishFault::Retry(
    Rc::clone(&ready),
    Rc::clone(&resume),
  )));
  let overwrite = send_signed((addr, &host), "PUT", "/single/c", creds, &[], b"next");
  let clear = async {
    ready.notified().await;
    for path in ["/single/c", "/single?quota"] {
      let response = send_signed((addr, &host), "DELETE", path, creds, &[], b"").await;
      assert_eq!(response.status, 204);
    }
    resume.notify_one();
  };
  let (stale, ()) = hio::join(overwrite, clear).await;
  assert_s3_err(&stale, 503, "ServiceUnavailable", "stale quota reservation");
  let fresh = send_signed((addr, &host), "PUT", "/single/c", creds, &[], b"next").await;
  assert_eq!(fresh.status, 200);
  // Both policy changes must wait for the existing publication lock.
  let bucket = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "single")
    .await
    .expect("lookup")
    .expect("bucket");
  let key = bucket_lifecycle_lock_key(bucket.resource_id);
  for (method, body, status) in [("PUT", limit.as_slice(), 200), ("DELETE", &[][..], 204)] {
    let mut txn = kv.inner.begin(None).await.expect("begin");
    txn
      .lock_keys(&[&key], LockMode::Shared, LockWaitPolicy::Block, None)
      .await
      .expect("publication lock");
    let change = send_signed((addr, &host), method, "/single?quota", creds, &[], body);
    let release = async {
      timeout(Duration::from_secs(2), async {
        while kv.inner.waiter_cnt_on(&key) == 0 {
          sleep(Duration::from_millis(1)).await;
        }
      })
      .await
      .expect("policy change must wait for in-flight publication");
      txn.rollback().await.expect("release");
    };
    let (changed, ()) = hio::join(change, release).await;
    assert_eq!(changed.status, status);
  }
  // A lost policy-update reply skips the local notification, but subsequent
  // requests must use the stored policy even on a previously seeded bucket.
  let wide = b"<QuotaConfiguration><MaxLogicalBytes>1000</MaxLogicalBytes><MaxObjectCount>10</MaxObjectCount></QuotaConfiguration>";
  let cfg = send_signed((addr, &host), "PUT", "/single?quota", creds, &[], wide).await;
  assert_eq!(cfg.status, 200);
  let seed = send_signed((addr, &host), "PUT", "/single/c", creds, &[], b"next").await;
  assert_eq!(seed.status, 200);
  kv.fault.set(Some(PublishFault::Lost));
  let lost = send_signed((addr, &host), "PUT", "/single?quota", creds, &[], limit).await;
  assert_s3_err(&lost, 500, "InternalError", "lost policy update");
  assert!(kv.fault.take().is_none());
  let stored = send_signed((addr, &host), "GET", "/single?quota", creds, &[], b"").await;
  assert_eq!(
    xml_tag(stored.body_str(), "MaxObjectCount").as_deref(),
    Some("1")
  );
  let denied = send_signed((addr, &host), "PUT", "/single/d", creds, &[], b"oops").await;
  assert_s3_err(&denied, 507, "QuotaExceeded", "persisted policy");

  // Both the policy deletion and the following unmetered write lose replies.
  // Re-enabling must include that durable object in the next admission.
  for (method, path, payload) in [
    ("DELETE", "/single?quota", b"".as_slice()),
    ("PUT", "/single/unmetered", b"unmetered".as_slice()),
  ] {
    kv.fault.set(Some(PublishFault::Lost));
    let lost = send_signed((addr, &host), method, path, creds, &[], payload).await;
    assert_s3_err(&lost, 500, "InternalError", path);
    assert!(kv.fault.take().is_none());
  }
  let got = send_signed((addr, &host), "GET", "/single/unmetered", creds, &[], b"").await;
  assert_eq!(got.body, b"unmetered");
  let two = b"<QuotaConfiguration><MaxLogicalBytes>1000</MaxLogicalBytes><MaxObjectCount>2</MaxObjectCount></QuotaConfiguration>";
  assert_eq!(
    send_signed((addr, &host), "PUT", "/single?quota", creds, &[], two)
      .await
      .status,
    200
  );
  let denied = send_signed((addr, &host), "PUT", "/single/d", creds, &[], b"oops").await;
  assert_s3_err(
    &denied,
    507,
    "QuotaExceeded",
    "re-enabled after lost replies",
  );
  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn requests_waiting_for_lifecycle_lock_cannot_target_a_recreated_bucket() {
  let kv = PublishStore {
    inner: MemKvStore::new(),
    fault: Rc::default(),
  };
  let plane = init_plane(kv.inner.clone()).await;
  let (tid, _, ak, sk) = setup_tenant_owner(&plane, "recheck", "recheck", b"recheck-secret").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), MemObjStore::new(), None).await;
  for path in ["/source", "/renew", "/source/original"] {
    let body = if path == "/source/original" {
      b"src".as_slice()
    } else {
      b""
    };
    assert_eq!(
      send_signed((addr, &host), "PUT", path, creds, &[], body)
        .await
        .status,
      200
    );
  }
  let limit = b"<QuotaConfiguration><MaxLogicalBytes>10</MaxLogicalBytes><MaxObjectCount>1</MaxObjectCount></QuotaConfiguration>";
  let copy = [("x-amz-copy-source", "/source/original")];
  let init = send_signed((addr, &host), "POST", "/renew/new?uploads", creds, &[], b"").await;
  let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
  let target = format!("/renew/new?uploadId={uid}");
  let part = send_signed(
    (addr, &host),
    "PUT",
    &format!("{target}&partNumber=1"),
    creds,
    &[],
    b"part",
  )
  .await;
  assert_eq!(part.status, 200);
  let etag = part.header("etag").expect("part etag").trim_matches('"');
  let complete = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
  );
  for (method, path, headers, body) in [
    ("POST", target.as_str(), &copy[..0], complete.as_bytes()),
    ("POST", "/renew/new?uploads", &copy[..0], b"".as_slice()),
    ("PUT", "/renew/new", &copy[..], b""),
    ("DELETE", "/renew", &copy[..0], b""),
    ("PUT", "/renew?quota", &copy[..0], limit.as_slice()),
    ("DELETE", "/renew?quota", &copy[..0], b""),
    (
      "PUT",
      "/renew?cors",
      &copy[..0],
      b"<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>",
    ),
    ("DELETE", "/renew?cors", &copy[..0], b""),
    ("DELETE", "/renew?tagging", &copy[..0], b""),
    ("DELETE", "/renew?lifecycle", &copy[..0], b""),
    ("DELETE", "/renew?encryption", &copy[..0], b""),
    (
      "PUT",
      "/renew?versioning",
      &copy[..0],
      b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
    ),
    (
      "PUT",
      "/renew?object-lock",
      &copy[..0],
      b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
    ),
    (
      "PUT",
      "/renew?policy",
      &copy[..0],
      br#"{"Statement":{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::renew/*"}}"#,
    ),
    ("DELETE", "/renew?policy", &copy[..0], b""),
    (
      "PUT",
      "/renew?publicAccessBlock",
      &copy[..0],
      b"<PublicAccessBlockConfiguration><BlockPublicPolicy>true</BlockPublicPolicy></PublicAccessBlockConfiguration>",
    ),
    ("DELETE", "/renew?publicAccessBlock", &copy[..0], b""),
  ] {
    let old = plane
      .resource_by_name(tid, "default", EngineId::S3.get(), "renew")
      .await
      .expect("lookup")
      .expect("bucket");
    let ready = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    // Pause before the first configuration lock, even if a writer locks only the pair.
    let lock = match path {
      "/renew?versioning" | "/renew?object-lock" | "/renew?policy" | "/renew?publicAccessBlock" => {
        bucket_cfg_range(old.resource_id).0
      }
      _ => bucket_lifecycle_lock_key(old.resource_id),
    };
    kv.fault.set(Some(PublishFault::BeforeLock(
      lock,
      Rc::clone(&ready),
      Rc::clone(&resume),
    )));
    let stale = send_signed((addr, &host), method, path, creds, headers, body);
    let replace = async {
      timeout(Duration::from_secs(3), ready.notified())
        .await
        .expect("reach lifecycle lock");
      assert_eq!(
        send_signed((addr, &host), "DELETE", "/renew", creds, &[], b"")
          .await
          .status,
        204
      );
      assert_eq!(
        send_signed((addr, &host), "PUT", "/renew", creds, &[], b"")
          .await
          .status,
        200
      );
      resume.notify_one();
    };
    let (answer, ()) = hio::join(stale, replace).await;
    assert_s3_err(&answer, 404, "NoSuchBucket", path);
    let new = plane
      .resource_by_name(tid, "default", EngineId::S3.get(), "renew")
      .await
      .expect("lookup")
      .expect("new bucket");
    assert_ne!(old.resource_id, new.resource_id);
    let (lo, hi) = bucket_cfg_range(old.resource_id);
    assert!(
      kv.inner
        .scan(&KeyRange::forward(lo, hi, 1), None, None)
        .await
        .expect("retired configuration")
        .is_empty(),
      "stale config from {method} {path}"
    );
    assert_eq!(
      send_signed((addr, &host), "GET", "/renew/new", creds, &[], b"")
        .await
        .status,
      404
    );
  }
  stop.trigger();
  let _ = srv.await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StaleOp {
  Put,
  Part,
  PartCopy,
  Abort,
  Delete,
  DeleteBatch,
  Tagging,
  Notification,
}

#[hio::test]
async fn part_metadata_and_delete_wait_for_lifecycle_instance() {
  let kv = PublishStore {
    inner: MemKvStore::new(),
    fault: Rc::default(),
  };
  let plane = init_plane(kv.inner.clone()).await;
  let (tid, _, ak, sk) = setup_tenant_owner(&plane, "gaps", "gaps", b"gaps-secret").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), MemObjStore::new(), None).await;
  assert_eq!(
    send_signed((addr, &host), "PUT", "/src", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/src/original", creds, &[], b"source")
      .await
      .status,
    200
  );
  let case_li = [
    (StaleOp::Put, "put"),
    (StaleOp::Part, "part"),
    (StaleOp::PartCopy, "part-copy"),
    (StaleOp::Abort, "abort"),
    (StaleOp::Delete, "delete"),
    (StaleOp::DeleteBatch, "delete-batch"),
    (StaleOp::Tagging, "tagging"),
    (StaleOp::Notification, "notification"),
  ];
  let tagging_xml =
    br"<Tagging><TagSet><Tag><Key>env</Key><Value>old</Value></Tag></TagSet></Tagging>";
  let notify_xml = br#"<NotificationConfiguration><CloudFunctionConfiguration><Id>n1</Id><Event>s3:ObjectCreated:*</Event><CloudFunction>/ops/old</CloudFunction></CloudFunctionConfiguration></NotificationConfiguration>"#;
  for (idx, (op, label)) in case_li.into_iter().enumerate() {
    let bucket = format!("gaps-{idx}");
    assert_eq!(
      send_signed((addr, &host), "PUT", &format!("/{bucket}"), creds, &[], b"")
        .await
        .status,
      200
    );
    let mut upload_id = String::new();
    let needs_object = matches!(
      op,
      StaleOp::Delete | StaleOp::DeleteBatch | StaleOp::Tagging
    );
    if matches!(op, StaleOp::Part | StaleOp::PartCopy | StaleOp::Abort) {
      let init = send_signed(
        (addr, &host),
        "POST",
        &format!("/{bucket}/upload?uploads"),
        creds,
        &[],
        b"",
      )
      .await;
      assert_eq!(init.status, 200, "{label}: init upload");
      upload_id = xml_tag(init.body_str(), "UploadId").expect("upload id");
    }
    if needs_object {
      assert_eq!(
        send_signed(
          (addr, &host),
          "PUT",
          &format!("/{bucket}/obj"),
          creds,
          &[],
          b"old",
        )
        .await
        .status,
        200
      );
    }
    let old = plane
      .resource_by_name(tid, "default", EngineId::S3.get(), &bucket)
      .await
      .expect("lookup")
      .expect("bucket");
    let ready = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    kv.fault.set(Some(PublishFault::BeforeLock(
      bucket_lifecycle_lock_key(old.resource_id),
      Rc::clone(&ready),
      Rc::clone(&resume),
    )));
    let put_tagging = format!("/{bucket}/obj?tagging");
    let put_notify = format!("/{bucket}?notification");
    let part_target = format!("/{bucket}/upload?partNumber=1&uploadId={upload_id}");
    let abort_target = format!("/{bucket}/upload?uploadId={upload_id}");
    let del_obj = format!("/{bucket}/obj");
    let batch_path = format!("/{bucket}?delete");
    let fresh_path = format!("/{bucket}/fresh");
    let copy_hdr = [("x-amz-copy-source", "/src/original")];
    let method: &str;
    let target: &str;
    let body: &[u8];
    let headers: &[(&str, &str)] = match op {
      StaleOp::PartCopy => &copy_hdr,
      _ => &[],
    };
    match op {
      StaleOp::Put => {
        method = "PUT";
        target = fresh_path.as_str();
        body = b"fresh-body";
      }
      StaleOp::Part => {
        method = "PUT";
        target = part_target.as_str();
        body = b"part-body";
      }
      StaleOp::PartCopy => {
        method = "PUT";
        target = part_target.as_str();
        body = b"";
      }
      StaleOp::Abort => {
        method = "DELETE";
        target = abort_target.as_str();
        body = b"";
      }
      StaleOp::Delete => {
        method = "DELETE";
        target = del_obj.as_str();
        body = b"";
      }
      StaleOp::DeleteBatch => {
        method = "POST";
        target = batch_path.as_str();
        body = b"<Delete><Object><Key>obj</Key></Object></Delete>";
      }
      StaleOp::Tagging => {
        method = "PUT";
        target = put_tagging.as_str();
        body = tagging_xml;
      }
      StaleOp::Notification => {
        method = "PUT";
        target = put_notify.as_str();
        body = notify_xml;
      }
    }
    let stale = send_signed((addr, &host), method, target, creds, headers, body);
    let replace = async {
      timeout(Duration::from_secs(3), ready.notified())
        .await
        .expect("stale request reached lifecycle lock");
      if needs_object {
        assert_eq!(
          send_signed((addr, &host), "DELETE", &del_obj, creds, &[], b"")
            .await
            .status,
          204,
          "{label}: empty old bucket"
        );
      }
      assert_eq!(
        send_signed(
          (addr, &host),
          "DELETE",
          &format!("/{bucket}"),
          creds,
          &[],
          b""
        )
        .await
        .status,
        204,
        "{label}: retire old bucket"
      );
      assert_eq!(
        send_signed((addr, &host), "PUT", &format!("/{bucket}"), creds, &[], b"")
          .await
          .status,
        200,
        "{label}: recreate bucket"
      );
      resume.notify_one();
    };
    let (answer, ()) = hio::join(stale, replace).await;
    assert_s3_err(&answer, 404, "NoSuchBucket", label);
    assert_eq!(
      send_signed((addr, &host), "GET", &fresh_path, creds, &[], b"")
        .await
        .status,
      404,
      "{label}: must not write new bucket"
    );
    if matches!(op, StaleOp::Part | StaleOp::PartCopy) {
      let uid = parse_upload_id(&upload_id).expect("parse upload id");
      assert!(
        kv.inner
          .get(&mp_part_key(old.resource_id, uid, 1), None, None)
          .await
          .expect("old part row")
          .is_none(),
        "{label}: stale part must not commit"
      );
    }
    let new = plane
      .resource_by_name(tid, "default", EngineId::S3.get(), &bucket)
      .await
      .expect("lookup")
      .expect("new bucket");
    assert_ne!(old.resource_id, new.resource_id);
  }
  stop.trigger();
  let _ = srv.await;
}
