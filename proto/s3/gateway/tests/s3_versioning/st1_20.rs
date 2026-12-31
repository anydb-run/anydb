//! ST1_20 regression tests: deleted version ids must never be reused externally.

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_s3_gateway::checksum::SseKeyProvider;

use crate::{
  common::xml_tag,
  probe::{
    Harness, KvFault, ProbeKvStore, assert_vid_ms, expect_status, outbox_payloads, parse_vid_ms,
    pin_ms, req, setup_tenant, start_expect_upload, start_server, vid,
  },
};

async fn purge_versions(h: &Harness, bucket: &str, key: &str, version_ids: &[&str]) {
  for version_id in version_ids {
    let target = format!("/{bucket}/{key}?versionId={version_id}");
    expect_status(&h.call("DELETE", &target, b"").await, 204, "purge version");
  }
}

#[hio::test]
async fn st1_20_paused_expect_body_does_not_reuse_deleted_version() {
  const MS: u64 = 1_700_000_100_000;
  let h = Harness::start("st120p", b"st120-paused-secret", None).await;
  for (round, size) in [64_usize, 16 * 1024 + 1, 17 * 1024].into_iter().enumerate() {
    let bucket = format!("st120p-{round}");
    h.make_bucket(&bucket).await;
    h.set_versioning(&bucket, "Enabled").await;
    let key = "obj.bin";
    let tag = b'B'.wrapping_add(round as u8);
    let body_b = vec![tag; size];
    let a_len = if round == 1 { size + 1 } else { size / 2 + 1 };
    let body_a = vec![b'A'; a_len];
    let target = format!("/{bucket}/{key}");
    pin_ms(MS);
    let mut paused = start_expect_upload(
      h.server.addr,
      &h.server.host,
      h.creds(),
      &target,
      &body_b,
      &[],
    )
    .await;
    if round == 2 {
      // Stream half of the 17 KiB body before interleaving the A writes.
      paused.send_prefix(8192).await;
    }
    pin_ms(MS);
    let put_a = h.call("PUT", &target, &body_a).await;
    expect_status(&put_a, 200, "put A while B paused");
    let a = vid(&put_a);
    assert_vid_ms(&a, MS);
    let del_a = h
      .call("DELETE", &format!("/{bucket}/{key}?versionId={a}"), b"")
      .await;
    expect_status(&del_a, 204, "delete A while B paused");
    pin_ms(MS);
    let put_b = paused.finish().await;
    expect_status(&put_b, 200, "finish paused B");
    let b = vid(&put_b);
    assert_vid_ms(&b, MS);
    assert_ne!(a, b);
    let old_get = h
      .call("GET", &format!("/{bucket}/{key}?versionId={a}"), b"")
      .await;
    expect_status(&old_get, 404, "deleted A must not resolve");
    let old_del = h
      .call("DELETE", &format!("/{bucket}/{key}?versionId={a}"), b"")
      .await;
    expect_status(&old_del, 204, "retry delete A is a no-op");
    let cur = h.call("GET", &target, b"").await;
    expect_status(&cur, 200, "current must be B");
    assert_eq!(cur.header("x-amz-version-id"), Some(b.as_str()));
    assert_eq!(cur.body, body_b);
    let get_b = h
      .call("GET", &format!("/{bucket}/{key}?versionId={b}"), b"")
      .await;
    expect_status(&get_b, 200, "B must resolve by id");
    assert_eq!(get_b.body, body_b);
  }
  h.stop().await;
}

#[hio::test]
async fn st1_20_clock_rollback_never_reuses_version_ids() {
  const T1: u64 = 1_700_000_200_000;
  const T2: u64 = T1 + 1_000;
  let h = Harness::start("st120c", b"st120-clock-secret", None).await;
  let bucket = "st120c-roll";
  h.make_bucket(bucket).await;
  h.set_versioning(bucket, "Enabled").await;

  pin_ms(T1);
  let a0 = vid(&h.call("PUT", &format!("/{bucket}/gone"), b"a0").await);
  assert_vid_ms(&a0, T1);
  pin_ms(T2);
  let a1 = vid(&h.call("PUT", &format!("/{bucket}/gone"), b"a1").await);
  assert_vid_ms(&a1, T2);
  purge_versions(&h, bucket, "gone", &[a1.as_str(), a0.as_str()]).await;
  pin_ms(T1);
  let put_b = h.call("PUT", &format!("/{bucket}/gone"), b"b").await;
  expect_status(&put_b, 200, "rollback put B");
  let b_id = vid(&put_b);
  assert_vid_ms(&b_id, T1);
  assert!(parse_vid_ms(&b_id) < T2);
  assert_ne!(b_id, a0);
  assert_ne!(b_id, a1);

  pin_ms(T1);
  let k0 = vid(&h.call("PUT", &format!("/{bucket}/keep"), b"k0").await);
  assert_vid_ms(&k0, T1);
  pin_ms(T2);
  let k1 = vid(&h.call("PUT", &format!("/{bucket}/keep"), b"k1").await);
  assert_vid_ms(&k1, T2);
  pin_ms(T1);
  let put_k2 = h.call("PUT", &format!("/{bucket}/keep"), b"k2").await;
  expect_status(&put_k2, 200, "rollback put K2");
  let k2 = vid(&put_k2);
  assert_eq!(&k2[..17], &k1[..17]);
  assert!(parse_vid_ms(&k2) >= T2);
  assert_ne!(k2, k0);
  assert_ne!(k2, k1);
  let cur = h.call("GET", &format!("/{bucket}/keep"), b"").await;
  expect_status(&cur, 200, "K2 must be current");
  assert_eq!(cur.header("x-amz-version-id"), Some(k2.as_str()));
  assert_eq!(cur.body, b"k2");
  let vers = h
    .call("GET", &format!("/{bucket}?versions&prefix=keep"), b"")
    .await;
  expect_status(&vers, 200, "list versions");
  let text = vers.body_str();
  let k2_pos = text
    .find(&format!("<VersionId>{k2}</VersionId>"))
    .expect("K2 listed");
  let k1_pos = text
    .find(&format!("<VersionId>{k1}</VersionId>"))
    .expect("K1 listed");
  assert!(k2_pos < k1_pos, "K2 must sort before retained K1: {text}");
  let get_k1 = h
    .call("GET", &format!("/{bucket}/keep?versionId={k1}"), b"")
    .await;
  expect_status(&get_k1, 200, "retained K1 must stay readable");
  assert_eq!(get_k1.body, b"k1");
  h.stop().await;
}

#[hio::test]
async fn st1_20_recreate_after_full_purge_never_reuses_ids() {
  const MS: u64 = 1_700_000_300_000;
  let h = Harness::start("st120r", b"st120-recreate-secret", None).await;
  let bucket = "st120r-bkt";
  h.make_bucket(bucket).await;
  h.set_versioning(bucket, "Enabled").await;

  pin_ms(MS);
  let src_put = h
    .call("PUT", &format!("/{bucket}/src"), b"source-body")
    .await;
  expect_status(&src_put, 200, "put src");
  let src_vid = vid(&src_put);
  assert_vid_ms(&src_vid, MS);

  pin_ms(MS);
  let old_put = h
    .call("PUT", &format!("/{bucket}/reborn-put"), b"old")
    .await;
  expect_status(&old_put, 200, "old put");
  let old = vid(&old_put);
  let dm_resp = h
    .call("DELETE", &format!("/{bucket}/reborn-put"), b"")
    .await;
  expect_status(&dm_resp, 204, "old marker");
  let dm = vid(&dm_resp);
  purge_versions(&h, bucket, "reborn-put", &[dm.as_str(), old.as_str()]).await;
  pin_ms(MS);
  let new_put = h
    .call("PUT", &format!("/{bucket}/reborn-put"), b"new-put")
    .await;
  expect_status(&new_put, 200, "reborn put");
  let new_id = vid(&new_put);
  assert_vid_ms(&new_id, MS);
  assert_ne!(new_id, old);
  assert_ne!(new_id, dm);
  let new_dm_resp = h
    .call("DELETE", &format!("/{bucket}/reborn-put"), b"")
    .await;
  expect_status(&new_dm_resp, 204, "new marker");
  let new_dm = vid(&new_dm_resp);
  assert_vid_ms(&new_dm, MS);
  assert_ne!(new_dm, dm);
  assert_ne!(new_dm, old);
  assert_ne!(new_dm, new_id);

  pin_ms(MS);
  let old_copy = h
    .call("PUT", &format!("/{bucket}/reborn-copy"), b"old")
    .await;
  expect_status(&old_copy, 200, "old copy target");
  let old_copy_id = vid(&old_copy);
  let copy_dm = vid(
    &h.call("DELETE", &format!("/{bucket}/reborn-copy"), b"")
      .await,
  );
  purge_versions(
    &h,
    bucket,
    "reborn-copy",
    &[copy_dm.as_str(), old_copy_id.as_str()],
  )
  .await;
  pin_ms(MS);
  let copy_src = format!("/{bucket}/src");
  let copied = h
    .call_h(
      "PUT",
      &format!("/{bucket}/reborn-copy"),
      &[("x-amz-copy-source", copy_src.as_str())],
      b"",
    )
    .await;
  expect_status(&copied, 200, "copy recreate");
  let copy_id = vid(&copied);
  assert_vid_ms(&copy_id, MS);
  assert_ne!(copy_id, old_copy_id);
  assert_ne!(copy_id, copy_dm);
  assert_eq!(
    copied.header("x-amz-copy-source-version-id"),
    Some(src_vid.as_str())
  );
  let copied_get = h.call("GET", &format!("/{bucket}/reborn-copy"), b"").await;
  expect_status(&copied_get, 200, "copied body");
  assert_eq!(copied_get.body, b"source-body");

  pin_ms(MS);
  let old_mp = h.call("PUT", &format!("/{bucket}/reborn-mp"), b"old").await;
  expect_status(&old_mp, 200, "old mp target");
  let old_mp_id = vid(&old_mp);
  let mp_dm = vid(&h.call("DELETE", &format!("/{bucket}/reborn-mp"), b"").await);
  purge_versions(
    &h,
    bucket,
    "reborn-mp",
    &[mp_dm.as_str(), old_mp_id.as_str()],
  )
  .await;
  pin_ms(MS);
  let init = h
    .call("POST", &format!("/{bucket}/reborn-mp?uploads"), b"")
    .await;
  expect_status(&init, 200, "init multipart");
  let upload_id = xml_tag(init.body_str(), "UploadId").expect("UploadId");
  let part_target = format!("/{bucket}/reborn-mp?partNumber=1&uploadId={upload_id}");
  let part = h.call("PUT", &part_target, b"mp-payload").await;
  expect_status(&part, 200, "upload part");
  let etag = part.header("etag").expect("part etag").to_owned();
  let complete_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
  );
  pin_ms(MS);
  let complete = h
    .call(
      "POST",
      &format!("/{bucket}/reborn-mp?uploadId={upload_id}"),
      complete_xml.as_bytes(),
    )
    .await;
  expect_status(&complete, 200, "complete multipart");
  let mp_id = vid(&complete);
  assert_vid_ms(&mp_id, MS);
  assert_ne!(mp_id, old_mp_id);
  assert_ne!(mp_id, mp_dm);
  let mp_get = h.call("GET", &format!("/{bucket}/reborn-mp"), b"").await;
  expect_status(&mp_get, 200, "multipart body");
  assert_eq!(mp_get.body, b"mp-payload");
  h.stop().await;
}

#[hio::test]
async fn st1_20_suspended_null_semantics_survive_enable() {
  const MS: u64 = 1_700_000_400_000;
  let h = Harness::start("st120s", b"st120-suspend-secret", None).await;
  let bucket = "st120s-bkt";
  h.make_bucket(bucket).await;
  h.set_versioning(bucket, "Suspended").await;

  pin_ms(MS);
  let p1 = h
    .call("PUT", &format!("/{bucket}/null-obj"), b"null-v1")
    .await;
  expect_status(&p1, 200, "suspended put");
  assert_eq!(p1.header("x-amz-version-id"), None);
  let p2 = h
    .call("PUT", &format!("/{bucket}/null-obj"), b"null-v2")
    .await;
  expect_status(&p2, 200, "suspended overwrite");
  assert_eq!(p2.header("x-amz-version-id"), None);
  let cur = h.call("GET", &format!("/{bucket}/null-obj"), b"").await;
  expect_status(&cur, 200, "suspended current");
  assert_eq!(cur.body, b"null-v2");
  assert_eq!(cur.header("x-amz-version-id"), Some("null"));
  let dm = h.call("DELETE", &format!("/{bucket}/null-obj"), b"").await;
  expect_status(&dm, 204, "suspended delete marker");
  assert_eq!(dm.header("x-amz-delete-marker"), Some("true"));
  assert_eq!(vid(&dm), "null");
  let missing = h.call("GET", &format!("/{bucket}/null-obj"), b"").await;
  expect_status(&missing, 404, "suspended marker current");
  assert_eq!(missing.header("x-amz-delete-marker"), Some("true"));
  let marker_get = h
    .call("GET", &format!("/{bucket}/null-obj?versionId=null"), b"")
    .await;
  expect_status(&marker_get, 405, "null delete marker read");
  let put_after = h
    .call("PUT", &format!("/{bucket}/null-obj"), b"null-v3")
    .await;
  expect_status(&put_after, 200, "suspended put after marker");
  assert_eq!(put_after.header("x-amz-version-id"), None);
  let cur3 = h.call("GET", &format!("/{bucket}/null-obj"), b"").await;
  expect_status(&cur3, 200, "current null-v3");
  assert_eq!(cur3.body, b"null-v3");
  assert_eq!(cur3.header("x-amz-version-id"), Some("null"));

  let old_null = h
    .call("PUT", &format!("/{bucket}/kept-null"), b"old-null")
    .await;
  expect_status(&old_null, 200, "suspended null kept");
  assert_eq!(old_null.header("x-amz-version-id"), None);
  h.set_versioning(bucket, "Enabled").await;
  pin_ms(MS);
  let new_ver = h
    .call("PUT", &format!("/{bucket}/kept-null"), b"enabled-new")
    .await;
  expect_status(&new_ver, 200, "enabled put");
  let new_id = vid(&new_ver);
  assert_vid_ms(&new_id, MS);
  assert_ne!(new_id, "null");
  let read_null = h
    .call("GET", &format!("/{bucket}/kept-null?versionId=null"), b"")
    .await;
  expect_status(&read_null, 200, "old null readable after enable");
  assert_eq!(read_null.body, b"old-null");
  let read_new = h.call("GET", &format!("/{bucket}/kept-null"), b"").await;
  expect_status(&read_new, 200, "new version current");
  assert_eq!(read_new.body, b"enabled-new");
  assert_eq!(read_new.header("x-amz-version-id"), Some(new_id.as_str()));
  h.stop().await;
}

#[hio::test]
async fn st1_20_suspended_null_delete_after_enable_emits_event_version_id() {
  let h = Harness::start("st120nd", b"st120-null-del-secret", None).await;
  let bucket = "st120nd-bkt";
  h.make_bucket(bucket).await;
  h.set_versioning(bucket, "Suspended").await;
  h.enable_notifications(bucket).await;
  let put = h
    .call("PUT", &format!("/{bucket}/hist-null"), b"null-body")
    .await;
  expect_status(&put, 200, "suspended put");
  assert_eq!(put.header("x-amz-version-id"), None);
  h.set_versioning(bucket, "Enabled").await;
  let del = h
    .call(
      "DELETE",
      &format!("/{bucket}/hist-null?versionId=null"),
      b"",
    )
    .await;
  expect_status(&del, 204, "delete null version");
  assert_eq!(del.header("x-amz-version-id"), Some("null"));
  let source = format!("s3/{bucket}/hist-null");
  let mut delete_payloads = Vec::new();
  for (path, kind, payload) in outbox_payloads(h.kv.inner(), h.cred.tid).await {
    if path != source || kind != "delete" {
      continue;
    }
    delete_payloads.push(String::from_utf8(payload).expect("utf8 payload"));
  }
  assert!(
    delete_payloads
      .iter()
      .any(|p| p.contains("\"version_id\":\"null\"")),
    "missing null delete payload: {delete_payloads:?}"
  );
  h.stop().await;
}

#[hio::test]
async fn st1_20_sse_and_events_report_version_ids() {
  const MS: u64 = 1_700_000_500_000;
  let sse = SseKeyProvider::with_local_master_key(1, [0x42_u8; 32]).expect("sse provider");
  let h = Harness::start("st120sse", b"st120-sse-secret", Some(sse)).await;
  let bucket = "st120sse-bkt";
  h.make_bucket(bucket).await;
  h.set_versioning(bucket, "Enabled").await;
  h.enable_notifications(bucket).await;

  let target = format!("/{bucket}/secret.bin");
  pin_ms(MS);
  let first = h
    .call_h(
      "PUT",
      &target,
      &[("x-amz-server-side-encryption", "AES256")],
      b"secret-one",
    )
    .await;
  expect_status(&first, 200, "encrypted put A");
  let a = vid(&first);
  assert_vid_ms(&a, MS);
  let del_a = h
    .call(
      "DELETE",
      &format!("/{bucket}/secret.bin?versionId={a}"),
      b"",
    )
    .await;
  expect_status(&del_a, 204, "delete last version");
  pin_ms(MS);
  let second = h
    .call_h(
      "PUT",
      &target,
      &[("x-amz-server-side-encryption", "AES256")],
      b"secret-two",
    )
    .await;
  expect_status(&second, 200, "encrypted put B");
  let new_id = vid(&second);
  assert_vid_ms(&new_id, MS);
  assert_ne!(new_id, a);
  let cur = h.call("GET", &target, b"").await;
  expect_status(&cur, 200, "decrypt current");
  assert_eq!(cur.body, b"secret-two");
  assert_eq!(cur.header("x-amz-version-id"), Some(new_id.as_str()));
  let old_get = h
    .call("GET", &format!("/{bucket}/secret.bin?versionId={a}"), b"")
    .await;
  expect_status(&old_get, 404, "old encrypted version gone");
  let by_b = h
    .call(
      "GET",
      &format!("/{bucket}/secret.bin?versionId={new_id}"),
      b"",
    )
    .await;
  expect_status(&by_b, 200, "decrypt B by id");
  assert_eq!(by_b.body, b"secret-two");

  let source = format!("s3/{bucket}/secret.bin");
  let mut put_payloads = Vec::new();
  let mut delete_payloads = Vec::new();
  for (path, kind, payload) in outbox_payloads(h.kv.inner(), h.cred.tid).await {
    if path != source {
      continue;
    }
    let text = String::from_utf8(payload).expect("utf8 payload");
    if kind == "put" {
      put_payloads.push(text);
    } else if kind == "delete" {
      delete_payloads.push(text);
    }
  }
  let a_field = format!("\"version_id\":\"{a}\"");
  let b_field = format!("\"version_id\":\"{new_id}\"");
  assert!(
    put_payloads.iter().any(|p| p.contains(&a_field)),
    "missing put A payload: {put_payloads:?}"
  );
  assert!(
    put_payloads.iter().any(|p| p.contains(&b_field)),
    "missing put B payload: {put_payloads:?}"
  );
  assert!(
    delete_payloads.iter().any(|p| p.contains(&a_field)),
    "missing delete A payload: {delete_payloads:?}"
  );
  h.stop().await;
}

#[hio::test]
async fn st1_20_lost_reply_and_conflict_retry_never_reuse_version_ids() {
  const MS: u64 = 1_700_000_600_000;
  let h = Harness::start("st120f", b"st120-fault-secret", None).await;
  let bucket = "st120f-bkt";
  h.make_bucket(bucket).await;
  h.set_versioning(bucket, "Enabled").await;

  let key = "fault-key";
  let target = format!("/{bucket}/{key}");
  pin_ms(MS);
  let put_a = h.call("PUT", &target, b"alpha").await;
  expect_status(&put_a, 200, "put A");
  let a = vid(&put_a);
  expect_status(
    &h.call("DELETE", &format!("/{bucket}/{key}?versionId={a}"), b"")
      .await,
    204,
    "delete A",
  );
  h.kv.inject_fault(KvFault::LostExtra);
  pin_ms(MS);
  let lost = h.call("PUT", &target, b"beta").await;
  expect_status(&lost, 500, "lost reply put");
  assert!(!h.kv.fault_pending(), "lost fault must be consumed");
  let committed = h.call("GET", &target, b"").await;
  expect_status(&committed, 200, "lost commit visible");
  let committed_id = vid(&committed);
  assert_vid_ms(&committed_id, MS);
  assert_ne!(committed_id, a);
  assert_eq!(committed.body, b"beta");
  pin_ms(MS);
  let retry = h.call("PUT", &target, b"beta").await;
  expect_status(&retry, 200, "retry put");
  let retry_id = vid(&retry);
  assert_vid_ms(&retry_id, MS);
  assert_ne!(retry_id, committed_id);
  assert_ne!(retry_id, a);
  let committed_get = h
    .call(
      "GET",
      &format!("/{bucket}/{key}?versionId={committed_id}"),
      b"",
    )
    .await;
  expect_status(&committed_get, 200, "lost commit stays readable");
  assert_eq!(
    committed_get.header("x-amz-version-id"),
    Some(committed_id.as_str())
  );
  expect_status(
    &h.call("GET", &format!("/{bucket}/{key}?versionId={a}"), b"")
      .await,
    404,
    "old A absent",
  );
  expect_status(
    &h.call("DELETE", &format!("/{bucket}/{key}?versionId={a}"), b"")
      .await,
    204,
    "old A delete no-op",
  );
  let cur = h.call("GET", &target, b"").await;
  expect_status(&cur, 200, "current retry");
  assert_eq!(cur.header("x-amz-version-id"), Some(retry_id.as_str()));

  let key2 = "conflict-key";
  pin_ms(MS);
  h.kv.inject_fault(KvFault::ConflictOnce);
  let conflict_put = h.call("PUT", &format!("/{bucket}/{key2}"), b"gamma").await;
  expect_status(&conflict_put, 200, "conflict retry put");
  assert!(!h.kv.fault_pending(), "conflict fault must be consumed");
  let gamma = vid(&conflict_put);
  assert_vid_ms(&gamma, MS);
  assert_ne!(gamma, a);
  assert_ne!(gamma, committed_id);
  assert_ne!(gamma, retry_id);
  h.kv.inject_fault(KvFault::ConflictOnce);
  pin_ms(MS);
  let marker = h.call("DELETE", &format!("/{bucket}/{key2}"), b"").await;
  expect_status(&marker, 204, "conflict retry delete marker");
  assert!(!h.kv.fault_pending(), "conflict fault must be consumed");
  assert_eq!(marker.header("x-amz-delete-marker"), Some("true"));
  let dm = vid(&marker);
  assert_vid_ms(&dm, MS);
  assert_ne!(dm, gamma);
  let kept = h
    .call("GET", &format!("/{bucket}/{key2}?versionId={gamma}"), b"")
    .await;
  expect_status(&kept, 200, "gamma kept");
  assert_eq!(kept.body, b"gamma");
  h.stop().await;
}

#[hio::test]
async fn st1_20_restart_never_reuses_deleted_version_ids() {
  const MS: u64 = 1_700_000_700_000;
  let kv = ProbeKvStore::new(MemKvStore::new());
  let obj = MemObjStore::new();
  let tenant = setup_tenant(kv.clone(), "st120x", b"st120-restart-secret").await;
  let creds = tenant.creds();
  let srv1 = start_server(kv.clone(), obj.clone(), None).await;
  let host1 = srv1.host.clone();
  expect_status(
    &req(srv1.addr, &host1, "PUT", "/st120x-bkt", creds, b"").await,
    200,
    "create bucket",
  );
  let config = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  expect_status(
    &req(
      srv1.addr,
      &host1,
      "PUT",
      "/st120x-bkt?versioning",
      creds,
      config,
    )
    .await,
    200,
    "enable versioning",
  );
  pin_ms(MS);
  let retained_resp = req(
    srv1.addr,
    &host1,
    "PUT",
    "/st120x-bkt/shared",
    creds,
    b"retained",
  )
  .await;
  expect_status(&retained_resp, 200, "retained put");
  let retained = vid(&retained_resp);
  assert_vid_ms(&retained, MS);
  pin_ms(MS);
  let a_resp = req(
    srv1.addr,
    &host1,
    "PUT",
    "/st120x-bkt/shared",
    creds,
    b"deleted-A",
  )
  .await;
  expect_status(&a_resp, 200, "A put");
  let a = vid(&a_resp);
  assert_vid_ms(&a, MS);
  assert_ne!(a, retained);
  expect_status(
    &req(
      srv1.addr,
      &host1,
      "DELETE",
      &format!("/st120x-bkt/shared?versionId={a}"),
      creds,
      b"",
    )
    .await,
    204,
    "delete A",
  );
  pin_ms(MS);
  let purged_a_resp = req(
    srv1.addr,
    &host1,
    "PUT",
    "/st120x-bkt/purged",
    creds,
    b"purged-A",
  )
  .await;
  expect_status(&purged_a_resp, 200, "purged A put");
  let purged_a = vid(&purged_a_resp);
  assert_vid_ms(&purged_a, MS);
  expect_status(
    &req(
      srv1.addr,
      &host1,
      "DELETE",
      &format!("/st120x-bkt/purged?versionId={purged_a}"),
      creds,
      b"",
    )
    .await,
    204,
    "purge last version A",
  );
  srv1.stop().await;

  let srv2 = start_server(kv.clone(), obj.clone(), None).await;
  let host2 = srv2.host.clone();
  pin_ms(MS);
  let purged_b_resp = req(
    srv2.addr,
    &host2,
    "PUT",
    "/st120x-bkt/purged",
    creds,
    b"reborn-B",
  )
  .await;
  expect_status(&purged_b_resp, 200, "purged B put after restart");
  let purged_b = vid(&purged_b_resp);
  assert_vid_ms(&purged_b, MS);
  assert_ne!(purged_b, purged_a);
  expect_status(
    &req(
      srv2.addr,
      &host2,
      "GET",
      &format!("/st120x-bkt/purged?versionId={purged_a}"),
      creds,
      b"",
    )
    .await,
    404,
    "purged A gone after restart",
  );
  expect_status(
    &req(
      srv2.addr,
      &host2,
      "DELETE",
      &format!("/st120x-bkt/purged?versionId={purged_a}"),
      creds,
      b"",
    )
    .await,
    204,
    "purged A delete no-op after restart",
  );
  let purged_cur = req(srv2.addr, &host2, "GET", "/st120x-bkt/purged", creds, b"").await;
  expect_status(&purged_cur, 200, "purged current reborn-B");
  assert_eq!(
    purged_cur.header("x-amz-version-id"),
    Some(purged_b.as_str())
  );
  assert_eq!(purged_cur.body, b"reborn-B");
  pin_ms(MS);
  let b_resp = req(
    srv2.addr,
    &host2,
    "PUT",
    "/st120x-bkt/shared",
    creds,
    b"restart-B",
  )
  .await;
  expect_status(&b_resp, 200, "B put after restart");
  let b = vid(&b_resp);
  assert_vid_ms(&b, MS);
  assert_ne!(b, a);
  assert_ne!(b, retained);
  let cur = req(srv2.addr, &host2, "GET", "/st120x-bkt/shared", creds, b"").await;
  expect_status(&cur, 200, "current B");
  assert_eq!(cur.header("x-amz-version-id"), Some(b.as_str()));
  assert_eq!(cur.body, b"restart-B");
  expect_status(
    &req(
      srv2.addr,
      &host2,
      "GET",
      &format!("/st120x-bkt/shared?versionId={a}"),
      creds,
      b"",
    )
    .await,
    404,
    "A gone after restart",
  );
  expect_status(
    &req(
      srv2.addr,
      &host2,
      "DELETE",
      &format!("/st120x-bkt/shared?versionId={a}"),
      creds,
      b"",
    )
    .await,
    204,
    "A delete no-op after restart",
  );
  let keep = req(
    srv2.addr,
    &host2,
    "GET",
    &format!("/st120x-bkt/shared?versionId={retained}"),
    creds,
    b"",
  )
  .await;
  expect_status(&keep, 200, "retained readable after restart");
  assert_eq!(keep.header("x-amz-version-id"), Some(retained.as_str()));
  assert_eq!(keep.body, b"retained");
  let vers = req(
    srv2.addr,
    &host2,
    "GET",
    "/st120x-bkt?versions&prefix=shared",
    creds,
    b"",
  )
  .await;
  expect_status(&vers, 200, "list versions after restart");
  let text = vers.body_str();
  let b_pos = text
    .find(&format!("<VersionId>{b}</VersionId>"))
    .expect("B listed");
  let r_pos = text
    .find(&format!("<VersionId>{retained}</VersionId>"))
    .expect("retained listed");
  assert!(b_pos < r_pos, "B must sort before retained: {text}");
  srv2.stop().await;
}
