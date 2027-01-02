//! ST1_21 regression: an undetermined metadata commit keeps possibly published payloads and
//! reclaims rolled-back payloads in two reclamation rounds.

mod common;
#[path = "common/gw_base.rs"]
mod gw;
#[path = "st1_21_undetermined/harness.rs"]
mod harness;

use std::{rc::Rc, time::Duration};

use anydb_s3_gateway::meta::{
  WriteIntentState, bucket_lifecycle_lock_key, mp_upload_key, parse_upload_id, write_intent_key,
};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use common::xml_tag;
use gw::assert_s3_err;
use harness::{
  Env, Fault, blob_li, body, complete_xml, intent_li, object_blob_key, part_blob_key, part_etag,
  ssec_copy_hdrs, ssec_hdrs,
};
use hio::{sync::Notify, time::timeout};

#[hio::test]
async fn undetermined_commit_preserves_published_payloads_and_drops_replaced_blobs() {
  let env = Env::start("keep", "keep").await;
  let src_body = body(1);
  assert_eq!(
    env.call("PUT", "/keep/src", &[], &src_body).await.status,
    200
  );

  // PutObject: the commit landed even though the reply was lost.
  env.arm(Fault::LostCommitted);
  let put = env.call("PUT", "/keep/put", &[], &body(2)).await;
  assert_s3_err(&put, 500, "InternalError", "lost PUT reply");
  assert!(env.fault_cleared());
  assert_eq!(env.sweeps(2).await, 0);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  let read = env.call("GET", "/keep/put", &[], b"").await;
  assert_eq!((read.status, read.body), (200, body(2)));

  // CopyObject with re-encryption: the fresh destination payload stays readable.
  env.arm(Fault::LostCommitted);
  let copied = env
    .call("PUT", "/keep/copy", &ssec_copy_hdrs("/keep/src"), b"")
    .await;
  assert_s3_err(&copied, 500, "InternalError", "lost copy reply");
  assert!(env.fault_cleared());
  assert_eq!(env.sweeps(2).await, 0);
  let read = env.call("GET", "/keep/copy", &ssec_hdrs(), b"").await;
  assert_eq!((read.status, read.body), (200, src_body.clone()));

  // UploadPart and UploadPartCopy whose commits landed keep their parts.
  for (path, copy_src) in [("/keep/mp", None), ("/keep/mpc", Some("/keep/src"))] {
    let init_hdrs = if copy_src.is_some() {
      ssec_hdrs().to_vec()
    } else {
      Vec::new()
    };
    let init = env
      .call("POST", &format!("{path}?uploads"), &init_hdrs, b"")
      .await;
    assert_eq!(init.status, 200, "init {path}: {}", init.body_str());
    let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
    let part_target = format!("{path}?partNumber=1&uploadId={uid}");
    env.arm(Fault::LostCommitted);
    let part = match copy_src {
      Some(src) => {
        env
          .call("PUT", &part_target, &ssec_copy_hdrs(src), b"")
          .await
      }
      None => env.call("PUT", &part_target, &[], &body(3)).await,
    };
    assert_s3_err(&part, 500, "InternalError", "lost part reply");
    assert!(env.fault_cleared());
    assert_eq!(env.sweeps(2).await, 0);
    let etag = part_etag(&env.kv.inner, env.bucket_id, &uid).await;
    let done = env.complete_mp(path, &uid, &etag).await;
    assert_eq!(done.status, 200, "complete {path}: {}", done.body_str());
    let read = env.call("GET", path, &init_hdrs, b"").await;
    let want = if copy_src.is_some() {
      src_body.clone()
    } else {
      body(3)
    };
    assert_eq!((read.status, read.body), (200, want));
  }

  // CompleteMultipartUpload whose commit landed publishes the assembled payload.
  let (uid, etag) = env.init_part_upload("/keep/mpo", &[], None, &body(4)).await;
  env.arm(Fault::LostCommitted);
  let done = env.complete_mp("/keep/mpo", &uid, &etag).await;
  assert_s3_err(&done, 500, "InternalError", "lost complete reply");
  assert!(env.fault_cleared());
  assert_eq!(env.sweeps(2).await, 0);
  let read = env.call("GET", "/keep/mpo", &[], b"").await;
  assert_eq!((read.status, read.body), (200, body(4)));

  // Overwriting a lost reply retires the replaced blob for two-round reclamation.
  let before = blob_li(&env.obj).await;
  let replaced = object_blob_key(&env.kv.inner, env.bucket_id, "put").await;
  assert!(before.contains(&replaced));
  env.arm(Fault::LostCommitted);
  let overwrite = env.call("PUT", "/keep/put", &[], &body(5)).await;
  assert_s3_err(&overwrite, 500, "InternalError", "lost overwrite reply");
  assert_eq!(blob_li(&env.obj).await.len(), before.len() + 1);
  assert_eq!(env.call("GET", "/keep/put", &[], b"").await.body, body(5));
  assert_eq!(env.sweeps(1).await, 1, "round 1 revokes the retired blob");
  assert!(
    blob_li(&env.obj).await.contains(&replaced),
    "round 1 keeps payload"
  );
  assert_eq!(env.sweeps(1).await, 1, "round 2 deletes the retired blob");
  let after = blob_li(&env.obj).await;
  assert_eq!(after.len(), before.len());
  assert!(!after.contains(&replaced));
  assert_eq!(env.call("GET", "/keep/put", &[], b"").await.body, body(5));
  assert!(intent_li(&env.kv.inner).await.is_empty());

  // CompleteMultipartUpload overwrite with lost reply also retires the old object blob.
  let replaced_mpo = object_blob_key(&env.kv.inner, env.bucket_id, "mpo").await;
  let (uid, etag) = env.init_part_upload("/keep/mpo", &[], None, &body(6)).await;
  env.arm(Fault::LostCommitted);
  let done = env.complete_mp("/keep/mpo", &uid, &etag).await;
  assert_s3_err(&done, 500, "InternalError", "lost complete overwrite");
  assert_eq!(env.call("GET", "/keep/mpo", &[], b"").await.body, body(6));
  assert_eq!(env.sweeps(2).await, 2);
  assert!(!blob_li(&env.obj).await.contains(&replaced_mpo));
  assert!(intent_li(&env.kv.inner).await.is_empty());
  env.shutdown().await;
}

#[hio::test]
async fn undetermined_rollback_reclaims_orphans_in_two_rounds() {
  let mut env = Env::start("rollback", "rb-bkt").await;
  let src_body = body(11);
  assert_eq!(
    env.call("PUT", "/rb-bkt/src", &[], &src_body).await.status,
    200
  );

  // PutObject rolled back: round 1 revokes publication, round 2 deletes the orphan payload.
  env.arm(Fault::LostRolledBack);
  let lost = env.call("PUT", "/rb-bkt/fresh", &[], &body(12)).await;
  assert_s3_err(&lost, 500, "InternalError", "rolled back PUT");
  assert!(env.fault_cleared());
  assert_eq!(env.call("GET", "/rb-bkt/fresh", &[], b"").await.status, 404);
  let rec_li = intent_li(&env.kv.inner).await;
  assert_eq!(rec_li.len(), 1, "one uncertain intent");
  assert_eq!(rec_li[0].state, WriteIntentState::Uncertain);
  let orphan = rec_li[0].coord.to_obj_key().expect("orphan key");
  let orphan = orphan.as_str().to_owned();
  let before = blob_li(&env.obj).await;
  assert!(before.contains(&orphan));
  assert_eq!(env.sweep.sweep_write_intents().await.expect("round 1"), 1);
  let rec_li = intent_li(&env.kv.inner).await;
  assert_eq!(
    rec_li[0].state,
    WriteIntentState::Revoked,
    "late publish blocked"
  );
  assert!(
    blob_li(&env.obj).await.contains(&orphan),
    "round 1 keeps payload"
  );
  assert_eq!(env.sweep.sweep_write_intents().await.expect("round 2"), 1);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  let after = blob_li(&env.obj).await;
  assert_eq!(after.len(), before.len() - 1);
  assert!(!after.contains(&orphan));

  // Overwrite rolled back: the previous blob stays and only the new orphan is reclaimed.
  let keep_body = body(13);
  assert_eq!(
    env
      .call("PUT", "/rb-bkt/keep", &[], &keep_body)
      .await
      .status,
    200
  );
  let keep_blob = object_blob_key(&env.kv.inner, env.bucket_id, "keep").await;
  env.arm(Fault::LostRolledBack);
  let lost = env.call("PUT", "/rb-bkt/keep", &[], &body(14)).await;
  assert_s3_err(&lost, 500, "InternalError", "rolled back overwrite");
  assert_eq!(
    env.call("GET", "/rb-bkt/keep", &[], b"").await.body,
    keep_body
  );
  assert_eq!(intent_li(&env.kv.inner).await.len(), 2);
  assert_eq!(env.sweeps(2).await, 3);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert_eq!(
    env.call("GET", "/rb-bkt/keep", &[], b"").await.body,
    keep_body
  );
  assert!(blob_li(&env.obj).await.contains(&keep_blob));

  // UploadPart rolled back: the previous part record and its payload stay current.
  let (uid, old_etag) = env
    .init_part_upload("/rb-bkt/mp", &[], None, &body(15))
    .await;
  let part_path = format!("/rb-bkt/mp?partNumber=1&uploadId={uid}");
  let old_part_blob = part_blob_key(&env.kv.inner, env.bucket_id, &uid, 1).await;
  env.arm(Fault::LostRolledBack);
  let lost = env.call("PUT", &part_path, &[], &body(16)).await;
  assert_s3_err(&lost, 500, "InternalError", "rolled back part");
  assert_eq!(
    part_etag(&env.kv.inner, env.bucket_id, &uid).await,
    old_etag
  );
  assert_eq!(env.sweeps(2).await, 3);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert_eq!(
    part_etag(&env.kv.inner, env.bucket_id, &uid).await,
    old_etag
  );
  assert!(blob_li(&env.obj).await.contains(&old_part_blob));
  let done = env.complete_mp("/rb-bkt/mp", &uid, &old_etag).await;
  assert_eq!(done.status, 200, "complete: {}", done.body_str());
  assert_eq!(env.call("GET", "/rb-bkt/mp", &[], b"").await.body, body(15));

  // UploadPartCopy rolled back: the previous encrypted part stays completable.
  let (uid, old_etag) = env
    .init_part_upload("/rb-bkt/mpc", &ssec_hdrs(), Some("/rb-bkt/src"), b"")
    .await;
  let part_path = format!("/rb-bkt/mpc?partNumber=1&uploadId={uid}");
  let old_part_blob = part_blob_key(&env.kv.inner, env.bucket_id, &uid, 1).await;
  env.arm(Fault::LostRolledBack);
  let lost = env
    .call("PUT", &part_path, &ssec_copy_hdrs("/rb-bkt/src"), b"")
    .await;
  assert_s3_err(&lost, 500, "InternalError", "rolled back part copy");
  assert_eq!(
    part_etag(&env.kv.inner, env.bucket_id, &uid).await,
    old_etag
  );
  assert_eq!(env.sweeps(2).await, 3);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert!(blob_li(&env.obj).await.contains(&old_part_blob));
  let done = env.complete_mp("/rb-bkt/mpc", &uid, &old_etag).await;
  assert_eq!(done.status, 200, "complete copy: {}", done.body_str());
  let read = env.call("GET", "/rb-bkt/mpc", &ssec_hdrs(), b"").await;
  assert_eq!((read.status, read.body), (200, src_body.clone()));

  // CompleteMultipartUpload rolled back: no object appears and the assembly is reclaimed.
  let inline_9k = vec![0x71_u8; 9 * 1024];
  let tail_64k = body(17);
  let mut expected_mp = Vec::with_capacity(inline_9k.len() * 2 + tail_64k.len());
  expected_mp.extend_from_slice(&inline_9k);
  expected_mp.extend_from_slice(&inline_9k);
  expected_mp.extend_from_slice(&tail_64k);
  let (uid, etags) = env
    .init_assembled_part_upload("/rb-bkt/obj", &[&inline_9k, &inline_9k, &tail_64k])
    .await;
  env.arm(Fault::LostRolledBack);
  let lost = env.complete_mp_parts("/rb-bkt/obj", &uid, &etags).await;
  assert_s3_err(&lost, 500, "InternalError", "rolled back complete");
  assert_eq!(env.call("GET", "/rb-bkt/obj", &[], b"").await.status, 404);
  assert_eq!(env.sweeps(2).await, 2);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert_eq!(env.call("GET", "/rb-bkt/obj", &[], b"").await.status, 404);
  let done = env.complete_mp_parts("/rb-bkt/obj", &uid, &etags).await;
  assert_eq!(done.status, 200, "retried complete: {}", done.body_str());
  assert_eq!(
    env.call("GET", "/rb-bkt/obj", &[], b"").await.body,
    expected_mp
  );

  // Concurrent abort wins while completion pauses before its publication lock.
  let before = blob_li(&env.obj).await;
  let (uid, etag) = env
    .init_part_upload("/rb-bkt/race", &[], None, &body(18))
    .await;
  let uid_raw = parse_upload_id(&uid).expect("upload id");
  let xml = complete_xml(&etag);
  let ready = Rc::new(Notify::new());
  let resume = Rc::new(Notify::new());
  env.arm(Fault::PauseLock {
    prefix: mp_upload_key(env.bucket_id, uid_raw),
    ready: Rc::clone(&ready),
    resume: Rc::clone(&resume),
  });
  let target = format!("/rb-bkt/race?uploadId={uid}");
  let complete = env.call("POST", &target, &[], xml.as_bytes());
  let abort = async {
    timeout(Duration::from_secs(3), ready.notified())
      .await
      .expect("completion reached its publication lock");
    assert_eq!(env.call("DELETE", &target, &[], b"").await.status, 204);
    resume.notify_one();
  };
  let (resp, ()) = hio::join(complete, abort).await;
  assert_s3_err(&resp, 404, "NoSuchUpload", "aborted completion");
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert_eq!(blob_li(&env.obj).await, before, "no leaked blob");
  assert_eq!(env.sweeps(2).await, 0);

  // CopyObject with re-encryption rolled back: orphan destination blob reclaimed in two rounds.
  let before = blob_li(&env.obj).await;
  env.arm(Fault::LostRolledBack);
  let copy_lost = env
    .call(
      "PUT",
      "/rb-bkt/copy_rb",
      &ssec_copy_hdrs("/rb-bkt/src"),
      b"",
    )
    .await;
  assert_s3_err(&copy_lost, 500, "InternalError", "rolled back copy");
  assert_eq!(
    env
      .call("GET", "/rb-bkt/copy_rb", &ssec_hdrs(), b"")
      .await
      .status,
    404
  );
  assert_eq!(env.sweeps(2).await, 2);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert_eq!(blob_li(&env.obj).await, before);

  // Late publication cannot commit once its write intent has been revoked.
  let before = blob_li(&env.obj).await;
  let ready = Rc::new(Notify::new());
  let resume = Rc::new(Notify::new());
  env.arm(Fault::PauseLock {
    prefix: bucket_lifecycle_lock_key(env.bucket_id),
    ready: Rc::clone(&ready),
    resume: Rc::clone(&resume),
  });
  let late_body = body(20);
  let late_put = env.call("PUT", "/rb-bkt/late", &[], &late_body);
  let revoke = async {
    timeout(Duration::from_secs(3), ready.notified())
      .await
      .expect("put reached publication lock");
    let mut rec = intent_li(&env.kv.inner).await.pop().expect("armed intent");
    let ikey = write_intent_key(&rec.coord);
    let ver = env
      .kv
      .inner
      .get_versioned(&ikey, None, None)
      .await
      .unwrap()
      .unwrap()
      .version;
    rec.state = WriteIntentState::Revoked;
    let fence = env.kv.inner.shard_fence(&ikey).unwrap();
    let item = WriteItem {
      key: ikey,
      op: WriteOp::Put(icode::encode(&rec)),
      cond: WriteCond::IfVersion(ver),
    };
    env
      .kv
      .inner
      .write_batch(&[fence], &[item], None)
      .await
      .unwrap();
    resume.notify_one();
  };
  let (late_resp, ()) = hio::join(late_put, revoke).await;
  assert_s3_err(&late_resp, 503, "ServiceUnavailable", "revoked intent");
  assert_eq!(env.call("GET", "/rb-bkt/late", &[], b"").await.status, 404);
  assert_eq!(env.sweeps(1).await, 1);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert_eq!(blob_li(&env.obj).await, before);

  // A lost rolled-back write still converges after the gateway restarts.
  env.arm(Fault::LostRolledBack);
  let lost = env.call("PUT", "/rb-bkt/restart", &[], &body(19)).await;
  assert_s3_err(&lost, 500, "InternalError", "rolled back before restart");
  assert_eq!(intent_li(&env.kv.inner).await.len(), 1);
  let before = blob_li(&env.obj).await;
  env.restart().await;
  assert_eq!(
    env.call("GET", "/rb-bkt/restart", &[], b"").await.status,
    404
  );
  let mut pending_swept = 0usize;
  for _ in 0..2 {
    pending_swept += env
      .sweep
      .sweep_pending_cleanups(None)
      .await
      .expect("pending cleanup sweep");
  }
  assert_eq!(pending_swept, 2);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert_eq!(blob_li(&env.obj).await.len(), before.len() - 1);
  assert_eq!(
    env.call("GET", "/rb-bkt/restart", &[], b"").await.status,
    404
  );
  let usage = env.call("GET", "/rb-bkt?usage", &[], b"").await;
  assert_eq!(usage.status, 200);
  assert_eq!(
    xml_tag(usage.body_str(), "ObjectCount").as_deref(),
    Some("5"),
    "usage matches the published objects after restart"
  );
  env.shutdown().await;
}

#[hio::test]
async fn healthy_publication_adds_no_write_intent_traffic_after_commit() {
  let env = Env::start("healthy", "ok-bkt").await;
  env.kv.trace.reset();
  assert_eq!(
    env.call("PUT", "/ok-bkt/src", &[], &body(21)).await.status,
    200
  );
  assert!(env.kv.trace.ops.get() > 0, "probe observed intent traffic");
  assert_eq!(env.kv.trace.after_commit_ops.get(), 0, "PUT after commit");

  env.kv.trace.reset();
  let copied = env
    .call("PUT", "/ok-bkt/copy", &ssec_copy_hdrs("/ok-bkt/src"), b"")
    .await;
  assert_eq!(copied.status, 200, "copy: {}", copied.body_str());
  assert!(env.kv.trace.ops.get() > 0);
  assert_eq!(env.kv.trace.after_commit_ops.get(), 0, "copy after commit");

  for (path, copy_src) in [("/ok-bkt/mp", None), ("/ok-bkt/mpc", Some("/ok-bkt/src"))] {
    let init_hdrs = if copy_src.is_some() {
      ssec_hdrs().to_vec()
    } else {
      Vec::new()
    };
    let init = env
      .call("POST", &format!("{path}?uploads"), &init_hdrs, b"")
      .await;
    assert_eq!(init.status, 200, "init {path}: {}", init.body_str());
    let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
    env.kv.trace.reset();
    let part_target = format!("{path}?partNumber=1&uploadId={uid}");
    let part = match copy_src {
      Some(src) => {
        env
          .call("PUT", &part_target, &ssec_copy_hdrs(src), b"")
          .await
      }
      None => env.call("PUT", &part_target, &[], &body(22)).await,
    };
    assert_eq!(part.status, 200, "part {path}: {}", part.body_str());
    assert!(env.kv.trace.ops.get() > 0);
    assert_eq!(env.kv.trace.after_commit_ops.get(), 0, "part after commit");
    let etag = part_etag(&env.kv.inner, env.bucket_id, &uid).await;
    let xml = complete_xml(&etag);
    let target = format!("{path}?uploadId={uid}");
    env.kv.trace.reset();
    let done = env.call("POST", &target, &[], xml.as_bytes()).await;
    assert_eq!(done.status, 200, "complete {path}: {}", done.body_str());
    assert_eq!(
      env.kv.trace.ops.get(),
      0,
      "manifest complete uses zero intents"
    );
    assert_eq!(
      env.kv.trace.after_commit_ops.get(),
      0,
      "complete after commit"
    );
  }
  let inline_9k = vec![0x61_u8; 9 * 1024];
  let tail_64k = body(23);
  let (uid, etags) = env
    .init_assembled_part_upload("/ok-bkt/assembled", &[&inline_9k, &inline_9k, &tail_64k])
    .await;
  env.kv.trace.reset();
  let done = env
    .complete_mp_parts("/ok-bkt/assembled", &uid, &etags)
    .await;
  assert_eq!(done.status, 200, "complete assembled: {}", done.body_str());
  assert!(env.kv.trace.ops.get() > 0);
  assert_eq!(
    env.kv.trace.after_commit_ops.get(),
    0,
    "assembled complete after commit"
  );
  assert!(intent_li(&env.kv.inner).await.is_empty());
  env.shutdown().await;
}

#[hio::test]
async fn undetermined_delete_reclaims_committed_orphan_in_two_rounds() {
  let env = Env::start("delkeep", "dk-bkt").await;
  assert_eq!(
    env.call("PUT", "/dk-bkt/obj", &[], &body(30)).await.status,
    200
  );
  let blob = object_blob_key(&env.kv.inner, env.bucket_id, "obj").await;
  assert!(blob_li(&env.obj).await.contains(&blob));
  env.arm(Fault::LostCommitted);
  let del = env.call("DELETE", "/dk-bkt/obj", &[], b"").await;
  assert_s3_err(&del, 500, "InternalError", "lost delete reply");
  assert!(env.fault_cleared());
  assert_eq!(env.call("GET", "/dk-bkt/obj", &[], b"").await.status, 404);
  let rec_li = intent_li(&env.kv.inner).await;
  assert_eq!(rec_li.len(), 1, "retired blob intent");
  assert_eq!(rec_li[0].state, WriteIntentState::Uncertain);
  assert!(
    blob_li(&env.obj).await.contains(&blob),
    "round 1 keeps payload"
  );
  assert_eq!(env.sweep.sweep_write_intents().await.expect("round 1"), 1);
  let rec_li = intent_li(&env.kv.inner).await;
  assert_eq!(rec_li[0].state, WriteIntentState::Revoked);
  assert!(blob_li(&env.obj).await.contains(&blob));
  assert_eq!(env.sweep.sweep_write_intents().await.expect("round 2"), 1);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert!(!blob_li(&env.obj).await.contains(&blob));
  env.shutdown().await;
}

#[hio::test]
async fn undetermined_delete_rollback_keeps_live_payload() {
  let env = Env::start("delrb", "dr-bkt").await;
  let keep_body = body(31);
  assert_eq!(
    env.call("PUT", "/dr-bkt/obj", &[], &keep_body).await.status,
    200
  );
  let blob = object_blob_key(&env.kv.inner, env.bucket_id, "obj").await;
  env.arm(Fault::LostRolledBack);
  let del = env.call("DELETE", "/dr-bkt/obj", &[], b"").await;
  assert_s3_err(&del, 500, "InternalError", "rolled back delete");
  assert_eq!(
    env.call("GET", "/dr-bkt/obj", &[], b"").await.body,
    keep_body
  );
  assert_eq!(intent_li(&env.kv.inner).await.len(), 1);
  assert_eq!(env.sweep.sweep_write_intents().await.expect("sweep"), 1);
  assert!(intent_li(&env.kv.inner).await.is_empty());
  assert!(blob_li(&env.obj).await.contains(&blob));
  assert_eq!(
    env.call("GET", "/dr-bkt/obj", &[], b"").await.body,
    keep_body
  );
  env.shutdown().await;
}
