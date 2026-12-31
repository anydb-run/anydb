//! `GV4_04` compaction target ownership fencing regression tests.

use core::{error::Error, time::Duration};
use std::rc::Rc;

use anydb_base::now_ms;
use anydb_obj_s3::key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX};
use anydb_s3_gateway::S3Store;
use anydb_spi_kv::{KeyRange, KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::ObjStore;
use hio::{spawn_local, time::timeout};
use icode::{Decode, Encode};

use super::{
  gv2_02_support::{
    AsyncGate, GateKvStore, list_all_catalogs, load_catalog, make_payload, pack_vol_key,
  },
  http::send_signed,
  pack_retirement::{put_obj, start_stack},
};

const CLEANUP_KIND_PACK_TARGET: u8 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
struct TargetMirror {
  target_pack_id: u64,
  writer_id: u64,
  created_ms: u64,
  total_byte: u64,
  needle_li: Vec<(u64, u64, u32)>,
  counted_blob_li: Vec<u64>,
  generation: u64,
}

fn target_prefix_range() -> (Vec<u8>, Vec<u8>) {
  (
    vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_TARGET],
    vec![
      OBJ_PREFIX,
      OBJ_CLEANUP_PENDING,
      CLEANUP_KIND_PACK_TARGET + 1,
    ],
  )
}

async fn list_target_records(
  kv: &GateKvStore,
) -> Result<Vec<(Vec<u8>, TargetMirror)>, Box<dyn Error>> {
  let (start, end) = target_prefix_range();
  let pairs = kv
    .scan(&KeyRange::forward(start, end, 64), None, None)
    .await?;
  let mut out = Vec::with_capacity(pairs.len());
  for pair in pairs {
    out.push((pair.key, icode::decode::<TargetMirror>(&pair.val)?));
  }
  Ok(out)
}

async fn write_target_record(
  kv: &GateKvStore,
  key: &[u8],
  rec: &TargetMirror,
) -> Result<(), Box<dyn Error>> {
  let fence = kv.shard_fence(key)?;
  let item = WriteItem {
    key: key.to_vec(),
    op: WriteOp::Put(icode::encode(rec)),
    cond: WriteCond::None,
  };
  kv.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

#[hio::test]
async fn gv4_04_same_instance_reentry_rejected() -> Result<(), Box<dyn Error>> {
  let payload_len = 32 * 1024;
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv404c", 3 * (payload_len + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv404c", b"").await;
  let body_a = make_payload(21, payload_len);
  let mut puts = Vec::new();
  for (name, body) in [
    ("a.bin", body_a.clone()),
    ("b.bin", make_payload(22, payload_len)),
    ("c.bin", make_payload(23, payload_len)),
  ] {
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    puts.push(spawn_local(async move {
      put_obj(
        addr,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/gv404c/{name}"),
        &body,
      )
      .await;
    }));
  }
  for task in puts {
    task.await?;
  }
  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 1);
  let old_pack_id = cats[0].pack_id;
  for name in ["b.bin", "c.bin"] {
    assert_eq!(
      send_signed(
        addr,
        &host,
        "DELETE",
        &format!("/gv404c/{name}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }

  let entered = AsyncGate::default();
  let release = AsyncGate::default();
  kv.arm_pre_commit_pause(entered.clone(), release.clone());
  let store = Rc::new(S3Store::new(kv.clone(), obj.clone())?);
  let task_a = spawn_local({
    let store = Rc::clone(&store);
    async move { store.compact_packed_volume_by_id(old_pack_id).await }
  });
  timeout(Duration::from_secs(3), entered.wait()).await?;
  assert!(
    store
      .compact_packed_volume_by_id(old_pack_id)
      .await?
      .is_none()
  );
  release.open();
  let new_pack_id = timeout(Duration::from_secs(3), task_a)
    .await???
    .ok_or("first compaction must produce new pack")?;
  assert_ne!(new_pack_id, old_pack_id);
  let got = send_signed(addr, &host, "GET", "/gv404c/a.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, body_a);

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

#[hio::test]
async fn gv4_04_renewal_blocks_txn_takeover() -> Result<(), Box<dyn Error>> {
  let payload_len = 32 * 1024;
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv404d", 3 * (payload_len + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv404d", b"").await;
  let body_a = make_payload(31, payload_len);
  let mut puts = Vec::new();
  for (name, body) in [
    ("a.bin", body_a.clone()),
    ("b.bin", make_payload(32, payload_len)),
    ("c.bin", make_payload(33, payload_len)),
  ] {
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    puts.push(spawn_local(async move {
      put_obj(
        addr,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/gv404d/{name}"),
        &body,
      )
      .await;
    }));
  }
  for task in puts {
    task.await?;
  }
  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 1);
  let old_pack_id = cats[0].pack_id;
  for name in ["b.bin", "c.bin"] {
    assert_eq!(
      send_signed(
        addr,
        &host,
        "DELETE",
        &format!("/gv404d/{name}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }

  let entered_a = AsyncGate::default();
  let release_a = AsyncGate::default();
  kv.arm_pre_commit_pause(entered_a.clone(), release_a.clone());
  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let task_a = spawn_local(async move { compactor.compact_packed_volume_by_id(old_pack_id).await });
  timeout(Duration::from_secs(3), entered_a.wait()).await?;

  let mut recs = list_target_records(&kv).await?;
  assert_eq!(recs.len(), 1);
  recs[0].1.created_ms = 0;
  write_target_record(&kv, &recs[0].0, &recs[0].1).await?;

  let entered_b = AsyncGate::default();
  let release_b = AsyncGate::default();
  kv.arm_target_get_pause(entered_b.clone(), release_b.clone());
  let peer = S3Store::new(kv.clone(), obj.clone())?;
  let peer_task = spawn_local(async move { peer.flush_retired_packs().await });
  timeout(Duration::from_secs(3), entered_b.wait()).await?;
  let mut recs = list_target_records(&kv).await?;
  assert_eq!(recs.len(), 1);
  recs[0].1.created_ms = now_ms();
  write_target_record(&kv, &recs[0].0, &recs[0].1).await?;
  release_b.open();
  let flushed = timeout(Duration::from_secs(3), peer_task).await???;
  assert_eq!(flushed, 0);
  assert_eq!(list_target_records(&kv).await?.len(), 1);
  assert!(load_catalog(&kv, old_pack_id).await.is_some());

  release_a.open();
  let new_pack_id = timeout(Duration::from_secs(3), task_a)
    .await???
    .ok_or("compaction must finish after peer skips takeover")?;
  assert_ne!(new_pack_id, old_pack_id);
  assert!(load_catalog(&kv, old_pack_id).await.is_none());
  let new_cat = load_catalog(&kv, new_pack_id)
    .await
    .ok_or("new pack catalog must exist")?;
  assert!(new_cat.sealed);
  let got = send_signed(addr, &host, "GET", "/gv404d/a.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, body_a);

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

async fn mismatch_case(
  name: &'static str,
  mutate: fn(&mut TargetMirror),
) -> Result<(), Box<dyn Error>> {
  let payload_len = 32 * 1024;
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack(name, 3 * (payload_len + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  let bucket_path = format!("/{name}");
  put_obj(addr, &host, creds, &bucket_path, b"").await;
  let body_a = make_payload(41, payload_len);
  let mut puts = Vec::new();
  for (file, body) in [
    ("a.bin", body_a.clone()),
    ("b.bin", make_payload(42, payload_len)),
    ("c.bin", make_payload(43, payload_len)),
  ] {
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    let path = format!("/{name}/{file}");
    puts.push(spawn_local(async move {
      put_obj(addr, &host_c, (&ak_c, &sk_c), &path, &body).await;
    }));
  }
  for task in puts {
    task.await?;
  }
  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 1);
  let old_pack_id = cats[0].pack_id;
  for file in ["b.bin", "c.bin"] {
    assert_eq!(
      send_signed(
        addr,
        &host,
        "DELETE",
        &format!("/{name}/{file}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }

  let entered = AsyncGate::default();
  let release = AsyncGate::default();
  *obj.pause_compact.borrow_mut() = Some((entered.clone(), release.clone()));
  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let task = spawn_local(async move { compactor.compact_packed_volume_by_id(old_pack_id).await });
  timeout(Duration::from_secs(3), entered.wait()).await?;
  let mut recs = list_target_records(&kv).await?;
  assert_eq!(recs.len(), 1);
  let new_pack_id = recs[0].1.target_pack_id;
  mutate(&mut recs[0].1);
  let expected = recs[0].1.clone();
  write_target_record(&kv, &recs[0].0, &recs[0].1).await?;
  kv.arm_begin_failures([KvErr::Internal("injected save failure".into())]);
  release.open();
  let outcome = timeout(Duration::from_secs(3), task).await??;
  assert!(outcome.is_err());
  let after = list_target_records(&kv).await?;
  assert_eq!(after.len(), 1);
  assert_eq!(after[0].1, expected);
  assert!(obj.head(&pack_vol_key(new_pack_id)).await.is_ok());

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

#[hio::test]
async fn gv4_04_generation_mismatch_preserves_target() -> Result<(), Box<dyn Error>> {
  mismatch_case("gv404e", |rec| {
    rec.generation = rec.generation.saturating_add(5);
  })
  .await
}

#[hio::test]
async fn gv4_04_target_mismatch_preserves_target() -> Result<(), Box<dyn Error>> {
  mismatch_case("gv404f", |rec| {
    rec.target_pack_id = rec.target_pack_id.wrapping_add(10_000);
  })
  .await
}
