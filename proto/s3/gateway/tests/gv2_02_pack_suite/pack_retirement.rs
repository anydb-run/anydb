//! `GV3_03` retired pack grace, crash recovery, and multi-batch resume regression tests.

use core::{error::Error, time::Duration};
use std::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX, pack_catalog_range},
};
use anydb_s3_gateway::{S3GatewayCfg, S3Store, bind_s3_gateway, meta::WriteIntentTarget};
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ListPageReq, ObjErr, ObjStore};
use hio::{JoinHandle, spawn_local, time::timeout, yield_now};
use icode::{Decode, Encode};

use super::{
  gv2_02_support::{
    AsyncGate, GateKvStore, PackTestObj, expire_retired_pack_intents, list_all_catalogs,
    list_pack_ref_keys, list_retired_pack_intents, load_catalog, make_payload, pack_vol_key,
    setup_owner,
  },
  http::send_signed,
};

pub(super) async fn put_obj(
  addr: SocketAddr,
  host: &str,
  creds: (&str, &[u8]),
  path: &str,
  body: &[u8],
) {
  assert_eq!(
    send_signed((addr, host), "PUT", path, creds, &[], body)
      .await
      .status,
    200
  );
}

pub(super) async fn start_stack(
  name: &'static str,
  batch_bytes: usize,
  coalesce_ms: u64,
) -> Result<
  (
    GateKvStore,
    PackTestObj,
    SocketAddr,
    String,
    String,
    Vec<u8>,
    Shutdown,
    JoinHandle<()>,
  ),
  Box<dyn Error>,
> {
  let kv = GateKvStore::new(MemKvStore::new());
  let obj = PackTestObj::default();
  let secret = format!("secret-{name}");
  let (ak, sk) = setup_owner(&kv, name, name, secret.as_bytes()).await?;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )?;
  bound.store().set_pack_batch_cfg(batch_bytes, coalesce_ms);
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  Ok((kv, obj, addr, host, ak, sk, stop, srv))
}

#[hio::test]
async fn gv3_03_cross_node_reader_respects_grace_then_reclaims() -> Result<(), Box<dyn Error>> {
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv303a", 3 * (32 * 1024 + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv303a", b"").await;
  let body_a = make_payload(3, 32 * 1024);
  let body_b = make_payload(4, 32 * 1024);
  let body_c = make_payload(5, 32 * 1024);
  let mut puts = Vec::new();
  for (name, body) in [
    ("a.bin", body_a.clone()),
    ("b.bin", body_b),
    ("c.bin", body_c),
  ] {
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    puts.push(spawn_local(async move {
      put_obj(
        addr,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/gv303a/{name}"),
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

  let get_entered = AsyncGate::default();
  let get_release = AsyncGate::default();
  *obj.pause_needle_get.borrow_mut() =
    Some((old_pack_id, get_entered.clone(), get_release.clone()));
  let (ak_g, sk_g, host_g) = (ak.clone(), sk.clone(), host.clone());
  let get_task = spawn_local(async move {
    send_signed(
      (addr, &host_g),
      "GET",
      "/gv303a/a.bin",
      (&ak_g, &sk_g),
      &[],
      b"",
    )
    .await
  });
  timeout(Duration::from_secs(3), get_entered.wait()).await?;

  for name in ["b.bin", "c.bin"] {
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/gv303a/{name}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }

  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let new_pack_id = compactor
    .compact_packed_volume_by_id(old_pack_id)
    .await?
    .ok_or("compaction must produce new pack")?;
  assert_ne!(new_pack_id, old_pack_id);
  assert!(load_catalog(&kv, old_pack_id).await.is_none());
  assert!(obj.head(&pack_vol_key(old_pack_id)).await.is_ok());
  let intents = list_retired_pack_intents(&kv).await;
  assert_eq!(intents.len(), 1);
  assert_eq!(intents[0].target, WriteIntentTarget::RetiredBlob);
  assert_eq!(intents[0].coord.ver, old_pack_id);

  assert_eq!(compactor.flush_retired_packs().await?, 0);
  assert!(obj.head(&pack_vol_key(old_pack_id)).await.is_ok());
  let peer = S3Store::new(kv.clone(), obj.clone())?;
  assert_eq!(peer.flush_retired_packs().await?, 0);
  assert!(obj.head(&pack_vol_key(old_pack_id)).await.is_ok());

  get_release.open();
  let resp = timeout(Duration::from_secs(3), get_task).await??;
  assert_eq!(resp.status, 200);
  assert_eq!(resp.body, body_a);

  expire_retired_pack_intents(&kv).await;
  assert!(compactor.flush_retired_packs().await? >= 1);
  assert!(matches!(
    obj.head(&pack_vol_key(old_pack_id)).await,
    Err(ObjErr::NotFound)
  ));
  assert!(list_retired_pack_intents(&kv).await.is_empty());
  let reread = send_signed((addr, &host), "GET", "/gv303a/a.bin", creds, &[], b"").await;
  assert_eq!(reread.status, 200);
  assert_eq!(reread.body, body_a);

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

const CLEANUP_KIND_PACK_TARGET: u8 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
struct CompactTargetMirror {
  target_pack_id: u64,
  writer_id: u64,
  created_ms: u64,
  total_byte: u64,
  needle_li: Vec<(u64, u64, u32)>,
  counted_blob_li: Vec<u64>,
  generation: u64,
}

fn compact_target_prefix_range() -> (Vec<u8>, Vec<u8>) {
  (
    vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_TARGET],
    vec![
      OBJ_PREFIX,
      OBJ_CLEANUP_PENDING,
      CLEANUP_KIND_PACK_TARGET + 1,
    ],
  )
}

async fn list_catalogs_wide(kv: &GateKvStore) -> Result<Vec<PackCatalogRecord>, Box<dyn Error>> {
  let (start, end) = pack_catalog_range();
  let pairs = kv
    .scan(&KeyRange::forward(start, end, 512), None, None)
    .await?;
  let mut out = Vec::with_capacity(pairs.len());
  for pair in pairs {
    out.push(icode::decode::<PackCatalogRecord>(&pair.val)?);
  }
  Ok(out)
}

async fn expire_compact_targets(kv: &GateKvStore) -> Result<usize, Box<dyn Error>> {
  let (start, end) = compact_target_prefix_range();
  let pairs = kv
    .scan(&KeyRange::forward(start, end, 64), None, None)
    .await?;
  let mut count = 0usize;
  for pair in pairs {
    let mut rec = icode::decode::<CompactTargetMirror>(&pair.val)?;
    rec.created_ms = 0;
    let fence = kv.shard_fence(&pair.key)?;
    let item = WriteItem {
      key: pair.key,
      op: WriteOp::Put(icode::encode(&rec)),
      cond: WriteCond::None,
    };
    kv.write_batch(&[fence], &[item], None).await?;
    count += 1;
  }
  Ok(count)
}

async fn count_compact_targets(kv: &GateKvStore) -> Result<usize, Box<dyn Error>> {
  let (start, end) = compact_target_prefix_range();
  Ok(
    kv.scan(&KeyRange::forward(start, end, 64), None, None)
      .await?
      .len(),
  )
}

#[hio::test]
async fn gv4_04_concurrent_compaction_single_owner_100_rounds() -> Result<(), Box<dyn Error>> {
  let payload_len = 20 * 1024;
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv404a", 3 * (payload_len + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv404a", b"").await;

  for round in 0..100_usize {
    let before_ids: Vec<u64> = list_catalogs_wide(&kv)
      .await?
      .into_iter()
      .map(|cat| cat.pack_id)
      .collect();
    let body_a = make_payload(round as u8, payload_len);
    let names = [
      format!("r{round:03}-a.bin"),
      format!("r{round:03}-b.bin"),
      format!("r{round:03}-c.bin"),
    ];
    let mut puts = Vec::new();
    for (idx, name) in names.iter().enumerate() {
      let body = if idx == 0 {
        body_a.clone()
      } else {
        make_payload((round as u8).wrapping_add(idx as u8), payload_len)
      };
      let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
      let path = format!("/gv404a/{name}");
      puts.push(spawn_local(async move {
        put_obj(addr, &host_c, (&ak_c, &sk_c), &path, &body).await;
      }));
    }
    for task in puts {
      task.await?;
    }

    let after_puts = list_catalogs_wide(&kv).await?;
    let created: Vec<u64> = after_puts
      .iter()
      .filter(|cat| !before_ids.contains(&cat.pack_id))
      .map(|cat| cat.pack_id)
      .collect();
    assert_eq!(created.len(), 1, "round {round} must create one pack");
    let old_pack_id = created[0];

    for name in &names[1..] {
      assert_eq!(
        send_signed(
          (addr, &host),
          "DELETE",
          &format!("/gv404a/{name}"),
          creds,
          &[],
          b""
        )
        .await
        .status,
        204
      );
    }

    let compactor_a = S3Store::new(kv.clone(), obj.clone())?;
    let compactor_b = S3Store::new(kv.clone(), obj.clone())?;
    let task_a =
      spawn_local(async move { compactor_a.compact_packed_volume_by_id(old_pack_id).await });
    let task_b =
      spawn_local(async move { compactor_b.compact_packed_volume_by_id(old_pack_id).await });
    let (res_a, res_b) = hio::join(task_a, task_b).await;
    let res_a = res_a??;
    let res_b = res_b??;
    let produced: Vec<u64> = [res_a, res_b].into_iter().flatten().collect();
    assert_eq!(
      produced.len(),
      1,
      "round {round} must produce exactly one new pack, got {produced:?}"
    );
    let new_pack_id = produced[0];
    assert_ne!(new_pack_id, old_pack_id);
    assert!(load_catalog(&kv, old_pack_id).await.is_none());
    let new_cat = load_catalog(&kv, new_pack_id)
      .await
      .ok_or("new pack catalog must exist")?;
    assert!(new_cat.sealed);
    assert_eq!(new_cat.live_byte, payload_len as u64);
    assert_eq!(list_catalogs_wide(&kv).await?.len(), round + 1);

    let got = send_signed(
      (addr, &host),
      "GET",
      &format!("/gv404a/{}", names[0]),
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(got.status, 200);
    assert_eq!(got.body, body_a);
  }

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

#[hio::test]
async fn gv4_04_expired_claim_fences_batch_commit_and_preserves_old_pack()
-> Result<(), Box<dyn Error>> {
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv404b", 3 * (32 * 1024 + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv404b", b"").await;
  let body_a = make_payload(13, 32 * 1024);
  let mut puts = Vec::new();
  for (name, body) in [
    ("a.bin", body_a.clone()),
    ("b.bin", make_payload(14, 32 * 1024)),
    ("c.bin", make_payload(15, 32 * 1024)),
  ] {
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    puts.push(spawn_local(async move {
      put_obj(
        addr,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/gv404b/{name}"),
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
        (addr, &host),
        "DELETE",
        &format!("/gv404b/{name}"),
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
  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let task = spawn_local(async move { compactor.compact_packed_volume_by_id(old_pack_id).await });
  timeout(Duration::from_secs(3), entered.wait()).await?;

  // Simulate advancing the wall clock beyond the grace window after the copy completed.
  assert_eq!(expire_compact_targets(&kv).await?, 1);
  let peer = S3Store::new(kv.clone(), obj.clone())?;
  assert!(peer.flush_retired_packs().await? >= 1);
  assert_eq!(count_compact_targets(&kv).await?, 0);

  release.open();
  let compacted = timeout(Duration::from_secs(3), task).await???;
  assert_eq!(compacted, None);
  assert!(list_retired_pack_intents(&kv).await.is_empty());
  let old_cat = load_catalog(&kv, old_pack_id)
    .await
    .ok_or("old catalog must remain after abandoned compaction")?;
  assert!(old_cat.sealed);
  assert!(obj.head(&pack_vol_key(old_pack_id)).await.is_ok());
  let got = send_signed((addr, &host), "GET", "/gv404b/a.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, body_a);

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

#[hio::test]
async fn gv3_03_crashed_unsealed_target_is_reaped_by_sweep() -> Result<(), Box<dyn Error>> {
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv303d", 3 * (32 * 1024 + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv303d", b"").await;
  let body_a = make_payload(9, 32 * 1024);
  let mut puts = Vec::new();
  for (name, body) in [
    ("a.bin", body_a.clone()),
    ("b.bin", make_payload(10, 32 * 1024)),
    ("c.bin", make_payload(11, 32 * 1024)),
  ] {
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    puts.push(spawn_local(async move {
      put_obj(
        addr,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/gv303d/{name}"),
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
  let old_key = pack_vol_key(old_pack_id);
  for name in ["b.bin", "c.bin"] {
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/gv303d/{name}"),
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
  kv.arm_pre_commit_pause(entered.clone(), release);
  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let task = spawn_local(async move { compactor.compact_packed_volume_by_id(old_pack_id).await });
  timeout(Duration::from_secs(3), entered.wait()).await?;
  task.abort();
  yield_now().await;

  let page = obj
    .inner
    .list_page(&ListPageReq::prefix("pack/", 64))
    .await?;
  let orphan_key = page
    .item_li
    .iter()
    .map(|item| item.key.clone())
    .find(|key| key.as_str() != old_key.as_str())
    .ok_or("crashed target volume must exist")?;
  assert!(obj.head(&orphan_key).await.is_ok());
  assert!(load_catalog(&kv, old_pack_id).await.is_some());

  let fresh = S3Store::new(kv.clone(), obj.clone())?;
  assert_eq!(fresh.flush_retired_packs().await?, 0);
  assert_eq!(expire_compact_targets(&kv).await?, 1);
  assert!(fresh.flush_retired_packs().await? >= 1);
  assert!(matches!(obj.head(&orphan_key).await, Err(ObjErr::NotFound)));
  assert!(load_catalog(&kv, old_pack_id).await.is_some());
  assert!(obj.head(&old_key).await.is_ok());
  let got = send_signed((addr, &host), "GET", "/gv303d/a.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, body_a);

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

#[hio::test]
async fn gv3_03_final_commit_crash_recovery_reclaims_persisted_old_pack()
-> Result<(), Box<dyn Error>> {
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv303b", 3 * (32 * 1024 + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv303b", b"").await;
  let body_a = make_payload(6, 32 * 1024);
  let body_b = make_payload(7, 32 * 1024);
  let body_c = make_payload(8, 32 * 1024);
  let mut puts = Vec::new();
  for (name, body) in [
    ("a.bin", body_a.clone()),
    ("b.bin", body_b),
    ("c.bin", body_c),
  ] {
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    puts.push(spawn_local(async move {
      put_obj(
        addr,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/gv303b/{name}"),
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
        (addr, &host),
        "DELETE",
        &format!("/gv303b/{name}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }
  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let new_pack = compactor
    .compact_packed_volume_by_id(old_pack_id)
    .await?
    .ok_or("compaction must produce new pack")?;
  assert_ne!(new_pack, old_pack_id);
  assert!(load_catalog(&kv, old_pack_id).await.is_none());
  assert!(obj.head(&pack_vol_key(old_pack_id)).await.is_ok());
  assert_eq!(list_retired_pack_intents(&kv).await.len(), 1);
  drop(compactor);

  let fresh = S3Store::new(kv.clone(), obj.clone())?;
  assert_eq!(fresh.flush_retired_packs().await?, 0);
  expire_retired_pack_intents(&kv).await;
  assert!(fresh.flush_retired_packs().await? >= 1);
  assert!(matches!(
    obj.head(&pack_vol_key(old_pack_id)).await,
    Err(ObjErr::NotFound)
  ));
  assert!(list_retired_pack_intents(&kv).await.is_empty());
  let got = send_signed((addr, &host), "GET", "/gv303b/a.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, body_a);

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

#[hio::test]
async fn gv3_03_multibatch_failure_retry_reuses_target_without_unsealed_orphan()
-> Result<(), Box<dyn Error>> {
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv303c", 80 * (20 * 1024 + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv303c", b"").await;
  let mut puts = Vec::with_capacity(80);
  for i in 0..80_usize {
    let body = make_payload(i as u8, 20 * 1024);
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    puts.push(spawn_local(async move {
      put_obj(
        addr,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/gv303c/obj-{i:02}.bin"),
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

  kv.arm_second_batch_failure();
  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  assert!(
    compactor
      .compact_packed_volume_by_id(old_pack_id)
      .await
      .is_err()
  );
  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 2);
  let old_cat = load_catalog(&kv, old_pack_id)
    .await
    .ok_or("old catalog must remain")?;
  assert!(old_cat.sealed);
  let unsealed = cats
    .iter()
    .find(|cat| !cat.sealed)
    .ok_or("unsealed target catalog must remain")?;
  let new_pack_id = unsealed.pack_id;
  assert!(list_retired_pack_intents(&kv).await.is_empty());

  kv.clear_batch_failure();
  let resumed = compactor
    .compact_packed_volume_by_id(old_pack_id)
    .await?
    .ok_or("retry must finish compaction")?;
  assert_eq!(resumed, new_pack_id);
  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 1);
  assert_eq!(cats[0].pack_id, new_pack_id);
  assert!(cats[0].sealed);
  assert!(load_catalog(&kv, old_pack_id).await.is_none());
  assert_eq!(list_pack_ref_keys(&kv, new_pack_id).await.len(), 80);
  let got = send_signed((addr, &host), "GET", "/gv303c/obj-79.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, make_payload(79, 20 * 1024));

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}
