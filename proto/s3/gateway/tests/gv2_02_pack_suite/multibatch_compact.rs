//! `GV2_02` multi-batch pack compaction, cross-batch `CopyObject` deduplication,
//! batch-gap deletion safety, and restart-safe retired-pack lease reclamation tests.

use core::{error::Error, time::Duration};
use std::net::SocketAddr;

use anydb_base::crypto::sha256;
use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{S3GatewayCfg, S3Store, bind_s3_gateway, meta::WriteIntentTarget};
use anydb_spi_obj::{ObjErr, ObjStore};
use hio::{
  spawn_local,
  time::{sleep, timeout},
};

use super::{
  gv2_02_support::{
    AsyncGate, GateKvStore, PackTestObj, expire_retired_pack_intents, list_all_catalogs,
    list_pack_ref_keys, list_retired_pack_intents, load_catalog, make_payload, pack_vol_key,
    setup_owner,
  },
  http::send_signed,
};

async fn put_obj(addr: SocketAddr, host: &str, creds: (&str, &[u8]), path: &str, body: &[u8]) {
  assert_eq!(
    send_signed((addr, host), "PUT", path, creds, &[], body)
      .await
      .status,
    200
  );
}

#[hio::test]
async fn gv2_02_multibatch_batch_gap_delete_all_batch1_preserves_survivors()
-> Result<(), Box<dyn Error>> {
  let kv = GateKvStore::new(MemKvStore::new());
  let obj = PackTestObj::default();
  let (ak, sk) = setup_owner(&kv, "gv202a", "gv202a", b"secret-gv202-a").await?;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  // Wait for all 80 needles (wire bytes include 64-byte per-needle overhead) so they seal as one pack.
  bound
    .store()
    .set_pack_batch_cfg(80 * (20 * 1024 + 64), 5_000);
  let srv = spawn_local(async move { bound.serve().await });

  put_obj(addr, &host, creds, "/mbkt", b"").await;

  // Put 80 x 20 KiB objects together in one pack volume so compaction splits into 2 batches.
  let mut expected = Vec::with_capacity(80);
  let mut tasks = Vec::with_capacity(80);
  for i in 0..80_usize {
    let key = format!("obj-{i:02}.bin");
    let body = make_payload(i as u8, 20 * 1024);
    expected.push((key.clone(), sha256(&body)));
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    tasks.push(spawn_local(async move {
      put_obj(
        addr,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/mbkt/{key}"),
        &body,
      )
      .await;
    }));
  }
  for t in tasks {
    t.await?;
  }

  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 1);
  let old_pack_id = cats[0].pack_id;

  let batch1_done = AsyncGate::default();
  let allow_batch2 = AsyncGate::default();
  kv.arm_batch_gap(batch1_done.clone(), allow_batch2.clone());

  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let compact_task =
    spawn_local(async move { compactor.compact_packed_volume_by_id(old_pack_id).await });
  timeout(Duration::from_secs(3), batch1_done.wait()).await?;

  // Between Batch 1 and Batch 2: new_cat must stay unsealed and survive deleting all 64 Batch 1 refs.
  let new_pack_id = kv.paused_new_pack_id();
  let mid_cat = load_catalog(&kv, new_pack_id)
    .await
    .expect("mid new_cat exists");
  assert!(!mid_cat.sealed);
  assert_eq!(mid_cat.live_byte, 64 * 20 * 1024);

  let batch1_keys = list_pack_ref_keys(&kv, new_pack_id).await;
  assert_eq!(batch1_keys.len(), 64);
  for k in &batch1_keys {
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/mbkt/{k}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }
  let mid_after_del = load_catalog(&kv, new_pack_id)
    .await
    .expect("unsealed new_cat must not be deleted at 0 live_byte");
  assert!(!mid_after_del.sealed);
  assert_eq!(mid_after_del.live_byte, 0);
  assert!(obj.head(&pack_vol_key(new_pack_id)).await.is_ok());

  allow_batch2.open();
  let compacted = timeout(Duration::from_secs(3), compact_task)
    .await??
    .expect("compaction ok")
    .expect("new pack id");
  assert_eq!(compacted, new_pack_id);
  assert!(load_catalog(&kv, old_pack_id).await.is_none());

  let final_cat = load_catalog(&kv, new_pack_id)
    .await
    .expect("final sealed new_cat");
  assert!(final_cat.sealed);
  assert_eq!(final_cat.live_byte, 16 * 20 * 1024);

  // All 16 Batch 2 survivors must be readable with exact hashes, then delete cleanly to zero.
  let batch2_keys = list_pack_ref_keys(&kv, new_pack_id).await;
  assert_eq!(batch2_keys.len(), 16);
  for k in &batch2_keys {
    let resp = send_signed((addr, &host), "GET", &format!("/mbkt/{k}"), creds, &[], b"").await;
    assert_eq!(resp.status, 200);
    let expect_hash = expected
      .iter()
      .find(|(name, _)| name == k)
      .expect("expected entry")
      .1;
    assert_eq!(sha256(&resp.body), expect_hash);
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/mbkt/{k}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }
  expire_retired_pack_intents(&kv).await;
  let sweeper = S3Store::new(kv.clone(), obj.clone())?;
  sweeper.flush_retired_packs().await?;
  assert!(list_all_catalogs(&kv).await.is_empty());
  assert!(matches!(
    obj.head(&pack_vol_key(new_pack_id)).await,
    Err(ObjErr::NotFound)
  ));

  stop.trigger();
  timeout(Duration::from_secs(2), srv).await???;
  Ok(())
}

#[hio::test]
async fn gv2_02_cross_batch_copy_object_no_double_live_byte_and_zero_cleanup()
-> Result<(), Box<dyn Error>> {
  let kv = GateKvStore::new(MemKvStore::new());
  let obj = PackTestObj::default();
  let (ak, sk) = setup_owner(&kv, "gv202b", "gv202b", b"secret-gv202-b").await?;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  // Bodies must exceed INLINE_MAX_BYTE (16 KiB) to use pack placement. Target equals the later
  // 70-object batch wire size; the initial two objects share one pack via the coalesce window
  // while keeping shared.bin's lower blob id first in compaction order.
  bound
    .store()
    .set_pack_batch_cfg(70 * (20 * 1024 + 64), 2_000);
  let srv = spawn_local(async move { bound.serve().await });

  put_obj(addr, &host, creds, "/cpkt", b"").await;

  let shared_body = make_payload(11, 20 * 1024);
  let tail_body = make_payload(22, 20 * 1024);
  let (ak1, sk1, host1, sb) = (ak.clone(), sk.clone(), host.clone(), shared_body.clone());
  let (ak2, sk2, host2, tb) = (ak.clone(), sk.clone(), host.clone(), tail_body.clone());
  let t1 =
    spawn_local(async move { put_obj(addr, &host1, (&ak1, &sk1), "/cpkt/shared.bin", &sb).await });
  sleep(Duration::from_millis(100)).await;
  let t2 =
    spawn_local(async move { put_obj(addr, &host2, (&ak2, &sk2), "/cpkt/tail.bin", &tb).await });
  t1.await?;
  t2.await?;

  // Create 70 zero-copy CopyObjects of shared.bin -> 71 PackObjRef rows sharing 1 blob_id (>64).
  for i in 0..70_usize {
    let resp = send_signed(
      (addr, &host),
      "PUT",
      &format!("/cpkt/cp-{i:02}.bin"),
      creds,
      &[("x-amz-copy-source", "/cpkt/shared.bin")],
      b"",
    )
    .await;
    assert_eq!(resp.status, 200);
  }

  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 1);
  let old_pack_id = cats[0].pack_id;

  let batch1_done = AsyncGate::default();
  let allow_batch2 = AsyncGate::default();
  kv.arm_batch_gap(batch1_done.clone(), allow_batch2.clone());

  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let compact_task =
    spawn_local(async move { compactor.compact_packed_volume_by_id(old_pack_id).await });
  timeout(Duration::from_secs(3), batch1_done.wait()).await?;

  let new_pack_id = kv.paused_new_pack_id();
  let mid_cat = load_catalog(&kv, new_pack_id).await.expect("mid new_cat");
  assert!(!mid_cat.sealed);
  assert_eq!(mid_cat.live_byte, 20 * 1024);

  // Delete 10 Batch 1 aliases before Batch 2 migrates the remaining shared aliases + tail.bin.
  let b1_keys = list_pack_ref_keys(&kv, new_pack_id).await;
  assert_eq!(b1_keys.len(), 64);
  for k in b1_keys.iter().take(10) {
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/cpkt/{k}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }

  allow_batch2.open();
  let compacted = timeout(Duration::from_secs(3), compact_task)
    .await??
    .expect("compaction ok")
    .expect("new pack");
  assert_eq!(compacted, new_pack_id);

  // live_byte must count shared_body once + tail_body once = 40 KiB, never double-counted.
  let final_cat = load_catalog(&kv, new_pack_id).await.expect("final new_cat");
  assert!(final_cat.sealed);
  assert_eq!(final_cat.live_byte, 40 * 1024);

  let remaining = list_pack_ref_keys(&kv, new_pack_id).await;
  for k in &remaining {
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/cpkt/{k}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }
  expire_retired_pack_intents(&kv).await;
  let sweeper = S3Store::new(kv.clone(), obj.clone())?;
  sweeper.flush_retired_packs().await?;
  assert!(list_all_catalogs(&kv).await.is_empty());
  assert!(matches!(
    obj.head(&pack_vol_key(new_pack_id)).await,
    Err(ObjErr::NotFound)
  ));

  // Sub-case: delete all 70 objects across Batch 1 + Batch 2 during batch gap -> 0 live_byte cleanup.
  let mut puts = Vec::with_capacity(70);
  for i in 0..70_usize {
    let body = make_payload(i.wrapping_add(50) as u8, 20 * 1024);
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    puts.push(spawn_local(async move {
      put_obj(
        addr,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/cpkt/all-{i:02}.bin"),
        &body,
      )
      .await;
    }));
  }
  for t in puts {
    t.await?;
  }
  let cats2 = list_all_catalogs(&kv).await;
  assert_eq!(cats2.len(), 1);
  let old_pack2 = cats2[0].pack_id;

  let b1_done2 = AsyncGate::default();
  let allow_b2_2 = AsyncGate::default();
  kv.arm_batch_gap(b1_done2.clone(), allow_b2_2.clone());
  let compactor2 = S3Store::new(kv.clone(), obj.clone())?;
  let task2 = spawn_local(async move { compactor2.compact_packed_volume_by_id(old_pack2).await });
  timeout(Duration::from_secs(3), b1_done2.wait()).await?;

  let new_pack2 = kv.paused_new_pack_id();
  for i in 0..70_usize {
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/cpkt/all-{i:02}.bin"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }
  allow_b2_2.open();
  let res2 = timeout(Duration::from_secs(3), task2).await??.expect("ok");
  assert_eq!(res2, None);
  expire_retired_pack_intents(&kv).await;
  let sweeper2 = S3Store::new(kv.clone(), obj.clone())?;
  sweeper2.flush_retired_packs().await?;
  assert!(list_all_catalogs(&kv).await.is_empty());
  assert!(matches!(
    obj.head(&pack_vol_key(old_pack2)).await,
    Err(ObjErr::NotFound)
  ));
  assert!(matches!(
    obj.head(&pack_vol_key(new_pack2)).await,
    Err(ObjErr::NotFound)
  ));

  stop.trigger();
  timeout(Duration::from_secs(2), srv).await???;
  Ok(())
}

#[hio::test]
async fn gv2_02_retired_pack_persists_across_restart_under_active_read_lease()
-> Result<(), Box<dyn Error>> {
  let kv = GateKvStore::new(MemKvStore::new());
  let obj = PackTestObj::default();
  let (ak, sk) = setup_owner(&kv, "gv202c", "gv202c", b"secret-gv202-c").await?;
  let stop1 = Shutdown::new();
  let bound1 = bind_s3_gateway(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: Some(Duration::from_millis(1000)),
      ..S3GatewayCfg::default()
    },
    stop1.clone(),
  )?;
  let addr1 = bound1.local_addr()?;
  let host1 = addr1.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  // Target equals the three 32 KiB needles' wire bytes so they seal into one pack volume.
  bound1
    .store()
    .set_pack_batch_cfg(3 * (32 * 1024 + 64), 5_000);
  let srv1 = spawn_local(async move { bound1.serve().await });

  put_obj(addr1, &host1, creds, "/rbkt", b"").await;
  let body_a = make_payload(3, 32 * 1024);
  let body_b = make_payload(4, 32 * 1024);
  let body_c = make_payload(5, 32 * 1024);
  let mut puts = Vec::new();
  for (name, body) in [
    ("a.bin", body_a.clone()),
    ("b.bin", body_b),
    ("c.bin", body_c),
  ] {
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host1.clone());
    puts.push(spawn_local(async move {
      put_obj(
        addr1,
        &host_c,
        (&ak_c, &sk_c),
        &format!("/rbkt/{name}"),
        &body,
      )
      .await;
    }));
  }
  for t in puts {
    t.await?;
  }

  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 1);
  let old_pack_id = cats[0].pack_id;

  // Hold an active read lease on store1 inside get_packed_needle_at before deleting and compacting.
  let get_entered = AsyncGate::default();
  let get_release = AsyncGate::default();
  *obj.pause_needle_get.borrow_mut() =
    Some((old_pack_id, get_entered.clone(), get_release.clone()));
  let (ak_g, sk_g, host_g) = (ak.clone(), sk.clone(), host1.clone());
  let get_task = spawn_local(async move {
    send_signed(
      (addr1, &host_g),
      "GET",
      "/rbkt/a.bin",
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
        (addr1, &host1),
        "DELETE",
        &format!("/rbkt/{name}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
  }

  // Background compaction retires old_pack_id while its read lease is active.
  let intents = timeout(Duration::from_secs(3), async {
    loop {
      let cur = list_retired_pack_intents(&kv).await;
      if !cur.is_empty() {
        break cur;
      }
      sleep(Duration::from_millis(25)).await;
    }
  })
  .await?;
  let cats = list_all_catalogs(&kv).await;
  assert_eq!(cats.len(), 1);
  let new_pack_id = cats[0].pack_id;
  assert_ne!(new_pack_id, old_pack_id);
  assert!(cats[0].sealed);
  assert_eq!(cats[0].live_byte, 32 * 1024);
  assert!(obj.head(&pack_vol_key(old_pack_id)).await.is_ok());

  assert_eq!(intents.len(), 1);
  assert_eq!(intents[0].target, WriteIntentTarget::RetiredBlob);
  assert_eq!(intents[0].coord.ver, old_pack_id);

  // Another live peer S3Store must respect store1's active reader grace while store1 is alive.
  let live_peer = S3Store::new(kv.clone(), obj.clone())?;
  assert_eq!(
    live_peer.compact_low_live_packs(50, 16).await?,
    Vec::<u64>::new()
  );
  assert!(obj.head(&pack_vol_key(old_pack_id)).await.is_ok());
  drop(live_peer);

  // Release read lease, shut down and drop store1 (simulating restart), then sweep on new store.
  get_release.open();
  let get_resp = timeout(Duration::from_secs(3), get_task).await??;
  assert_eq!(get_resp.status, 200);
  assert_eq!(get_resp.body, body_a);

  stop1.trigger();
  timeout(Duration::from_secs(2), srv1).await???;

  let stop2 = Shutdown::new();
  let bound2 = bind_s3_gateway(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      ..S3GatewayCfg::default()
    },
    stop2.clone(),
  )?;
  let addr2 = bound2.local_addr()?;
  let host2 = addr2.to_string();
  let srv2 = spawn_local(async move { bound2.serve().await });

  let store2 = S3Store::new(kv.clone(), obj.clone())?;
  assert_eq!(
    store2.compact_low_live_packs(50, 16).await?,
    Vec::<u64>::new()
  );
  assert!(obj.head(&pack_vol_key(old_pack_id)).await.is_ok());
  expire_retired_pack_intents(&kv).await;
  let _ = store2.compact_low_live_packs(50, 16).await?;
  assert!(matches!(
    obj.head(&pack_vol_key(old_pack_id)).await,
    Err(ObjErr::NotFound)
  ));
  assert!(list_retired_pack_intents(&kv).await.is_empty());

  let get2 = send_signed((addr2, &host2), "GET", "/rbkt/a.bin", creds, &[], b"").await;
  assert_eq!(get2.status, 200);
  assert_eq!(get2.body, body_a);

  stop2.trigger();
  timeout(Duration::from_secs(2), srv2).await???;
  Ok(())
}
