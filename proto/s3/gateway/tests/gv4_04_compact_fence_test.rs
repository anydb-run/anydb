//! `GV4_17` S3 compaction claim fencing and batch-stage lease renewal tests.

#[path = "common/http.rs"]
mod common;
#[path = "gv4_04_compact_fence/support.rs"]
mod support;

use core::{cell::Cell, error::Error, time::Duration};
use std::rc::Rc;

use anydb_base::now_ms;
use anydb_s3_gateway::S3Store;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use common::send_signed;
use hio::{
  spawn_local,
  time::{reset_wall_clock, sleep, timeout},
};
use support::{
  AsyncGate, CompactTargetMirror, INJECTED_KV_DELAY_MS, RETIRED_PACK_GRACE_MS,
  SIMULATED_BATCH_STEP_MS, WallClockPin, compact_target_key, copy_obj, list_catalogs_wide,
  list_pack_ref_keys_wide, load_catalog, make_payload, pack_vol_key, put_obj, set_wall_clock_ms,
  start_stack,
};

#[hio::test]
async fn gv4_17_two_instances_compact_same_pack_100_rounds() -> Result<(), Box<dyn Error>> {
  let payload_len = 20 * 1024;
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv417a", 3 * (payload_len + 64), 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv417a", b"").await;

  for round in 0..100_usize {
    let before_ids: Vec<u64> = list_catalogs_wide(&kv)
      .await
      .into_iter()
      .map(|cat| cat.pack_id)
      .collect();
    let bodies = [
      make_payload(round as u8, payload_len),
      make_payload(round.wrapping_add(1) as u8, payload_len),
      make_payload(round.wrapping_add(2) as u8, payload_len),
    ];
    let names = [
      format!("r{round:03}-a.bin"),
      format!("r{round:03}-b.bin"),
      format!("r{round:03}-c.bin"),
    ];
    let mut puts = Vec::new();
    for (idx, name) in names.iter().enumerate() {
      let body = bodies[idx].clone();
      let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
      let path = format!("/gv417a/{name}");
      puts.push(spawn_local(async move {
        put_obj(addr, &host_c, (&ak_c, &sk_c), &path, &body).await;
      }));
    }
    for task in puts {
      task.await?;
    }

    let created: Vec<u64> = list_catalogs_wide(&kv)
      .await
      .into_iter()
      .filter(|cat| !before_ids.contains(&cat.pack_id))
      .map(|cat| cat.pack_id)
      .collect();
    assert_eq!(created.len(), 1, "round {round} must create one pack");
    let old_pack_id = created[0];
    assert_eq!(
      send_signed(
        addr,
        &host,
        "DELETE",
        &format!("/gv417a/{}", names[2]),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );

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
      "round {round} must emit exactly one sealed new pack, got {produced:?}"
    );
    let new_pack_id = produced[0];
    assert_ne!(new_pack_id, old_pack_id);
    assert!(load_catalog(&kv, old_pack_id).await.is_none());
    let new_cat = load_catalog(&kv, new_pack_id)
      .await
      .ok_or("new pack catalog must exist")?;
    assert!(new_cat.sealed);
    assert_eq!(new_cat.live_byte, 2 * payload_len as u64);
    assert_eq!(list_catalogs_wide(&kv).await.len(), round + 1);

    for (name, body) in names.iter().take(2).zip(bodies.iter().take(2)) {
      let got = send_signed(
        addr,
        &host,
        "GET",
        &format!("/gv417a/{name}"),
        creds,
        &[],
        b"",
      )
      .await;
      assert_eq!(got.status, 200);
      assert_eq!(&got.body, body);
    }
  }

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

#[hio::test]
async fn gv4_17_clock_advance_peer_sweep_abandons_writer_and_preserves_old_pack()
-> Result<(), Box<dyn Error>> {
  let payload_len = 20 * 1024;
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv417b", payload_len + 64, 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv417b", b"").await;
  let shared = make_payload(17, payload_len);
  put_obj(addr, &host, creds, "/gv417b/shared.bin", &shared).await;
  for i in 0..64_usize {
    let dest = format!("/gv417b/cp-{i:02}.bin");
    copy_obj(addr, &host, creds, &dest, "/gv417b/shared.bin").await;
  }

  let cats = list_catalogs_wide(&kv).await;
  assert_eq!(cats.len(), 1);
  let old_pack_id = cats[0].pack_id;
  assert_eq!(list_pack_ref_keys_wide(&kv, old_pack_id).await.len(), 65);

  let base_ms = now_ms();
  let _clock = WallClockPin::pin_ms(base_ms);
  let entered = AsyncGate::default();
  let release = AsyncGate::default();
  kv.arm_pre_commit_pause(entered.clone(), release.clone());
  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let task = spawn_local(async move { compactor.compact_packed_volume_by_id(old_pack_id).await });
  timeout(Duration::from_secs(3), entered.wait()).await?;

  set_wall_clock_ms(base_ms + RETIRED_PACK_GRACE_MS + 10_000);
  let peer = S3Store::new(kv.clone(), obj.clone())?;
  let flushed = peer.flush_retired_packs().await?;
  assert!(
    flushed >= 1,
    "peer sweep must reclaim expired compact target"
  );
  assert!(load_catalog(&kv, old_pack_id).await.is_some());

  release.open();
  let outcome = timeout(Duration::from_secs(3), task).await???;
  assert_eq!(outcome, None);
  let old_cat = load_catalog(&kv, old_pack_id)
    .await
    .ok_or("old catalog must remain after abandoned compaction")?;
  assert!(old_cat.sealed);
  assert!(obj.head(&pack_vol_key(old_pack_id)).await.is_ok());
  // Restore the real clock before client reads; the guard still covers early exits.
  reset_wall_clock();

  for path in [
    "/gv417b/shared.bin",
    "/gv417b/cp-00.bin",
    "/gv417b/cp-63.bin",
  ] {
    let got = send_signed(addr, &host, "GET", path, creds, &[], b"").await;
    assert_eq!(got.status, 200);
    assert_eq!(got.body, shared);
  }

  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}

#[hio::test]
async fn gv4_17_5000_refs_long_batch_phase_single_writer_zero_takeovers()
-> Result<(), Box<dyn Error>> {
  let payload_len = 20 * 1024;
  let (kv, obj, addr, host, ak, sk, stop, srv) =
    start_stack("gv417c", payload_len + 64, 5_000).await?;
  let creds = (ak.as_str(), sk.as_slice());
  put_obj(addr, &host, creds, "/gv417c", b"").await;
  let shared = make_payload(23, payload_len);
  put_obj(addr, &host, creds, "/gv417c/shared.bin", &shared).await;

  const TOTAL_REFS: usize = 5_000;
  for chunk_start in (0..TOTAL_REFS - 1).step_by(64) {
    let mut tasks = Vec::new();
    let chunk_end = (chunk_start + 64).min(TOTAL_REFS - 1);
    for i in chunk_start..chunk_end {
      let dest = format!("/gv417c/cp-{i:04}.bin");
      let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
      tasks.push(spawn_local(async move {
        copy_obj(addr, &host_c, (&ak_c, &sk_c), &dest, "/gv417c/shared.bin").await;
      }));
    }
    for task in tasks {
      task.await?;
    }
  }

  let cats = list_catalogs_wide(&kv).await;
  assert_eq!(cats.len(), 1);
  let old_pack_id = cats[0].pack_id;
  assert_eq!(
    list_pack_ref_keys_wide(&kv, old_pack_id).await.len(),
    TOTAL_REFS
  );

  let base_ms = now_ms();
  let _clock = WallClockPin::pin_ms(base_ms);
  let batch_count = Rc::new(Cell::new(0usize));
  let takeover_count = Rc::new(Cell::new(0usize));
  let baseline = Rc::new(Cell::new(None::<(u64, u64)>));
  let clock_ms = Rc::new(Cell::new(base_ms));
  let in_hook = Rc::new(Cell::new(false));
  let peer = Rc::new(S3Store::new(kv.clone(), obj.clone())?);
  let hook_kv = kv.clone();
  let target_key = compact_target_key(old_pack_id);
  let hook_batch_count = Rc::clone(&batch_count);
  let hook_takeover_count = Rc::clone(&takeover_count);
  let hook_baseline = Rc::clone(&baseline);
  let hook_clock_ms = Rc::clone(&clock_ms);
  let hook_in_hook = Rc::clone(&in_hook);
  kv.set_batch_hook(Some(Rc::new(move || {
    let batch_count = Rc::clone(&hook_batch_count);
    let takeover_count = Rc::clone(&hook_takeover_count);
    let baseline = Rc::clone(&hook_baseline);
    let clock_ms = Rc::clone(&hook_clock_ms);
    let in_hook = Rc::clone(&hook_in_hook);
    let peer = Rc::clone(&peer);
    let hook_kv = hook_kv.clone();
    let target_key = target_key.clone();
    Box::pin(async move {
      if in_hook.replace(true) {
        return;
      }
      // Inject KV latency and advance the wall clock so the full batch phase exceeds 120s.
      sleep(Duration::from_millis(INJECTED_KV_DELAY_MS)).await;
      let next_clock = clock_ms.get().saturating_add(SIMULATED_BATCH_STEP_MS);
      clock_ms.set(next_clock);
      set_wall_clock_ms(next_clock);
      batch_count.set(batch_count.get().saturating_add(1));

      if let Some(raw) = hook_kv
        .get(&target_key, None, None)
        .await
        .expect("read target")
      {
        let rec = icode::decode::<CompactTargetMirror>(&raw).expect("decode target");
        assert_ne!(
          rec.target_pack_id, old_pack_id,
          "claimed target must point at a fresh pack volume"
        );
        assert!(
          rec.total_byte > 0,
          "renewed claim must keep the sealed target size"
        );
        assert!(
          !rec.needle_li.is_empty(),
          "renewed claim must keep the sealed needle locators"
        );
        assert!(
          rec.counted_blob_li.len() <= TOTAL_REFS,
          "counted blobs must stay within the migrated reference set"
        );
        match baseline.get() {
          None => baseline.set(Some((rec.writer_id, rec.generation))),
          Some((writer_id, generation))
            if rec.writer_id != writer_id || rec.generation != generation =>
          {
            takeover_count.set(takeover_count.get().saturating_add(1));
          }
          Some(_) => {}
        }
        let age = next_clock.saturating_sub(rec.created_ms);
        assert!(
          age < RETIRED_PACK_GRACE_MS,
          "batch renewal must keep claim fresh, age={age}ms"
        );
      }

      let peer_outcome = peer
        .compact_packed_volume_by_id(old_pack_id)
        .await
        .expect("peer compact attempt");
      assert!(
        peer_outcome.is_none(),
        "peer must not adopt a renewed claim"
      );
      let flushed = peer.flush_retired_packs().await.expect("peer flush");
      assert_eq!(flushed, 0, "fresh claim must not be swept");
      in_hook.set(false);
    })
  })));

  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let task = spawn_local(async move { compactor.compact_packed_volume_by_id(old_pack_id).await });
  let new_pack_id = timeout(Duration::from_secs(60), task)
    .await???
    .ok_or("compaction must produce new pack")?;
  assert_ne!(new_pack_id, old_pack_id);
  let batches = batch_count.get();
  assert_eq!(batches, TOTAL_REFS.div_ceil(64));
  assert!(batches as u64 * SIMULATED_BATCH_STEP_MS > RETIRED_PACK_GRACE_MS);
  assert_eq!(takeover_count.get(), 0);
  assert!(baseline.get().is_some());
  assert_eq!(list_catalogs_wide(&kv).await.len(), 1);
  let new_cat = load_catalog(&kv, new_pack_id)
    .await
    .ok_or("new pack catalog must exist")?;
  assert!(new_cat.sealed);
  assert_eq!(new_cat.live_byte, payload_len as u64);
  assert_eq!(
    list_pack_ref_keys_wide(&kv, new_pack_id).await.len(),
    TOTAL_REFS
  );
  // Restore the real clock before client reads; the guard still covers early exits.
  reset_wall_clock();

  for path in [
    "/gv417c/shared.bin",
    "/gv417c/cp-0000.bin",
    "/gv417c/cp-4998.bin",
  ] {
    let got = send_signed(addr, &host, "GET", path, creds, &[], b"").await;
    assert_eq!(got.status, 200);
    assert_eq!(got.body, shared);
  }

  kv.set_batch_hook(None);
  stop.trigger();
  let _ = timeout(Duration::from_secs(2), srv).await;
  Ok(())
}
