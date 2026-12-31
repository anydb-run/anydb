//! Held-shard MVCC GC floor and tombstone reclamation coverage (`UL1_16`).

use super::*;

#[test]
fn ul1_16_held_shard_without_roster_proof_keeps_every_mvcc_version() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let clock = Rc::new(Cell::new(1_000_u64));
    let shard_id = ShardId(51);
    let (obj, mgr, epoch) = held_shard_manager(shard_id, &clock).await?;
    assert_eq!(epoch, Epoch(1));
    let version_li = seed_mvcc_versions(&mgr, shard_id).await?;
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), None);
    assert_fail_closed_round(&obj, &mgr, shard_id, epoch, 1_000, &version_li).await?;
    Ok(())
  }))
}

#[test]
fn ul1_16_roster_floor_folds_versions_below_the_member_clamp() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let clock = Rc::new(Cell::new(1_000_u64));
    let shard_id = ShardId(52);
    let (obj, mgr, epoch) = held_shard_manager(shard_id, &clock).await?;
    seed_mvcc_versions(&mgr, shard_id).await?;
    let (ks1, ks2) = (coverage_member(1), coverage_member(2));
    mgr
      .set_coverage_roster(shard_id, epoch, coverage_roster(1, ks1, ks2))
      .await?;
    let proof = advance_clamped_floor(&mgr, shard_id, epoch, 1, [ks1, ks2], clock.get()).await?;
    assert_eq!(proof.floor, HlcTs::new(100, 0));
    let expected_ts = compose_tso_u64(100, 0)?;
    assert_eq!(
      authorized_gc_safe_point(&mgr, shard_id, epoch),
      Some(expected_ts)
    );
    let policy = test_policy();
    let round = drive_held_shard_compaction_once(&obj, &mgr, shard_id, policy, 1_000)
      .await?
      .ok_or("expected a coordinator round for the held shard")?;
    assert!(round.scheduled_job);
    let rec = held_compaction_store(&obj, shard_id, epoch)
      .load_record()
      .await?;
    assert_eq!(rec.job_ext_li.len(), 1);
    assert!(rec.job_ext_li[0].can_drop_tombstones);
    assert_eq!(rec.job_ext_li[0].mvcc_gc, Some((Epoch(1), expected_ts)));
    let (out_id, entry_cnt) = run_held_worker(&obj, shard_id, epoch, 1_010, "ul1-16-floor").await?;
    assert_eq!(entry_cnt, 3);
    let kept_key_li: Vec<Vec<u8>> = [700_u64, 400, 100]
      .iter()
      .map(|&ms| encode_mvcc_key(b"shared", HlcTs::new(ms, 0)))
      .collect();
    assert_eq!(
      sst_entry_keys(&obj, &scope_for_shard(shard_id), out_id).await?,
      kept_key_li
    );
    let commit = drive_held_shard_compaction_once(&obj, &mgr, shard_id, policy, 1_020)
      .await?
      .ok_or("expected a commit round for the held shard")?;
    assert_eq!(commit.committed_jobs, 1);
    let engine = mgr.engine_live(shard_id)?;
    assert_eq!(engine.manifest_snapshot().sst_li.len(), 1);
    for ms in HELD_MVCC_MS_LI {
      let key = encode_mvcc_key(b"shared", HlcTs::new(ms, 0));
      let expected = (ms >= 100).then(|| encode_mvcc_put_owned(ms.to_be_bytes().to_vec(), 0));
      assert_eq!(
        engine.get(key.as_slice()).await?,
        expected,
        "unexpected MVCC state at {ms}ms"
      );
    }
    Ok(())
  }))
}

#[test]
fn ul1_16_long_read_clamps_watermark_and_release_reclaims_versions() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let clock = Rc::new(Cell::new(1_000_u64));
    let shard_id = ShardId(55);
    let (obj, mgr, epoch) = held_shard_manager(shard_id, &clock).await?;
    let (ks1, ks2) = (coverage_member(1), coverage_member(2));
    mgr
      .set_coverage_roster(shard_id, epoch, coverage_roster(1, ks1, ks2))
      .await?;
    let scope = scope_for_shard(shard_id);
    seed_mvcc_versions(&mgr, shard_id).await?;
    let lease = mgr
      .register_reader(&ReaderRegReq {
        shard: shard_id,
        epoch,
        reader_id: 1,
        member: ks1,
        read_ts: HlcTs::new(100, 0),
        ttl_ms: 10_000,
      })
      .await?;
    let now_ms = clock.get();
    advance_floor_to(
      &mgr,
      shard_id,
      epoch,
      1,
      &[
        safe_report(ks1, epoch, 1, 500, now_ms),
        safe_report(ks2, epoch, 1, 500, now_ms),
      ],
      100,
    )
    .await?;
    let ts100 = compose_tso_u64(100, 0)?;
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), Some(ts100));
    let report =
      drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1_000_000), 1_000)
        .await?
        .ok_or("expected a coordinator round for the held shard")?;
    assert!(report.scheduled_job);
    assert_eq!(
      submitted_gc_binding(&obj, shard_id, epoch).await?,
      Some((epoch, ts100))
    );
    assert_eq!(
      held_compaction_store(&obj, shard_id, epoch)
        .load_mvcc_safe_point()
        .await?,
      Some(ts100)
    );
    let (out_id, entry_cnt) =
      run_held_worker_at(&obj, shard_id, epoch, 1_010, "ul1-16-long-read", 1_000).await?;
    assert_eq!(entry_cnt, 3);
    let mut expected_li: Vec<Vec<u8>> = [700_u64, 400, 100]
      .iter()
      .map(|&ms| encode_mvcc_key(b"shared", HlcTs::new(ms, 0)))
      .collect();
    expected_li.sort();
    assert_eq!(sst_entry_keys(&obj, &scope, out_id).await?, expected_li);
    let commit =
      drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1_000_000), 1_020)
        .await?
        .ok_or("expected a commit round for the held shard")?;
    assert_eq!(commit.committed_jobs, 1);
    mgr.release_reader(&lease).await?;
    let now_ms = clock.get();
    advance_floor_to(
      &mgr,
      shard_id,
      epoch,
      1,
      &[
        safe_report(ks1, epoch, 1, 500, now_ms),
        safe_report(ks2, epoch, 1, 500, now_ms),
      ],
      500,
    )
    .await?;
    let ts500 = compose_tso_u64(500, 0)?;
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), Some(ts500));
    let report = drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1), 1_030)
      .await?
      .ok_or("expected a second coordinator round for the held shard")?;
    assert!(report.scheduled_job);
    assert_eq!(
      submitted_gc_binding(&obj, shard_id, epoch).await?,
      Some((epoch, ts500))
    );
    assert_eq!(
      held_compaction_store(&obj, shard_id, epoch)
        .load_mvcc_safe_point()
        .await?,
      Some(ts500)
    );
    let (out_id, entry_cnt) =
      run_held_worker_at(&obj, shard_id, epoch, 1_040, "ul1-16-long-read-2", 2_000).await?;
    assert_eq!(entry_cnt, 2);
    let mut expected_li: Vec<Vec<u8>> = [700_u64, 400]
      .iter()
      .map(|&ms| encode_mvcc_key(b"shared", HlcTs::new(ms, 0)))
      .collect();
    expected_li.sort();
    assert_eq!(sst_entry_keys(&obj, &scope, out_id).await?, expected_li);
    let commit = drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1), 1_050)
      .await?
      .ok_or("expected a second commit round for the held shard")?;
    assert_eq!(commit.committed_jobs, 1);
    let engine = mgr.engine_live(shard_id)?;
    assert_eq!(engine.manifest_snapshot().sst_li.len(), 1);
    let dropped_key = encode_mvcc_key(b"shared", HlcTs::new(100, 0));
    assert_eq!(engine.get(dropped_key.as_slice()).await?, None);
    let kept_key = encode_mvcc_key(b"shared", HlcTs::new(400, 0));
    let kept_val = encode_mvcc_put_owned(400_u64.to_be_bytes().to_vec(), 0);
    assert_eq!(engine.get(kept_key.as_slice()).await?, Some(kept_val));
    Ok(())
  }))
}

#[test]
fn ul1_16_active_barrier_clamps_watermark_and_release_reclaims_versions() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let clock = Rc::new(Cell::new(1_000_u64));
    let shard_id = ShardId(56);
    let (obj, mgr, epoch) = held_shard_manager(shard_id, &clock).await?;
    let (ks1, ks2) = (coverage_member(1), coverage_member(2));
    mgr
      .set_coverage_roster(shard_id, epoch, coverage_roster(1, ks1, ks2))
      .await?;
    let scope = scope_for_shard(shard_id);
    seed_mvcc_versions(&mgr, shard_id).await?;
    let now_ms = clock.get();
    advance_floor_to(
      &mgr,
      shard_id,
      epoch,
      1,
      &[
        safe_report_with_barrier(ks1, epoch, 1, Some(100), 500, now_ms),
        safe_report(ks2, epoch, 1, 500, now_ms),
      ],
      100,
    )
    .await?;
    let ts100 = compose_tso_u64(100, 0)?;
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), Some(ts100));
    let report =
      drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1_000_000), 1_000)
        .await?
        .ok_or("expected a coordinator round for the held shard")?;
    assert!(report.scheduled_job);
    assert_eq!(
      submitted_gc_binding(&obj, shard_id, epoch).await?,
      Some((epoch, ts100))
    );
    let (out_id, entry_cnt) =
      run_held_worker_at(&obj, shard_id, epoch, 1_010, "ul1-16-barrier", 1_000).await?;
    assert_eq!(entry_cnt, 3);
    let mut expected_li: Vec<Vec<u8>> = [700_u64, 400, 100]
      .iter()
      .map(|&ms| encode_mvcc_key(b"shared", HlcTs::new(ms, 0)))
      .collect();
    expected_li.sort();
    assert_eq!(sst_entry_keys(&obj, &scope, out_id).await?, expected_li);
    let commit =
      drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1_000_000), 1_020)
        .await?
        .ok_or("expected a commit round for the held shard")?;
    assert_eq!(commit.committed_jobs, 1);
    let now_ms = clock.get();
    advance_floor_to(
      &mgr,
      shard_id,
      epoch,
      1,
      &[
        safe_report(ks1, epoch, 1, 500, now_ms),
        safe_report(ks2, epoch, 1, 500, now_ms),
      ],
      500,
    )
    .await?;
    let ts500 = compose_tso_u64(500, 0)?;
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), Some(ts500));
    let report = drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1), 1_030)
      .await?
      .ok_or("expected a second coordinator round for the held shard")?;
    assert!(report.scheduled_job);
    assert_eq!(
      submitted_gc_binding(&obj, shard_id, epoch).await?,
      Some((epoch, ts500))
    );
    let (out_id, entry_cnt) =
      run_held_worker_at(&obj, shard_id, epoch, 1_040, "ul1-16-barrier-2", 2_000).await?;
    assert_eq!(entry_cnt, 2);
    let mut expected_li: Vec<Vec<u8>> = [700_u64, 400]
      .iter()
      .map(|&ms| encode_mvcc_key(b"shared", HlcTs::new(ms, 0)))
      .collect();
    expected_li.sort();
    assert_eq!(sst_entry_keys(&obj, &scope, out_id).await?, expected_li);
    let commit = drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1), 1_050)
      .await?
      .ok_or("expected a second commit round for the held shard")?;
    assert_eq!(commit.committed_jobs, 1);
    Ok(())
  }))
}

#[test]
fn ul1_16_tombstone_reclamation_is_gated_by_verified_watermark() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let clock = Rc::new(Cell::new(1_000_u64));
    let shard_id = ShardId(57);
    let (obj, mgr, epoch) = held_shard_manager(shard_id, &clock).await?;
    let scope = scope_for_shard(shard_id);
    seed_mvcc_tombstone_versions(&mgr, shard_id).await?;
    let stale_ts = compose_tso_u64(700, 0)?;
    let stale_store = held_compaction_store(&obj, shard_id, epoch);
    assert_eq!(
      stale_store.publish_mvcc_safe_point(stale_ts).await?,
      stale_ts
    );
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), None);
    let report =
      drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1_000_000), 1_000)
        .await?
        .ok_or("expected a fail-closed coordinator round for the held shard")?;
    assert!(report.scheduled_job);
    assert_eq!(submitted_gc_binding(&obj, shard_id, epoch).await?, None);
    let (out_id, entry_cnt) =
      run_held_worker_at(&obj, shard_id, epoch, 1_010, "ul1-16-gate", 3_000).await?;
    assert_eq!(entry_cnt, 9);
    let mut expected_all = vec![
      encode_mvcc_key(b"gone", HlcTs::new(80, 0)),
      encode_mvcc_key(b"gone", HlcTs::new(50, 0)),
      encode_mvcc_key(b"late", HlcTs::new(400, 0)),
      encode_mvcc_key(b"late", HlcTs::new(300, 0)),
      encode_mvcc_key(b"shared", HlcTs::new(700, 0)),
      encode_mvcc_key(b"shared", HlcTs::new(400, 0)),
      encode_mvcc_key(b"shared", HlcTs::new(100, 0)),
      encode_mvcc_key(b"shared", HlcTs::new(80, 0)),
      encode_mvcc_key(b"shared", HlcTs::new(50, 0)),
    ];
    expected_all.sort();
    assert_eq!(sst_entry_keys(&obj, &scope, out_id).await?, expected_all);
    let commit =
      drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1_000_000), 1_020)
        .await?
        .ok_or("expected a commit round for the held shard")?;
    assert_eq!(commit.committed_jobs, 1);
    let engine = mgr.engine_live(shard_id)?;
    let gone_delete_key = encode_mvcc_key(b"gone", HlcTs::new(80, 0));
    assert_eq!(
      engine.get(gone_delete_key.as_slice()).await?,
      Some(vec![0_u8])
    );
    let (ks1, ks2) = (coverage_member(1), coverage_member(2));
    mgr
      .set_coverage_roster(shard_id, epoch, coverage_roster(1, ks1, ks2))
      .await?;
    let now_ms = clock.get();
    advance_floor_to(
      &mgr,
      shard_id,
      epoch,
      1,
      &[
        safe_report(ks1, epoch, 1, 500, now_ms),
        safe_report(ks2, epoch, 1, 500, now_ms),
      ],
      500,
    )
    .await?;
    let ts500 = compose_tso_u64(500, 0)?;
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), Some(ts500));
    let report = drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1), 1_030)
      .await?
      .ok_or("expected a second coordinator round for the held shard")?;
    assert!(report.scheduled_job);
    assert_eq!(
      submitted_gc_binding(&obj, shard_id, epoch).await?,
      Some((epoch, ts500))
    );
    assert_eq!(
      held_compaction_store(&obj, shard_id, epoch)
        .load_mvcc_safe_point()
        .await?,
      Some(stale_ts)
    );
    let (out_id, entry_cnt) =
      run_held_worker_at(&obj, shard_id, epoch, 1_040, "ul1-16-gate-2", 4_000).await?;
    assert_eq!(entry_cnt, 2);
    let mut expected_kept = vec![
      encode_mvcc_key(b"shared", HlcTs::new(700, 0)),
      encode_mvcc_key(b"shared", HlcTs::new(400, 0)),
    ];
    expected_kept.sort();
    assert_eq!(sst_entry_keys(&obj, &scope, out_id).await?, expected_kept);
    let commit = drive_held_shard_compaction_once(&obj, &mgr, shard_id, gc_test_policy(1), 1_050)
      .await?
      .ok_or("expected a second commit round for the held shard")?;
    assert_eq!(commit.committed_jobs, 1);
    let engine = mgr.engine_live(shard_id)?;
    assert_eq!(engine.manifest_snapshot().sst_li.len(), 1);
    assert_eq!(engine.get(gone_delete_key.as_slice()).await?, None);
    let late_delete_key = encode_mvcc_key(b"late", HlcTs::new(400, 0));
    assert_eq!(engine.get(late_delete_key.as_slice()).await?, None);
    let dropped_key = encode_mvcc_key(b"shared", HlcTs::new(100, 0));
    assert_eq!(engine.get(dropped_key.as_slice()).await?, None);
    let kept_key = encode_mvcc_key(b"shared", HlcTs::new(400, 0));
    let kept_val = encode_mvcc_put_owned(400_u64.to_be_bytes().to_vec(), 0);
    assert_eq!(engine.get(kept_key.as_slice()).await?, Some(kept_val));
    Ok(())
  }))
}

#[test]
fn ul1_16_expired_proof_and_rotated_roster_stay_fail_closed() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (ks1, ks2) = (coverage_member(1), coverage_member(2));
    let clock = Rc::new(Cell::new(1_000_u64));
    let shard_id = ShardId(53);
    let (obj, mgr, epoch) = held_shard_manager(shard_id, &clock).await?;
    let version_li = seed_mvcc_versions(&mgr, shard_id).await?;
    mgr
      .set_coverage_roster(shard_id, epoch, coverage_roster(1, ks1, ks2))
      .await?;
    advance_clamped_floor(&mgr, shard_id, epoch, 1, [ks1, ks2], clock.get()).await?;
    assert!(authorized_gc_safe_point(&mgr, shard_id, epoch).is_some());
    clock.set(1_000 + SAFE_REPORT_TTL_MS);
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), None);
    let expired_now = clock.get();
    assert_fail_closed_round(&obj, &mgr, shard_id, epoch, expired_now, &version_li).await?;
    let clock = Rc::new(Cell::new(1_000_u64));
    let shard_id = ShardId(54);
    let (obj, mgr, epoch) = held_shard_manager(shard_id, &clock).await?;
    let version_li = seed_mvcc_versions(&mgr, shard_id).await?;
    mgr
      .set_coverage_roster(shard_id, epoch, coverage_roster(1, ks1, ks2))
      .await?;
    advance_clamped_floor(&mgr, shard_id, epoch, 1, [ks1, ks2], clock.get()).await?;
    assert!(authorized_gc_safe_point(&mgr, shard_id, epoch).is_some());
    mgr
      .set_coverage_roster(shard_id, epoch, coverage_roster(2, ks1, ks2))
      .await?;
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), None);
    assert_fail_closed_round(&obj, &mgr, shard_id, epoch, 1_000, &version_li).await?;
    Ok(())
  }))
}
