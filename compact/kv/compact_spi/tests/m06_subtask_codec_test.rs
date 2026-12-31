use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  thread::yield_now,
};

use anydb_kv_compact_spi::{
  COMPACTIONS_MAGIC, COMPACTIONS_VER, CompactionRange, CompactionsRecord, CompactionsStore,
  JobTierSpec, PlanJobOpts, SubcompactionCheckpoint, SubcompactionPlanSpec, decode_record,
  encode_record,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactScheduler, CompactionJobState, CompactionManifestFence,
  PublishedManifestProof, SstId,
};
use anydb_spi_type::{Epoch, ShardId};
use crc32c_simd::Crc32cHasher;

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  loop {
    match pinned.as_mut().poll(&mut cx) {
      Poll::Ready(v) => return v,
      Poll::Pending => yield_now(),
    }
  }
}

#[test]
fn m06_acmp_v6_roundtrip_and_subtask_group_fencing() {
  block_on(Box::pin(async {
    let obj = MemObjStore::default();
    let store = CompactionsStore::new(obj, "m06-spi").with_manifest_fence(1, 50);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 50,
    };

    // Disjointness validation rejects overlapping or reversed ranges.
    let bad_specs = vec![
      SubcompactionPlanSpec {
        input_sst_li: vec![SstId(1)],
        target_level: 2,
        part_idx: 0,
        part_cnt: 2,
        key_range: CompactionRange {
          start_key: None,
          end_key: Some(b"m".to_vec()),
        },
        tier_spec: None,
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(1, SstId(1))],
      },
      SubcompactionPlanSpec {
        input_sst_li: vec![SstId(1)],
        target_level: 2,
        part_idx: 1,
        part_cnt: 2,
        key_range: CompactionRange {
          start_key: Some(b"a".to_vec()),
          end_key: None,
        },
        tier_spec: None,
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(1, SstId(1))],
      },
    ];
    assert!(matches!(
      store
        .plan_subcompaction_jobs(ShardId::new(1), bad_specs, fence, 100)
        .await,
      Err(CompactErr::InvalidInput(_))
    ));

    // Enqueue 2 disjoint subcompactions atomically with tier spec and output quota.
    let tier = Some(JobTierSpec::for_level(2));
    let good_specs = vec![
      SubcompactionPlanSpec {
        input_sst_li: vec![SstId(1), SstId(2)],
        target_level: 2,
        part_idx: 0,
        part_cnt: 2,
        key_range: CompactionRange {
          start_key: None,
          end_key: Some(b"k:0500".to_vec()),
        },
        tier_spec: tier,
        max_output_bytes: 4096,
        can_drop_tombstones: true,
        input_level_li: vec![(1, SstId(1)), (1, SstId(2))],
      },
      SubcompactionPlanSpec {
        input_sst_li: vec![SstId(2), SstId(3)],
        target_level: 2,
        part_idx: 1,
        part_cnt: 2,
        key_range: CompactionRange {
          start_key: Some(b"k:0500".to_vec()),
          end_key: None,
        },
        tier_spec: tier,
        max_output_bytes: 4096,
        can_drop_tombstones: false,
        input_level_li: vec![(1, SstId(2)), (1, SstId(3))],
      },
    ];
    let (group_id, jobs) = store
      .plan_subcompaction_jobs(ShardId::new(1), good_specs, fence, 100)
      .await
      .unwrap();
    assert_eq!(jobs.len(), 2);

    // ACMP codec roundtrip preserves extended subjob metadata.
    let rec: CompactionsRecord = store.load_record().await.unwrap();
    let raw = encode_record(&rec).unwrap();
    assert_eq!(&raw[..4], &COMPACTIONS_MAGIC);
    assert_eq!(u16::from_le_bytes([raw[4], raw[5]]), COMPACTIONS_VER);
    let decoded = decode_record(&raw).unwrap();
    assert_eq!(decoded, rec);
    assert_eq!(decoded.job_ext_li.len(), 2);
    assert_eq!(decoded.job_ext_li[0].group_id, Some(group_id));
    assert_eq!(decoded.job_ext_li[0].tier_spec, tier);

    // Claim both parts across different workers and checkpoint part 0.
    let c0 = store.claim_job("w-0", 110).await.unwrap().unwrap();
    let c1 = store.claim_job("w-1", 110).await.unwrap().unwrap();
    let ckpt = SubcompactionCheckpoint {
      resume_after_key: Some(b"k:0250".to_vec()),
      flushed_output_sst_li: vec![SstId(10)],
      processed_entry_cnt: 250,
      flushed_byte: 4200,
    };
    store
      .checkpoint_subcompaction(
        c0.id,
        "w-0",
        c0.epoch,
        CompactProgress {
          job_id: c0.id,
          processed_byte: 4200,
          total_byte: 8400,
          output_sst_li: vec![SstId(10)],
          updated_ms: 120,
        },
        ckpt.clone(),
      )
      .await
      .unwrap();

    // Refresh c1 heartbeat at 400 so only c0's lease (120) expires at 620.
    store
      .heartbeat_job(
        c1.id,
        "w-1",
        c1.epoch,
        CompactProgress {
          job_id: c1.id,
          processed_byte: 100,
          total_byte: 1000,
          output_sst_li: Vec::new(),
          updated_ms: 400,
        },
      )
      .await
      .unwrap();

    // Reclaim c0 after lease expiration preserves checkpoint and bumps epoch.
    let reclaimed = store.reclaim_stale_jobs(120 + 500, 500).await.unwrap();
    assert_eq!(reclaimed, vec![c0.id]);
    let stale_err = store
      .mark_compacted(c0.id, "w-0", c0.epoch, vec![SstId(10)], 700)
      .await
      .unwrap_err();
    assert!(matches!(stale_err, CompactErr::StaleEpoch { .. }));

    // Reclaim w-2 finishes c0 from checkpoint; w-1 finishes c1.
    let c0_resumed = store.claim_job("w-2", 710).await.unwrap().unwrap();
    assert_eq!(c0_resumed.id, c0.id);
    let ext0 = store.load_job_ext(c0.id).await.unwrap().unwrap();
    assert_eq!(ext0.checkpoint, Some(ckpt));

    let f0 = store
      .mark_compacted(
        c0_resumed.id,
        "w-2",
        c0_resumed.epoch,
        vec![SstId(10), SstId(11)],
        750,
      )
      .await
      .unwrap();
    store
      .mark_compacted(c1.id, "w-1", c1.epoch, vec![SstId(12)], 760)
      .await
      .unwrap();

    let proof = PublishedManifestProof {
      shard: ShardId::new(1),
      job_id: f0.id,
      job_epoch: f0.epoch,
      base_manifest_ver: 1,
      published_manifest_ver: 2,
      output_sst_li: vec![SstId(10), SstId(11), SstId(12)],
    };
    let committed = store
      .commit_subcompaction_group(group_id, proof.clone(), 800)
      .await
      .unwrap();
    assert_eq!(committed.len(), 2);
    assert!(
      committed
        .iter()
        .all(|j| j.state == CompactionJobState::Committed)
    );

    // Idempotent replay succeeds.
    let replayed = store
      .commit_subcompaction_group(group_id, proof, 810)
      .await
      .unwrap();
    assert_eq!(replayed, committed);

    // Single job with meta preserves tier spec.
    let single = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: vec![SstId(20)],
        target_level: 3,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 2,
          min_l0_ulid_ms: 50,
        },
        tier_spec: Some(JobTierSpec::disabled(64 * 1024)),
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(2, SstId(20))],
        now_ms: 820,
      })
      .await
      .unwrap();
    let single_ext = store.load_job_ext(single.id).await.unwrap().unwrap();
    assert_eq!(single_ext.tier_spec, Some(JobTierSpec::disabled(64 * 1024)));
  }));
}

#[test]
fn sf14_acmp_crc_covers_prefix_bytes_0_to_8_and_rejects_v5() {
  let rec = CompactionsRecord::default();
  let encoded = encode_record(&rec).unwrap();
  assert_eq!(decode_record(&encoded).unwrap(), rec);

  // Flip bit inside raw[6..14] (compactor_epoch in 34B header) without updating CRC: MUST return CorruptFormat.
  let mut bitflip_hdr = encoded.clone();
  bitflip_hdr[6] ^= 0x01;
  assert!(matches!(
    decode_record(&bitflip_hdr),
    Err(CompactErr::CorruptFormat)
  ));

  // Rewrite ver = 5 (legacy removed format) and recompute CRC over raw[0..30] + body:
  // decode_record MUST reject v5 cleanly.
  let mut v5 = encoded;
  v5[4..6].copy_from_slice(&5_u16.to_le_bytes());
  let mut hasher = Crc32cHasher::new();
  hasher.update(&v5[..30]);
  hasher.update(&v5[34..]);
  let sum = hasher.finalize();
  v5[30..34].copy_from_slice(&sum.to_le_bytes());
  assert!(matches!(decode_record(&v5), Err(CompactErr::CorruptFormat)));
}

#[test]
fn rl7_05_rejects_stale_base_subcompaction_group_after_sibling_group_commit() {
  block_on(Box::pin(async {
    let store =
      CompactionsStore::new(MemObjStore::default(), "rl7-05-grp").with_manifest_fence(10, 50);
    let fence10 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 10,
      min_l0_ulid_ms: 50,
    };

    let make_specs = |sst_base: u64| {
      vec![
        SubcompactionPlanSpec {
          input_sst_li: vec![SstId(sst_base)],
          target_level: 2,
          part_idx: 0,
          part_cnt: 2,
          key_range: CompactionRange {
            start_key: None,
            end_key: Some(b"m".to_vec()),
          },
          tier_spec: None,
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: vec![(1, SstId(sst_base))],
        },
        SubcompactionPlanSpec {
          input_sst_li: vec![SstId(sst_base + 1)],
          target_level: 2,
          part_idx: 1,
          part_cnt: 2,
          key_range: CompactionRange {
            start_key: Some(b"m".to_vec()),
            end_key: None,
          },
          tier_spec: None,
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: vec![(1, SstId(sst_base + 1))],
        },
      ]
    };

    let (g1_id, g1_jobs) = store
      .plan_subcompaction_jobs(ShardId::new(1), make_specs(1), fence10, 100)
      .await
      .unwrap();
    let (g2_id, g2_jobs) = store
      .plan_subcompaction_jobs(ShardId::new(1), make_specs(10), fence10, 110)
      .await
      .unwrap();

    let mut g1_claimed = Vec::with_capacity(g1_jobs.len());
    for (idx, j) in g1_jobs.iter().enumerate() {
      let claimed = store
        .claim_job("w-grp", 120 + idx as u64)
        .await
        .unwrap()
        .unwrap();
      assert_eq!(claimed.id, j.id);
      let out_id = SstId(100 + j.id.get());
      store
        .mark_compacted(
          claimed.id,
          "w-grp",
          claimed.epoch,
          vec![out_id],
          150 + idx as u64,
        )
        .await
        .unwrap();
      g1_claimed.push(claimed);
    }
    let mut g2_claimed = Vec::with_capacity(g2_jobs.len());
    for (idx, j) in g2_jobs.iter().enumerate() {
      let claimed = store
        .claim_job("w-grp", 130 + idx as u64)
        .await
        .unwrap()
        .unwrap();
      assert_eq!(claimed.id, j.id);
      let out_id = SstId(100 + j.id.get());
      store
        .mark_compacted(
          claimed.id,
          "w-grp",
          claimed.epoch,
          vec![out_id],
          160 + idx as u64,
        )
        .await
        .unwrap();
      g2_claimed.push(claimed);
    }

    let g1_outs: Vec<SstId> = g1_jobs.iter().map(|j| SstId(100 + j.id.get())).collect();
    store
      .commit_subcompaction_group(
        g1_id,
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: g1_claimed[0].id,
          job_epoch: g1_claimed[0].epoch,
          base_manifest_ver: 10,
          published_manifest_ver: 12,
          output_sst_li: g1_outs,
        },
        200,
      )
      .await
      .unwrap();

    let g2_outs: Vec<SstId> = g2_jobs.iter().map(|j| SstId(100 + j.id.get())).collect();
    // Same base_manifest_ver=10 reusing published_manifest_ver=12 MUST be rejected.
    assert!(matches!(
      store
        .commit_subcompaction_group(
          g2_id,
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: g2_claimed[0].id,
            job_epoch: g2_claimed[0].epoch,
            base_manifest_ver: 10,
            published_manifest_ver: 12,
            output_sst_li: g2_outs.clone(),
          },
          210,
        )
        .await,
      Err(CompactErr::ManifestVersionMismatch { .. })
    ));
    // Even publishing an unissued catch-up version=11 from the already-claimed base=10 MUST fail.
    assert!(matches!(
      store
        .commit_subcompaction_group(
          g2_id,
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: g2_claimed[0].id,
            job_epoch: g2_claimed[0].epoch,
            base_manifest_ver: 10,
            published_manifest_ver: 11,
            output_sst_li: g2_outs,
          },
          220,
        )
        .await,
      Err(CompactErr::ManifestVersionMismatch { .. })
    ));
  }));
}

#[test]
fn rl7_05_rejects_cross_conflict_between_single_job_and_subcompaction_group() {
  block_on(Box::pin(async {
    let store =
      CompactionsStore::new(MemObjStore::default(), "rl7-05-cross").with_manifest_fence(10, 50);
    let fence10 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 10,
      min_l0_ulid_ms: 50,
    };

    // Case A: single job commits 10 -> 12 first; stale-base subcompaction group must be rejected.
    let single_j1 = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 2, fence10, 100)
      .await
      .unwrap();
    let (g1_id, g1_jobs) = store
      .plan_subcompaction_jobs(
        ShardId::new(1),
        vec![SubcompactionPlanSpec {
          input_sst_li: vec![SstId(2)],
          target_level: 2,
          part_idx: 0,
          part_cnt: 1,
          key_range: CompactionRange::full(),
          tier_spec: None,
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: vec![(1, SstId(2))],
        }],
        fence10,
        110,
      )
      .await
      .unwrap();
    let c1 = store.claim_job("w-cross", 120).await.unwrap().unwrap();
    assert_eq!(c1.id, single_j1.id);
    store
      .mark_compacted(c1.id, "w-cross", c1.epoch, vec![SstId(101)], 130)
      .await
      .unwrap();
    let cg1 = store.claim_job("w-cross", 140).await.unwrap().unwrap();
    assert_eq!(cg1.id, g1_jobs[0].id);
    store
      .mark_compacted(cg1.id, "w-cross", cg1.epoch, vec![SstId(102)], 150)
      .await
      .unwrap();

    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: c1.id,
          job_epoch: c1.epoch,
          base_manifest_ver: 10,
          published_manifest_ver: 12,
          output_sst_li: vec![SstId(101)],
        },
        160,
      )
      .await
      .unwrap();

    assert!(matches!(
      store
        .commit_subcompaction_group(
          g1_id,
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: cg1.id,
            job_epoch: cg1.epoch,
            base_manifest_ver: 10,
            published_manifest_ver: 11,
            output_sst_li: vec![SstId(102)],
          },
          170,
        )
        .await,
      Err(CompactErr::ManifestVersionMismatch { .. })
    ));

    // Case B: subcompaction group commits 20 -> 22 first; stale-base single job must be rejected.
    let fence20 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 20,
      min_l0_ulid_ms: 60,
    };
    let (g2_id, g2_jobs) = store
      .plan_subcompaction_jobs(
        ShardId::new(1),
        vec![SubcompactionPlanSpec {
          input_sst_li: vec![SstId(3)],
          target_level: 2,
          part_idx: 0,
          part_cnt: 1,
          key_range: CompactionRange::full(),
          tier_spec: None,
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: vec![(1, SstId(3))],
        }],
        fence20,
        200,
      )
      .await
      .unwrap();
    let single_j2 = store
      .plan_jobs(ShardId::new(1), vec![SstId(4)], 2, fence20, 210)
      .await
      .unwrap();

    let cg2 = store.claim_job("w-cross", 220).await.unwrap().unwrap();
    assert_eq!(cg2.id, g2_jobs[0].id);
    store
      .mark_compacted(cg2.id, "w-cross", cg2.epoch, vec![SstId(201)], 230)
      .await
      .unwrap();
    let c2 = store.claim_job("w-cross", 240).await.unwrap().unwrap();
    assert_eq!(c2.id, single_j2.id);
    store
      .mark_compacted(c2.id, "w-cross", c2.epoch, vec![SstId(202)], 250)
      .await
      .unwrap();

    store
      .commit_subcompaction_group(
        g2_id,
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: cg2.id,
          job_epoch: cg2.epoch,
          base_manifest_ver: 20,
          published_manifest_ver: 22,
          output_sst_li: vec![SstId(201)],
        },
        260,
      )
      .await
      .unwrap();

    assert!(matches!(
      store
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: c2.id,
            job_epoch: c2.epoch,
            base_manifest_ver: 20,
            published_manifest_ver: 21,
            output_sst_li: vec![SstId(202)],
          },
          270,
        )
        .await,
      Err(CompactErr::ManifestVersionMismatch { .. })
    ));
  }));
}
