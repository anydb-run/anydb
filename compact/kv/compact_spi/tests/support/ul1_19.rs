//! Migration and competing writer checks for the last unbound MVCC job format.

use core::error::Error;

use anydb_kv_compact_spi::{
  COMPACTIONS_VER, CompactionRange, CompactionsStore, HEADER_LEN, JobTierSpec,
  SubcompactionPlanSpec, decode_record, encode_record,
};
use anydb_kv_format::FilterKeyDomain;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactScheduler, CompactionJobState, SstId};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use crc32c_simd::Crc32cHasher;

use super::block_on;

type TestResult = Result<(), Box<dyn Error>>;

const _: () = assert!(COMPACTIONS_VER == 8);

// This fixture has no extended metadata. Its payload layout is unchanged since v7.
fn legacy_frame(raw: &[u8]) -> Vec<u8> {
  let mut bytes = raw.to_vec();
  bytes[4..6].copy_from_slice(&7_u16.to_le_bytes());
  let mut crc = Crc32cHasher::new();
  crc.update(&bytes[..HEADER_LEN - 4]);
  crc.update(&bytes[HEADER_LEN..]);
  bytes[HEADER_LEN - 4..HEADER_LEN].copy_from_slice(&crc.finalize().to_le_bytes());
  bytes
}

#[test]
fn v7_frames_are_rejected_without_mutating_the_store() -> TestResult {
  block_on(Box::pin(async {
    for state in [
      CompactionJobState::Submitted,
      CompactionJobState::Running,
      CompactionJobState::Compacted,
    ] {
      let obj = MemObjStore::new();
      let key = ObjKey::parse("compactions/test/head.acmp")?;
      let mut store = CompactionsStore::new(obj.clone(), "test");
      let fence = store.load_latest().await?.manifest_fence;
      store
        .plan_jobs(ShardId(1), vec![SstId(3)], 2, fence, 1)
        .await?;
      let mut rec = store.load_record().await?;
      rec.state.job_li[0].state = state;
      if state != CompactionJobState::Submitted {
        rec.state.job_li[0].worker_id = Some("v7-owner".into());
      }
      if state == CompactionJobState::Compacted {
        rec.state.job_li[0].output_sst_li.push(SstId(4));
      }
      let raw = legacy_frame(&encode_record(&rec)?);
      let before = obj.put(&key, &raw, PutCond::overwrite()).await?;
      assert!(matches!(
        store.load_latest().await,
        Err(CompactErr::CorruptFormat)
      ));
      assert!(matches!(
        store.load_state().await,
        Err(CompactErr::CorruptFormat)
      ));
      assert!(matches!(
        store.reclaim_and_claim_job("v8", 10_000, 1).await,
        Err(CompactErr::CorruptFormat)
      ));
      assert!(matches!(
        store.advance_epoch(Epoch(2)).await,
        Err(CompactErr::CorruptFormat)
      ));
      assert!(matches!(
        store
          .plan_jobs(ShardId(1), vec![SstId(8)], 2, fence, 2)
          .await,
        Err(CompactErr::CorruptFormat)
      ));
      let after = obj.get(&key).await?;
      assert_eq!(after.meta.version, before.version);
      assert_eq!(after.data, raw);
    }
    Ok(())
  }))
}

#[test]
fn v7_frames_are_rejected_and_never_rewritten() -> TestResult {
  block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let key = ObjKey::parse("compactions/test/head.acmp")?;
    let store = CompactionsStore::new(obj.clone(), "test");
    let mut rec = store.load_record().await?;
    rec.state.version = 9;
    rec.state.next_job_id = 42;
    rec.protected_sst_li.push(SstId(2));
    let old = legacy_frame(&encode_record(&rec)?);
    let before = obj.put(&key, &old, PutCond::if_absent()).await?;
    assert!(matches!(
      decode_record(&old),
      Err(CompactErr::CorruptFormat)
    ));
    assert!(matches!(
      store.load_record().await,
      Err(CompactErr::CorruptFormat)
    ));
    let after = obj.get(&key).await?;
    assert_eq!(after.meta.version, before.version);
    assert_eq!(after.data, old);
    Ok(())
  }))
}

#[test]
fn siblings_only_receive_their_own_approved_bound_across_reclaim() -> TestResult {
  block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj.clone(), "siblings");
    assert_eq!(
      store.mvcc_safe_point_key()?.as_str(),
      "compactions/siblings/mvcc_safe_point"
    );
    let old_key = ObjKey::parse("compactions/siblings/mvcc_safe_point.v8")?;
    obj
      .put(&old_key, &900_u64.to_be_bytes(), PutCond::if_absent())
      .await?;
    store.publish_mvcc_safe_point(500).await?;
    let fence = store.load_latest().await?.manifest_fence;
    let edge = [b"a".as_slice(), &[0; 13]].concat();
    let specs = (0..2)
      .map(|idx| SubcompactionPlanSpec {
        input_sst_li: vec![SstId(7)],
        target_level: 2,
        part_idx: idx,
        part_cnt: 2,
        key_range: CompactionRange {
          start_key: (idx == 1).then(|| edge.clone()),
          end_key: (idx == 0).then(|| edge.clone()),
        },
        tier_spec: Some(JobTierSpec::for_level(2).with_key_domain(FilterKeyDomain::UserKeyPrefix)),
        max_output_bytes: 0,
        can_drop_tombstones: idx == 0,
        input_level_li: vec![(1, SstId(7))],
      })
      .collect();
    let (_, jobs) = store
      .plan_subcompactions_at_safe_point(ShardId(1), specs, fence, 10, Some(100))
      .await?;
    assert_eq!(jobs.len(), 2);
    let head = store.load_record().await?;
    assert_eq!(head.job_ext_li.len(), 2);
    assert_eq!(head.job_ext_li[0].mvcc_safe_point(Epoch(1)), Some(100));
    assert_eq!(head.job_ext_li[1].mvcc_gc, None);
    assert_eq!(store.load_mvcc_safe_point().await?, Some(500));
    assert_eq!(obj.get(&old_key).await?.data, 900_u64.to_be_bytes());
    let first = store
      .claim_job_with_ext("first", 11)
      .await?
      .ok_or("missing first job")?;
    let resumed = store
      .reclaim_and_claim_job("second", 30, 5)
      .await?
      .ok_or("missing reclaimed job")?;
    assert_eq!(resumed.job.id, first.job.id);
    assert!(resumed.job.epoch > first.job.epoch);
    let ext = resumed.ext.ok_or("missing reclaimed metadata")?;
    assert_eq!(ext.mvcc_safe_point(store.epoch()), Some(100));
    assert_eq!(ext.mvcc_safe_point(Epoch(2)), None);
    Ok(())
  }))
}
