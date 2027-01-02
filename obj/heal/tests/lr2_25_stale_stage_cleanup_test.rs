//! Fault-injection regression tests for `LR2_25`: non-live aborts and unrecoverable resumes
//! purge all `sys/heal/stage/` chunks and state, and `sweep_stale_stage` bounds cursor scans.

mod common;

use core::error::Error;
use std::{cell::RefCell, collections::BTreeMap};

use anydb_obj_common::ExtentKeyCodec;
use anydb_obj_heal::{
  BitrotHealer, HealCfg, HealDeduplicator, HealErr, WindowHealCfg, WindowHealReq, sweep_stale_stage,
};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use common::SpyMemStore;
use ec_stripe::{EcCodec, EcProfile};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const STAGE_PREFIX: &str = "sys/heal/stage/";

async fn collect_stage_keys(drives: &[SpyMemStore]) -> TestResult<Vec<(usize, String)>> {
  let mut out = Vec::new();
  for (idx, drive) in drives.iter().enumerate() {
    let mut cursor = None;
    loop {
      let page = drive
        .list_page(&ListPageReq {
          prefix: STAGE_PREFIX.into(),
          start_after: cursor,
          limit: 256,
        })
        .await?;
      for item in page.item_li {
        out.push((idx, item.key.as_str().to_owned()));
      }
      if !page.truncated || page.next_cursor.is_none() {
        break;
      }
      cursor = page.next_cursor;
    }
  }
  Ok(out)
}

async fn setup_partial_staged_fixture(
  tag: &str,
  generation: u64,
) -> TestResult<(EcCodec, Vec<SpyMemStore>, Vec<ObjKey>, u64)> {
  let profile = EcProfile::new(4, 2, 1024)?;
  let codec = EcCodec::new(profile)?;
  let orig_len = 8 * 1024_usize;
  let payload: Vec<u8> = (0..orig_len)
    .map(|i| u8::try_from((i * 29 + 13) & 0xff).unwrap_or_default())
    .collect();
  let shards = codec.encode(&payload)?;
  let drives: Vec<SpyMemStore> = (0..6).map(|_| SpyMemStore::new()).collect();
  let keys: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("p101o/{tag}/{i}")))
    .collect::<Result<_, _>>()?;
  for i in 0..6 {
    drives[i]
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await?;
  }
  // Remove shard 2 so pass 1 stages 2 stripes (512B) plus resume state and pauses.
  drives[2].delete(&keys[2], DeleteCond::any()).await?;

  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 1024,
    max_inflight: 2,
    max_byte_per_pass: 512,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation,
    resume_shard_off: 0,
  };
  let stats = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await?;
  assert!(stats.paused_for_budget);
  let staged = collect_stage_keys(&drives).await?;
  assert!(
    staged.iter().any(|(_, k)| k.ends_with("/state")),
    "expected resume state after partial pass: {staged:?}"
  );
  assert!(
    staged.iter().any(|(_, k)| !k.ends_with("/state")),
    "expected staged chunks after partial pass: {staged:?}"
  );
  Ok((codec, drives, keys, orig_len as u64))
}

#[hio::test]
async fn non_live_abort_during_stream_rebuild_purges_staged_chunks_and_state() {
  let (codec, drives, keys, orig_len) = setup_partial_staged_fixture("lr2-25-stream", 101)
    .await
    .unwrap();
  let healer = BitrotHealer::new(codec, HealCfg::default()).with_live_check(|| async { Ok(false) });
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 1024,
    max_inflight: 2,
    max_byte_per_pass: 4096,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len,
    stored_crc32c: None,
    generation: 101,
    resume_shard_off: 0,
  };
  let err = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap_err();
  assert!(matches!(err, HealErr::Obj(_)), "unexpected err: {err:?}");
  assert!(matches!(
    drives[2].head(&keys[2]).await,
    Err(ObjErr::NotFound)
  ));
  assert!(
    collect_stage_keys(&drives).await.unwrap().is_empty(),
    "non-live stream abort must purge all staged chunks and state"
  );
}

#[hio::test]
async fn non_live_abort_during_partial_staging_purges_existing_and_new_stage() {
  let (codec, drives, keys, orig_len) = setup_partial_staged_fixture("lr2-25-partial", 102)
    .await
    .unwrap();
  let healer = BitrotHealer::new(codec, HealCfg::default()).with_live_check(|| async { Ok(false) });
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 1024,
    max_inflight: 2,
    max_byte_per_pass: 512,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len,
    stored_crc32c: None,
    generation: 102,
    resume_shard_off: 0,
  };
  let err = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap_err();
  assert!(matches!(err, HealErr::Obj(_)), "unexpected err: {err:?}");
  assert!(matches!(
    drives[2].head(&keys[2]).await,
    Err(ObjErr::NotFound)
  ));
  assert!(
    collect_stage_keys(&drives).await.unwrap().is_empty(),
    "non-live partial staging abort must purge existing and new stage entries"
  );
}

#[hio::test]
async fn unrecoverable_on_resume_purges_previously_staged_chunks_and_state() {
  let (codec, drives, keys, orig_len) = setup_partial_staged_fixture("lr2-25-unrec", 103)
    .await
    .unwrap();
  // Delete 2 more shards so only 3 of 6 remain (< data_cnt = 4).
  drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap();
  drives[1].delete(&keys[1], DeleteCond::any()).await.unwrap();

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 1024,
    max_inflight: 2,
    max_byte_per_pass: 4096,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len,
    stored_crc32c: None,
    generation: 103,
    resume_shard_off: 0,
  };
  let err = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap_err();
  assert!(
    matches!(err, HealErr::Unrecoverable),
    "expected Unrecoverable, got {err:?}"
  );
  assert!(
    collect_stage_keys(&drives).await.unwrap().is_empty(),
    "unrecoverable resume must purge previously staged chunks and state"
  );
}

#[hio::test]
async fn sweep_stale_stage_bounded_cursor_deletes_only_stale_and_preserves_live() {
  let drives: Vec<SpyMemStore> = (0..6).map(|_| SpyMemStore::new()).collect();
  let live_k0 = ObjKey::parse("p101o/live-a/0").unwrap();
  let stale_b_k0 = ObjKey::parse("p101o/stale-b/0").unwrap();
  let stale_c_k0 = ObjKey::parse("p101o/stale-c/0").unwrap();
  let live_owner = format!("{:032x}", ExtentKeyCodec::stage_owner_digest(&live_k0));
  let live_entries: Vec<(usize, ObjKey)> = vec![
    (
      0,
      ExtentKeyCodec::encode_stage_state_key(0x0a, &live_k0).unwrap(),
    ),
    (
      1,
      ExtentKeyCodec::encode_stage_part_key(0x0a, &live_k0, 2, 0).unwrap(),
    ),
    (
      3,
      ExtentKeyCodec::encode_stage_part_key(0x0a, &live_k0, 2, 0x100).unwrap(),
    ),
    (
      4,
      ExtentKeyCodec::encode_stage_state_key(0x0a, &live_k0).unwrap(),
    ),
  ];
  let stale_entries: Vec<(usize, ObjKey)> = vec![
    (
      0,
      ExtentKeyCodec::encode_stage_state_key(0x0b, &stale_b_k0).unwrap(),
    ),
    (
      1,
      ExtentKeyCodec::encode_stage_part_key(0x0b, &stale_b_k0, 1, 0).unwrap(),
    ),
    (
      2,
      ExtentKeyCodec::encode_stage_part_key(0x0b, &stale_b_k0, 1, 0x100).unwrap(),
    ),
    (
      5,
      ExtentKeyCodec::encode_stage_part_key(0x0c, &stale_c_k0, 0, 0).unwrap(),
    ),
    (
      0,
      ObjKey::parse("sys/heal/stage/bad_gen/obj/x/state").unwrap(),
    ),
    (
      2,
      ObjKey::parse("sys/heal/stage/000000000000000d/00000000000000000000000000000000/0000/nothex")
        .unwrap(),
    ),
    (
      4,
      ObjKey::parse("sys/heal/stage/000000000000000e/garbage").unwrap(),
    ),
  ];
  for (d, key) in live_entries.iter().chain(&stale_entries) {
    drives[*d]
      .put(key, b"stage", PutCond::overwrite())
      .await
      .unwrap();
  }

  // Verify bounded cursor pagination deletes every stale/malformed key and keeps every live key.
  let mut cursor = None;
  let mut total_deleted = 0_usize;
  let mut rounds = 0_usize;
  loop {
    let (deleted, next) = sweep_stale_stage(&drives, STAGE_PREFIX, cursor, 2, |gen_id, owner| {
      let live = gen_id == 0x0a && owner == live_owner;
      async move { Ok(live) }
    })
    .await
    .unwrap();
    total_deleted += deleted;
    rounds += 1;
    assert!(rounds <= 32, "sweep cursor did not terminate");
    match next {
      Some(c) => cursor = Some(c),
      None => break,
    }
  }
  assert_eq!(total_deleted, stale_entries.len());
  let remaining = collect_stage_keys(&drives).await.unwrap();
  let mut expected: Vec<(usize, String)> = live_entries
    .iter()
    .map(|(d, k)| (*d, k.as_str().to_owned()))
    .collect();
  expected.sort();
  let mut actual = remaining;
  actual.sort();
  assert_eq!(actual, expected);

  // Verify deduplicated liveness checks across multiple drives/chunks within a single call.
  for (d, key) in &stale_entries[..3] {
    drives[*d]
      .put(key, b"stage", PutCond::overwrite())
      .await
      .unwrap();
  }
  let checks: RefCell<BTreeMap<(u64, String), usize>> = RefCell::new(BTreeMap::new());
  let (deleted_dedup, next_dedup) =
    sweep_stale_stage(&drives, STAGE_PREFIX, None, 256, |gen_id, owner| {
      *checks
        .borrow_mut()
        .entry((gen_id, owner.to_owned()))
        .or_insert(0) += 1;
      let live = gen_id == 0x0a && owner == live_owner;
      async move { Ok(live) }
    })
    .await
    .unwrap();
  assert!(next_dedup.is_none());
  assert_eq!(deleted_dedup, 3);
  for ((gen_id, owner), cnt) in checks.into_inner() {
    assert_eq!(cnt, 1, "owner ({gen_id}, {owner}) checked {cnt} times");
  }
}
