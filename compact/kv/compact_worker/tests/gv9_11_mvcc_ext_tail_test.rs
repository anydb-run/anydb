//! Regression tests for GV9_11: MVCC extended tail tags 0x04/0x05 and non-zero source validation.

#[path = "support/sst_decode.rs"]
mod sst_decode;

use core::error::Error;

use anydb_kv_compact_spi::{CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactStreamCfg, SpaceEntryKind, SpaceKey, SpaceKeyClassifier, decode_bottommost_usage_report,
  sst_obj_key, stream_compact_with_tier_and_usage,
};
use anydb_kv_format::{
  EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, MVCC_VAL_INCOMPAT_TXN_SOURCE, MVCC_VAL_TAG_DELETE,
  MVCC_VAL_TAG_DELETE_EXT, MVCC_VAL_TAG_DELETE_SOURCED, MVCC_VAL_TAG_PUT_EXT,
  MVCC_VAL_TAG_PUT_SOURCED, SstBuilder, decode_mvcc_val_with_source, is_mvcc_delete_val_canonical,
  parse_mvcc_live_val_canonical,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactionManifestFence, SstId};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::{Epoch, JobId, TSO_LOGICAL_BIT, tso_to_hlc_u64};
use hio::Runtime;
use sst_decode::decode_sst;

type TestResult = Result<(), Box<dyn Error>>;

fn push_var_u64(out: &mut Vec<u8>, mut v: u64) -> u8 {
  let mut cnt = 0_u8;
  loop {
    let b = (v & 0x7F).to_le_bytes()[0];
    v >>= 7;
    if v == 0 {
      out.push(b);
      return cnt + 1;
    }
    out.push(b | 0x80);
    cnt += 1;
  }
}

fn encode_ext_mvcc_val(payload: Option<&[u8]>, txn_source: u64) -> Vec<u8> {
  let mut out = payload.map_or_else(Vec::new, <[u8]>::to_vec);
  let mut ext_len = push_var_u64(&mut out, MVCC_VAL_INCOMPAT_TXN_SOURCE);
  ext_len += push_var_u64(&mut out, 0);
  ext_len += push_var_u64(&mut out, txn_source);
  out.push(ext_len);
  out.push(if payload.is_some() {
    MVCC_VAL_TAG_PUT_EXT
  } else {
    MVCC_VAL_TAG_DELETE_EXT
  });
  out
}

fn encode_mvcc_key(user_key: &[u8], ms: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  let hlc = tso_to_hlc_u64(ms << TSO_LOGICAL_BIT);
  out.extend_from_slice(&(!hlc.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!hlc.logical).to_be_bytes());
  out.push(0x01);
  out
}

struct ConstClassifier;

impl SpaceKeyClassifier for ConstClassifier {
  fn classify(&self, user_key: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    if user_key.is_empty() {
      return None;
    }
    Some((
      SpaceKey {
        space_kind: 1,
        org_id: 7,
        space_id: 99,
      },
      SpaceEntryKind::Data,
    ))
  }
}

#[test]
fn gv9_11_canonical_mvcc_tail_rejects_zero_source_and_decodes_ext_tags() {
  // 0x02/0x03 with src == 0 must be rejected.
  assert_eq!(
    decode_mvcc_val_with_source(&[0, MVCC_VAL_TAG_DELETE_SOURCED]),
    None
  );
  assert_eq!(
    decode_mvcc_val_with_source(&[b'x', 0, MVCC_VAL_TAG_PUT_SOURCED]),
    None
  );
  assert_eq!(
    is_mvcc_delete_val_canonical(&[0, MVCC_VAL_TAG_DELETE_SOURCED]),
    None
  );
  assert_eq!(
    parse_mvcc_live_val_canonical(&[b'x', 0, MVCC_VAL_TAG_PUT_SOURCED]),
    None
  );

  // Valid 0x04 and 0x05 with txn_source >= 256 must decode cleanly.
  let del_ext = encode_ext_mvcc_val(None, 256);
  assert_eq!(decode_mvcc_val_with_source(&del_ext), Some((None, 256)));
  assert_eq!(is_mvcc_delete_val_canonical(&del_ext), Some(true));
  assert_eq!(parse_mvcc_live_val_canonical(&del_ext), None);

  let put_ext = encode_ext_mvcc_val(Some(b"hello_ext"), 65_537);
  assert_eq!(
    decode_mvcc_val_with_source(&put_ext),
    Some((Some(b"hello_ext".as_slice()), 65_537))
  );
  assert_eq!(is_mvcc_delete_val_canonical(&put_ext), Some(false));
  assert_eq!(
    parse_mvcc_live_val_canonical(&put_ext),
    Some(b"hello_ext".as_slice())
  );

  // 0x04/0x05 with src < 256 (non-canonical) or src == 0 must be rejected.
  let bad_small_src = encode_ext_mvcc_val(Some(b"abc"), 255);
  assert_eq!(decode_mvcc_val_with_source(&bad_small_src), None);
  let bad_zero_src = encode_ext_mvcc_val(None, 0);
  assert_eq!(decode_mvcc_val_with_source(&bad_zero_src), None);
}

#[test]
fn gv9_11_compaction_gc_and_usage_meter_handle_ext_tags_0x04_and_0x05() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let scope = "gv9-11-ext";
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 10);

    // k_del: ext tombstone (0x04) at ts=400, older live ext put (0x05) at ts=200.
    // k_live: ext put (0x05) at ts=500, older ext put (0x05) at ts=300.
    // Safe point = 450:
    // - k_del@400 (<= 450, 0x04) and k_del@200 (older version) must both be GC'd.
    // - k_live@500 (> 450) survives and must be metered as 1 live entry ("live_hi").
    // - k_live@300 (<= 450, floor anchor) survives because no version at 450..=500 folded it yet;
    //   wait: k_live@500 is > 450, k_live@300 is < 450 -> floor anchor! Both stay, and LiveUsageObserver
    //   counts the newest k_live ("live_hi") once.
    // Add k_fold@400 (0x05) + k_fold@200 (0x05): k_fold@400 is floor anchor, k_fold@200 must be dropped!
    let k_del_new = encode_mvcc_key(b"a_del", 400);
    let k_del_old = encode_mvcc_key(b"a_del", 200);
    let k_fold_new = encode_mvcc_key(b"b_fold", 400);
    let k_fold_old = encode_mvcc_key(b"b_fold", 200);
    let k_live_new = encode_mvcc_key(b"c_live", 500);

    let v_del_ext = encode_ext_mvcc_val(None, 300);
    let v_put_old = encode_ext_mvcc_val(Some(b"old_val"), 301);
    let v_fold_new = encode_ext_mvcc_val(Some(b"fold_val"), 512);
    let v_live_new = encode_ext_mvcc_val(Some(b"live_hi"), 999);

    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
      .with_level(1)?
      .with_key_domain(FilterKeyDomain::UserKeyPrefix);
    builder.push(&k_del_new, EntryKind::Put, &v_del_ext)?;
    builder.push(&k_del_old, EntryKind::Put, &v_put_old)?;
    builder.push(&k_fold_new, EntryKind::Put, &v_fold_new)?;
    builder.push(&k_fold_old, EntryKind::Put, &v_put_old)?;
    builder.push(&k_live_new, EntryKind::Put, &v_live_new)?;
    let built = builder.finish()?;

    obj
      .put(
        &sst_obj_key(scope, SstId(1))?,
        &built.bytes,
        PutCond::if_absent(),
      )
      .await?;

    let non_bm_opts = PlanJobOpts::default()
      .with_input_level_li(vec![(1, SstId(1))])
      .with_can_drop_tombstones(false);
    let non_bm = stream_compact_with_tier_and_usage(
      &store,
      JobId::new(1).ok_or("job id")?,
      Epoch(1),
      vec![SstId(1)],
      2,
      &[SstId(10)],
      CompactStreamCfg {
        worker_id: "w-gv9-11",
        bottommost_level: 3,
        tier_cfg: None,
        key_range: None,
      },
      &non_bm_opts,
      None,
    )
    .await?;
    assert_eq!(
      non_bm.report.mvcc_tombstone_cnt, 1,
      "0x04 extended tombstone must be counted in mvcc_tombstone_cnt"
    );

    let bm_opts = PlanJobOpts::default()
      .with_input_level_li(vec![(1, SstId(1))])
      .with_can_drop_tombstones(true)
      .with_gc_safe_point_ts(450);
    let bm = stream_compact_with_tier_and_usage(
      &store,
      JobId::new(2).ok_or("job id")?,
      Epoch(1),
      vec![SstId(1)],
      3,
      &[SstId(20)],
      CompactStreamCfg {
        worker_id: "w-gv9-11",
        bottommost_level: 3,
        tier_cfg: None,
        key_range: None,
      },
      &bm_opts,
      Some(&ConstClassifier),
    )
    .await?;

    let out_raw = obj.get(&sst_obj_key(scope, SstId(20))?).await?;
    let out_entries = decode_sst(&out_raw.data)?;
    assert_eq!(
      out_entries.len(),
      2,
      "0x04 tombstone + older a_del version + folded b_fold@200 must be GC'd, leaving b_fold@400 and c_live@500"
    );
    assert_eq!(out_entries[0].key, k_fold_new);
    assert_eq!(out_entries[1].key, k_live_new);

    let report_key = bm.usage_report_key.ok_or("expected .ausg report key")?;
    let report_raw = obj.get(&report_key).await?;
    let (_, deltas) = decode_bottommost_usage_report(&report_raw.data)?;
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].obj_cnt, 2);
    // Only logical user keys + logical payload bytes are metered (b_fold + "fold_val", c_live + "live_hi").
    let expected_bytes =
      i64::try_from(b"b_fold".len() + b"fold_val".len() + b"c_live".len() + b"live_hi".len())?;
    assert_eq!(deltas[0].data_byte, expected_bytes);

    // Ensure MVCC_VAL_TAG_DELETE constant is reachable for sanity.
    assert_eq!(is_mvcc_delete_val_canonical(&[MVCC_VAL_TAG_DELETE]), Some(true));
    Ok(())
  }))
}
