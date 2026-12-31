//! Regressions for ZQ1_05: page-bounded WAL GC candidate residency, cursor-safe
//! prefix deletion, boundary segment preservation, and failure/reopen consistency.

#[path = "support/gc_meta.rs"]
mod gc_meta;

use core::{error::Error, slice::from_ref};
use std::{
  cell::{Cell, RefCell},
  collections::BTreeSet,
  rc::Rc,
};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::ManifestGcTracker;
use anydb_kv_format::{
  Manifest, WalOp, decode_wal_stream, encode_manifest, encode_wal_frame_ref_into, parse_wal_seq,
  shard_manifest_key, wal_key, wal_prefix,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactScheduler, GcWatermark};
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use gc_meta::{ensure_scope_probe, sweep_meta_round};
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const WAL_PAGE_LIMIT: usize = 64;
const WAL_DELETE_CONCURRENCY: usize = 16;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum SecondPageFault {
  #[default]
  None,
  Cancel,
  TruncatedNoCursor,
  NonAdvancingCursor,
}

#[derive(Clone, Default)]
struct WalSpyObj {
  inner: MemObjStore,
  wal_list_calls: Rc<Cell<usize>>,
  wal_get_calls: Rc<Cell<usize>>,
  wal_delete_calls: Rc<Cell<usize>>,
  deletes_at_list_call: Rc<RefCell<Vec<usize>>>,
  second_page_fault: Rc<Cell<SecondPageFault>>,
  fail_delete_key: Rc<RefCell<Option<Box<str>>>>,
}

impl WalSpyObj {
  fn reset_counters(&self) {
    self.wal_list_calls.set(0);
    self.wal_get_calls.set(0);
    self.wal_delete_calls.set(0);
    self.deletes_at_list_call.borrow_mut().clear();
  }
}

impl ObjStore for WalSpyObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().contains("/wal/") {
      self
        .wal_get_calls
        .set(self.wal_get_calls.get().saturating_add(1));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let should_fail = self
      .fail_delete_key
      .borrow()
      .as_deref()
      .is_some_and(|target| key.as_str() == target);
    if should_fail {
      return Err(ObjErr::Backend("injected delete failure".into()));
    }
    let deleted = self.inner.delete(key, cond).await?;
    if deleted && key.as_str().contains("/wal/") {
      self
        .wal_delete_calls
        .set(self.wal_delete_calls.get().saturating_add(1));
    }
    Ok(deleted)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if req.prefix.ends_with("/wal/") {
      let call_idx = self.wal_list_calls.get().saturating_add(1);
      self.wal_list_calls.set(call_idx);
      self
        .deletes_at_list_call
        .borrow_mut()
        .push(self.wal_delete_calls.get());

      if call_idx == 2 {
        match self.second_page_fault.get() {
          SecondPageFault::None => {}
          SecondPageFault::Cancel => return Err(ObjErr::Cancelled),
          SecondPageFault::TruncatedNoCursor => {
            return Ok(ListPage {
              item_li: Vec::new(),
              next_cursor: None,
              truncated: true,
            });
          }
          SecondPageFault::NonAdvancingCursor => {
            let mut page = self.inner.list_page(req).await?;
            if let Some(cursor) = &req.start_after {
              let repeated = ObjKey::parse(cursor.as_str())?;
              page.item_li.insert(0, self.inner.head(&repeated).await?);
              page.next_cursor = page.item_li.last().map(|m| ListCursor::new(m.key.as_str()));
            }
            return Ok(page);
          }
        }
      }
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn seed_manifest<O: ObjStore + Clone>(
  obj: &O,
  shard_id: u64,
  wal_flushed_seq: u64,
  low_watermark_seq: u64,
) -> TestResult {
  let manifest = Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 1,
    next_sst_id: 1,
    wal_flushed_seq,
    low_watermark_seq,
    sst_li: Vec::new(),
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  obj
    .put(
      &ObjKey::parse(&shard_manifest_key(shard_id))?,
      &encode_manifest(&manifest)?,
      PutCond::overwrite(),
    )
    .await?;
  ensure_scope_probe(obj, &format!("shard/{shard_id}")).await;
  Ok(())
}

async fn sweep_wal_all<O: ObjStore + Clone>(obj: &O, scope: &str) -> Result<(), CompactErr> {
  let mut tracker = ManifestGcTracker::default();
  let failures = sweep_meta_round(obj, 10_000, 0, &mut tracker).await?;
  if let Some((_, err)) = failures.into_iter().find(|(s, _)| s.as_ref() == scope) {
    return Err(err);
  }
  Ok(())
}

async fn seed_wal_segment<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  first_seq: u64,
  last_seq: u64,
) -> TestResult {
  let op = WalOp::put(b"k".to_vec(), b"v".to_vec());
  let mut raw = Vec::new();
  for seq in first_seq..=last_seq {
    encode_wal_frame_ref_into(seq, from_ref(&op), &mut raw)?;
  }
  obj
    .put(
      &ObjKey::parse(&wal_key(shard_id, first_seq))?,
      &raw,
      PutCond::if_absent(),
    )
    .await?;
  Ok(())
}

async fn list_all_wal_first_seqs<O: ObjStore>(obj: &O, shard_id: u64) -> TestResult<Vec<u64>> {
  let prefix = wal_prefix(shard_id);
  let mut req = ListPageReq::prefix(&prefix, WAL_PAGE_LIMIT);
  let mut seq_li = Vec::new();
  loop {
    let page = obj.list_page(&req).await?;
    for meta in page.item_li {
      seq_li.push(parse_wal_seq(&prefix, meta.key.as_str())?);
    }
    match page.next_cursor {
      Some(next) if page.truncated => req.start_after = Some(next),
      _ => break,
    }
  }
  Ok(seq_li)
}

async fn verify_replayable_tail<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  min_required_seq: u64,
  expected_end_seq: u64,
) -> TestResult {
  let seq_li = list_all_wal_first_seqs(obj, shard_id).await?;
  let mut cursor = min_required_seq;
  for first_seq in seq_li {
    let raw = obj
      .get(&ObjKey::parse(&wal_key(shard_id, first_seq))?)
      .await?;
    let recovered = decode_wal_stream(&raw.data)?;
    assert!(!recovered.truncated_tail);
    assert!(!recovered.record_li.is_empty());
    for rec in recovered.record_li {
      if rec.seq >= cursor {
        assert_eq!(rec.seq, cursor);
        cursor = cursor.saturating_add(1);
      }
    }
  }
  assert_eq!(cursor, expected_end_seq.saturating_add(1));
  Ok(())
}

#[test]
fn zq1_05_multipage_backlog_63_64_65_205_and_boundary_preservation() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    for (idx, seg_cnt) in [63_u64, 64, 65, 205].into_iter().enumerate() {
      let shard_id = 100_u64 + idx as u64;
      let scope = format!("shard/{shard_id}");
      let obj = WalSpyObj::default();
      let wm = seg_cnt + 2;
      seed_manifest(&obj, shard_id, wm - 1, wm).await?;

      for seq in 1..=seg_cnt {
        seed_wal_segment(&obj, shard_id, seq, seq).await?;
      }
      // Boundary segment starts below watermark and crosses it, followed by an above-wm segment.
      let crossing_first = seg_cnt + 1;
      let crossing_last = seg_cnt + 3;
      seed_wal_segment(&obj, shard_id, crossing_first, crossing_last).await?;
      seed_wal_segment(&obj, shard_id, crossing_last + 1, crossing_last + 1).await?;

      obj.reset_counters();
      sweep_wal_all(&obj, &scope).await?;
      assert_eq!(
        obj.wal_delete_calls.get(),
        seg_cnt as usize,
        "seg_cnt={seg_cnt}"
      );
      // Only the single boundary segment requires decoding; all preceding ones use 0-GET.
      assert_eq!(obj.wal_get_calls.get(), 1, "seg_cnt={seg_cnt}");
      assert_eq!(
        list_all_wal_first_seqs(&obj, shard_id).await?,
        vec![crossing_first, crossing_last + 1],
        "seg_cnt={seg_cnt}"
      );
      verify_replayable_tail(&obj, shard_id, wm, crossing_last + 1).await?;

      // Repeating sweep must be a no-op with zero extra deletes.
      obj.reset_counters();
      sweep_wal_all(&obj, &scope).await?;
      assert_eq!(obj.wal_delete_calls.get(), 0);
    }
    Ok(())
  }))
}

#[test]
fn zq1_05_early_deletes_release_candidates_bounded_by_page_and_inflight() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let shard_id = 120_u64;
    let scope = "shard/120";
    let obj = WalSpyObj::default();
    let below_cnt = 205_u64;
    let wm = 300_u64;
    seed_manifest(&obj, shard_id, wm - 1, wm).await?;

    for seq in 1..=below_cnt {
      seed_wal_segment(&obj, shard_id, seq, seq).await?;
    }
    // Crosses page 1..=4 with a straddling segment at the tail (no successor segment).
    seed_wal_segment(&obj, shard_id, 206, 305).await?;

    obj.reset_counters();
    sweep_wal_all(&obj, scope).await?;
    assert_eq!(obj.wal_delete_calls.get(), below_cnt as usize);
    assert_eq!(obj.wal_list_calls.get(), 4);
    assert_eq!(obj.wal_get_calls.get(), 1);

    {
      let at_list = obj.deletes_at_list_call.borrow();
      // Before list #1: 0 deletes.
      // After page #1 (64 items): 3 batches of 16 = 48 deletes completed before list #2.
      // After page #2 (+64 items): 112 deletes completed before list #3.
      // After page #3 (+64 items): 176 deletes completed before list #4.
      assert_eq!(*at_list, vec![0, 48, 112, 176]);
      for (page_idx, &done_cnt) in at_list.iter().enumerate() {
        let listed_so_far = page_idx * WAL_PAGE_LIMIT;
        let resident_candidates = listed_so_far.saturating_sub(done_cnt);
        assert!(
          resident_candidates <= WAL_DELETE_CONCURRENCY,
          "resident candidates {resident_candidates} exceeded WAL_DELETE_CONCURRENCY"
        );
      }
    }

    assert_eq!(list_all_wal_first_seqs(&obj, shard_id).await?, vec![206]);
    verify_replayable_tail(&obj, shard_id, wm, 305).await?;
    Ok(())
  }))
}

#[test]
fn zq1_05_cross_page_boundary_segment_retained_when_straddling_wm() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let shard_id = 121_u64;
    let scope = "shard/121";
    let obj = WalSpyObj::default();
    // Page 1 has segments 1..=64; segment 64 is the last item on page 1 and holds seq 64..=65.
    // Page 2 starts at segment 66 (>= wm=65), so segment 64 must be retained across pages.
    let wm = 65_u64;
    seed_manifest(&obj, shard_id, wm - 1, wm).await?;
    for seq in 1..=63_u64 {
      seed_wal_segment(&obj, shard_id, seq, seq).await?;
    }
    seed_wal_segment(&obj, shard_id, 64, 65).await?;
    seed_wal_segment(&obj, shard_id, 66, 70).await?;

    obj.reset_counters();
    sweep_wal_all(&obj, scope).await?;
    assert_eq!(obj.wal_delete_calls.get(), 63);
    assert_eq!(obj.wal_list_calls.get(), 2);
    assert_eq!(obj.wal_get_calls.get(), 1);
    assert_eq!(list_all_wal_first_seqs(&obj, shard_id).await?, vec![64, 66]);
    verify_replayable_tail(&obj, shard_id, wm, 70).await?;
    Ok(())
  }))
}

#[test]
fn zq1_05_cancel_and_bad_second_page_preserve_safe_recovery_and_converge() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    for fault in [
      SecondPageFault::Cancel,
      SecondPageFault::TruncatedNoCursor,
      SecondPageFault::NonAdvancingCursor,
    ] {
      let shard_id = 130_u64;
      let scope = "shard/130";
      let obj = WalSpyObj::default();
      let wm = 131_u64;
      seed_manifest(&obj, shard_id, wm - 1, wm).await?;
      for seq in 1..=130_u64 {
        seed_wal_segment(&obj, shard_id, seq, seq).await?;
      }
      seed_wal_segment(&obj, shard_id, 131, 135).await?;

      obj.reset_counters();
      obj.second_page_fault.set(fault);
      let err = sweep_wal_all(&obj, scope)
        .await
        .expect_err("second page fault must fail closed");
      match fault {
        SecondPageFault::NonAdvancingCursor => assert!(matches!(err, CompactErr::CorruptFormat)),
        SecondPageFault::Cancel | SecondPageFault::TruncatedNoCursor => {
          assert!(matches!(err, CompactErr::Unavailable(_)));
        }
        SecondPageFault::None => {}
      }

      // Page 1 prefix (1..=48) was already reclaimed, while recovery records >= wm remain safe.
      assert_eq!(obj.wal_delete_calls.get(), 48);
      verify_replayable_tail(&obj, shard_id, wm, 135).await?;

      // Reopen / retry after clearing the fault converges to the exact expected state.
      obj.second_page_fault.set(SecondPageFault::None);
      obj.reset_counters();
      sweep_wal_all(&obj, scope).await?;
      assert_eq!(obj.wal_delete_calls.get(), 130 - 48);
      assert_eq!(list_all_wal_first_seqs(&obj, shard_id).await?, vec![131]);
      verify_replayable_tail(&obj, shard_id, wm, 135).await?;
    }
    Ok(())
  }))
}

#[test]
fn zq1_05_partial_delete_failure_fails_closed_and_reopen_converges() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    for fail_seq in [20_u64, 80_u64] {
      let shard_id = 140_u64 + fail_seq;
      let scope = format!("shard/{shard_id}");
      let obj = WalSpyObj::default();
      let wm = 131_u64;
      seed_manifest(&obj, shard_id, wm - 1, wm).await?;
      for seq in 1..=130_u64 {
        seed_wal_segment(&obj, shard_id, seq, seq).await?;
      }
      seed_wal_segment(&obj, shard_id, 131, 135).await?;

      *obj.fail_delete_key.borrow_mut() = Some(Box::from(wal_key(shard_id, fail_seq)));
      let err = sweep_wal_all(&obj, &scope)
        .await
        .expect_err("partial delete failure must not report sweep success");
      assert!(matches!(err, CompactErr::Unavailable(_)));
      verify_replayable_tail(&obj, shard_id, wm, 135).await?;

      *obj.fail_delete_key.borrow_mut() = None;
      sweep_wal_all(&obj, &scope).await?;
      let remaining: BTreeSet<u64> = list_all_wal_first_seqs(&obj, shard_id)
        .await?
        .into_iter()
        .collect();
      assert_eq!(remaining, BTreeSet::from([131]));
      verify_replayable_tail(&obj, shard_id, wm, 135).await?;
      let deletes_before = obj.wal_delete_calls.get();
      sweep_wal_all(&obj, &scope).await?;
      assert_eq!(obj.wal_delete_calls.get(), deletes_before);
    }
    Ok(())
  }))
}

#[test]
fn zq1_05_truncated_boundary_tail_rejected_and_min_wal_seq_clamps_across_pages() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // Part A: truncated boundary segment is rejected without guessing its end seq.
    {
      let shard_id = 151_u64;
      let scope = "shard/151";
      let obj = WalSpyObj::default();
      seed_manifest(&obj, shard_id, 99, 100).await?;
      for seq in 1..=64_u64 {
        seed_wal_segment(&obj, shard_id, seq, seq).await?;
      }
      let op = WalOp::put(b"k".to_vec(), b"v".to_vec());
      let mut raw = Vec::new();
      encode_wal_frame_ref_into(65, from_ref(&op), &mut raw)?;
      raw.extend_from_slice(b"AWAL_torn_tail");
      let tail_key = ObjKey::parse(&wal_key(shard_id, 65))?;
      obj.put(&tail_key, &raw, PutCond::if_absent()).await?;

      let err = sweep_wal_all(&obj, scope)
        .await
        .expect_err("truncated boundary tail must fail with CorruptFormat");
      assert!(matches!(err, CompactErr::CorruptFormat));
      obj.head(&tail_key).await?;
    }

    // Part B: compactions watermark min_wal_seq clamps effective_wm across page boundary.
    {
      let shard_id = 152_u64;
      let scope = "shard/152";
      let obj = WalSpyObj::default();
      seed_manifest(&obj, shard_id, 199, 200).await?;
      CompactionsStore::new(obj.clone(), scope)
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 70,
          min_manifest_ver: 1,
        })
        .await?;
      for seq in 1..=69_u64 {
        seed_wal_segment(&obj, shard_id, seq, seq).await?;
      }
      seed_wal_segment(&obj, shard_id, 70, 75).await?;

      sweep_wal_all(&obj, scope).await?;
      assert_eq!(obj.wal_delete_calls.get(), 69);
      assert_eq!(list_all_wal_first_seqs(&obj, shard_id).await?, vec![70]);
      verify_replayable_tail(&obj, shard_id, 70, 75).await?;
    }
    Ok(())
  }))
}

#[test]
fn fd1_03_wal_gc_respects_wal_replay_seq_boundary_without_extra_get() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let shard_id = 153_u64;
    let scope = "shard/153";
    let obj = WalSpyObj::default();
    let manifest = Manifest {
      shard_id,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 1,
      wal_flushed_seq: 70,
      low_watermark_seq: 71,
      sst_li: Vec::new(),
      checkpoints: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 66,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(shard_id))?,
        &encode_manifest(&manifest)?,
        PutCond::overwrite(),
      )
      .await?;

    for seq in 1..=65_u64 {
      seed_wal_segment(&obj, shard_id, seq, seq).await?;
    }
    seed_wal_segment(&obj, shard_id, 66, 72).await?;

    ensure_scope_probe(&obj, scope).await;
    obj.reset_counters();
    sweep_wal_all(&obj, scope).await?;
    assert_eq!(obj.wal_delete_calls.get(), 65);
    assert_eq!(obj.wal_get_calls.get(), 0);
    assert_eq!(list_all_wal_first_seqs(&obj, shard_id).await?, vec![66]);
    verify_replayable_tail(&obj, shard_id, 66, 72).await?;
    Ok(())
  }))
}
