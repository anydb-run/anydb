//! Regression tests for `GV10_27` (`merge_cdc_pages` `min_trunc` & `has_more` across `server` and
//! non-`server` builds) and `GV9_12` wire `txn_source` `u64` roundtrip + fail-closed SPI bounds.

use core::error::Error;

use anydb_kv_rpc::{
  CDC_OP_DELETE, CDC_OP_PUT, KvCdcEvent, KvPollCdcResp, KvRpcErr, KvTxnPrepareItem, merge_cdc_pages,
};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, WriteCond, WriteOp};
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn mk_ev(commit_ms: u64, seq: u32, key: &[u8]) -> CdcEvent {
  CdcEvent {
    start_ts: HlcTs::new(commit_ms.saturating_sub(1), 0),
    commit_ts: HlcTs::new(commit_ms, 0),
    seq,
    txn_source: 0,
    op: CdcOp::Put,
    key: key.to_vec(),
    val: Some(vec![1]),
  }
}

#[test]
fn gv10_27_merge_cdc_pages_enforces_min_trunc_strict_lt_and_unconditional_has_more() -> TestResult {
  // Shard A was truncated mid-timestamp at ts=100 (`has_more=true`), while shard B has an event at
  // ts=101 <= min_resolved=120. Merging with limit=2 must NOT advance past ts=100 and drop shard A's
  // remaining keys at ts=100.
  let shard_a = (
    CdcPage {
      event_li: vec![mk_ev(100, 1, b"a1")],
      next_cursor: CdcCursor::new(HlcTs::new(100, 0), 1),
      has_more: true,
    },
    HlcTs::new(120, 0),
  );
  let shard_b = (
    CdcPage {
      event_li: vec![mk_ev(101, 1, b"b1")],
      next_cursor: CdcCursor::new(HlcTs::new(101, 0), 1),
      has_more: false,
    },
    HlcTs::new(120, 0),
  );
  let merged = merge_cdc_pages(vec![shard_a, shard_b], CdcCursor::ZERO, 2);
  assert_eq!(merged.event_li.len(), 1);
  assert_eq!(merged.event_li[0].key, b"a1");
  assert!(merged.has_more);

  // When total emitted events across shards is `< limit` (e.g. ts=90 emitted, ts=100 deferred via
  // `strict_lt_ts`), `has_more` must still be `true` instead of stalling consumers.
  let shard_a2 = (
    CdcPage {
      event_li: vec![mk_ev(90, 1, b"a0"), mk_ev(100, 1, b"a1")],
      next_cursor: CdcCursor::new(HlcTs::new(100, 0), 1),
      has_more: true,
    },
    HlcTs::new(120, 0),
  );
  let shard_b2 = (
    CdcPage {
      event_li: vec![],
      next_cursor: CdcCursor::ZERO,
      has_more: false,
    },
    HlcTs::new(120, 0),
  );
  let merged2 = merge_cdc_pages(vec![shard_a2, shard_b2], CdcCursor::ZERO, 2);
  assert_eq!(merged2.event_li.len(), 1);
  assert_eq!(merged2.event_li[0].key, b"a0");
  assert!(merged2.has_more);

  // Even when a single truncated shard emits 0 new items because `any_shard_more` is set above
  // remaining filtered items and `event_li.len() < limit`, `has_more` stays true.
  let shard_a3 = (
    CdcPage {
      event_li: vec![mk_ev(100, 1, b"dup"), mk_ev(100, 2, b"dup")],
      next_cursor: CdcCursor::new(HlcTs::new(100, 0), 2),
      has_more: true,
    },
    HlcTs::new(120, 0),
  );
  let merged3 = merge_cdc_pages(vec![shard_a3], CdcCursor::ZERO, 5);
  assert_eq!(merged3.event_li.len(), 1);
  assert!(merged3.has_more);
  Ok(())
}

#[test]
fn gv9_12_wire_prepare_and_cdc_event_preserve_u64_txn_source() -> TestResult {
  for src in [0_u64, 1, 255, 256, 65_537, u64::MAX] {
    let item = KvTxnPrepareItem::from_parts(
      b"k".to_vec(),
      WriteOp::Put(b"v".to_vec()),
      WriteCond::None,
      src,
      HlcTs::new(100, 1),
    );
    let raw = icode::encode(&item);
    let decoded: KvTxnPrepareItem = icode::decode(&raw)?;
    assert_eq!(decoded.txn_source, src);

    let ev = KvCdcEvent {
      start_ms: 10,
      start_log: 1,
      commit_ms: 20,
      commit_log: 2,
      seq: 1,
      txn_source: src,
      op_kind: CDC_OP_PUT,
      key: b"k".to_vec(),
      val: b"v".to_vec(),
    };
    let ev_raw = icode::encode(&ev);
    let ev_decoded: KvCdcEvent = icode::decode(&ev_raw)?;
    assert_eq!(ev_decoded.txn_source, src);

    let resp = KvPollCdcResp {
      event_li: vec![ev_decoded],
      next_ms: 20,
      next_log: 2,
      next_seq: 1,
      has_more: false,
      resolved_ms: 20,
      resolved_log: 2,
    };
    let res = resp.try_into_page_and_resolved();
    if src <= u64::from(u8::MAX) {
      let (page, _) = res?;
      assert_eq!(u64::from(page.event_li[0].txn_source), src);
    } else {
      assert!(matches!(res, Err(KvRpcErr::InvalidRange)));
    }
  }
  Ok(())
}

#[test]
fn gv11_10_cdc_event_rejects_unknown_op_kind_and_non_empty_delete() -> TestResult {
  for bad_op in [0_u8, 3, 6, u8::MAX] {
    let ev = KvCdcEvent {
      start_ms: 10,
      start_log: 0,
      commit_ms: 20,
      commit_log: 0,
      seq: 1,
      txn_source: 0,
      op_kind: bad_op,
      key: b"k".to_vec(),
      val: b"v".to_vec(),
    };
    assert!(
      matches!(ev.clone().into_spi(), Err(KvRpcErr::Internal(_))),
      "op_kind={bad_op} must fail closed"
    );
    let resp = KvPollCdcResp {
      event_li: vec![ev],
      next_ms: 20,
      next_log: 0,
      next_seq: 1,
      has_more: false,
      resolved_ms: 20,
      resolved_log: 0,
    };
    assert!(matches!(
      resp.try_into_page_and_resolved(),
      Err(KvRpcErr::Internal(_))
    ));
  }

  let bad_del = KvCdcEvent {
    start_ms: 10,
    start_log: 0,
    commit_ms: 20,
    commit_log: 0,
    seq: 1,
    txn_source: 0,
    op_kind: CDC_OP_DELETE,
    key: b"k".to_vec(),
    val: b"unexpected".to_vec(),
  };
  assert!(matches!(bad_del.into_spi(), Err(KvRpcErr::Internal(_))));

  let ok_del = KvCdcEvent {
    start_ms: 10,
    start_log: 0,
    commit_ms: 20,
    commit_log: 0,
    seq: 1,
    txn_source: 0,
    op_kind: CDC_OP_DELETE,
    key: b"k".to_vec(),
    val: Vec::new(),
  };
  assert_eq!(ok_del.into_spi()?.op, CdcOp::Delete);
  Ok(())
}
