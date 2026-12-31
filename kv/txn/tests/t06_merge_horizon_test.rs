use anydb_kv_txn::{ShardCdcPage, merge_shard_cdc_pages};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage};
use hlc_clock::HlcTs;

fn ev(ts: HlcTs, seq: u32, key: &[u8]) -> CdcEvent {
  CdcEvent {
    start_ts: ts,
    commit_ts: ts,
    seq,
    txn_source: 0,
    op: CdcOp::Put,
    key: key.to_vec(),
    val: Some(b"v".to_vec()),
  }
}

#[test]
fn merge_shard_cdc_pages_caps_at_truncated_shard_horizon() {
  let t1 = HlcTs::new(100, 1);
  let t2 = HlcTs::new(100, 2);
  let t3 = HlcTs::new(100, 3);

  // Shard 0 was truncated right after T2 (`has_more = true`) before reaching T3;
  // Shard 1 already reached T3 (`k_a` and `k_c`), while Shard 0's unread `k_b` at T3 is missing.
  let s0 = ShardCdcPage {
    page: CdcPage {
      event_li: vec![ev(t2, 1, b"k:ovw:1")],
      next_cursor: CdcCursor::new(t2, 1),
      has_more: true,
    },
    resolved_ts: HlcTs::new(u64::MAX, u32::MAX),
  };
  let s1 = ShardCdcPage {
    page: CdcPage {
      event_li: vec![ev(t3, 1, b"k_a"), ev(t3, 2, b"k_c")],
      next_cursor: CdcCursor::new(t3, 2),
      has_more: false,
    },
    resolved_ts: HlcTs::new(u64::MAX, u32::MAX),
  };

  let p1 = merge_shard_cdc_pages(vec![s0, s1], CdcCursor::new(t1, 1), 7);
  assert_eq!(p1.event_li.len(), 1);
  assert_eq!(p1.event_li[0].commit_ts, t2);
  assert_eq!(p1.event_li[0].key, b"k:ovw:1");
  assert!(
    p1.has_more,
    "truncated shard must preserve has_more even when emitted < limit"
  );
  assert_eq!(p1.next_cursor, CdcCursor::new(t2, 1));

  // If Shard 0 also truncated inside T2 (`at_trunc = 1`) after emitting T1 and `before_trunc + at_trunc <= limit`,
  // T2 must be held back so T2's per-key seq numbering never skips an unread key on Shard 0.
  let s0_mid = ShardCdcPage {
    page: CdcPage {
      event_li: vec![ev(t1, 1, b"k:1a"), ev(t2, 1, b"k:2b")],
      next_cursor: CdcCursor::new(t2, 1),
      has_more: true,
    },
    resolved_ts: HlcTs::new(u64::MAX, u32::MAX),
  };
  let s1_full = ShardCdcPage {
    page: CdcPage {
      event_li: vec![ev(t1, 1, b"k:1b"), ev(t2, 1, b"k:2a"), ev(t2, 2, b"k:2z")],
      next_cursor: CdcCursor::new(t2, 2),
      has_more: false,
    },
    resolved_ts: HlcTs::new(u64::MAX, u32::MAX),
  };

  let p2 = merge_shard_cdc_pages(vec![s0_mid, s1_full], CdcCursor::ZERO, 4);
  let keys: Vec<&[u8]> = p2.event_li.iter().map(|e| e.key.as_slice()).collect();
  assert_eq!(keys, vec![b"k:1a".as_slice(), b"k:1b".as_slice()]);
  assert!(p2.has_more);
  assert_eq!(p2.next_cursor, CdcCursor::new(t1, 2));
}
