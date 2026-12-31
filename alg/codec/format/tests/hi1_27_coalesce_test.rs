//! Coalescing sorted SST block handles into bounded byte spans.

use anydb_kv_format::{BlockHandle, CoalescedRange, coalesce_sorted_handles};

fn handle(off: u64, len: u32) -> BlockHandle {
  BlockHandle { off, len }
}

#[test]
fn coalesces_adjacent_spans_within_gap_and_cap() {
  let handles = [
    handle(0, 100),
    handle(110, 20),
    handle(200, 10),
    handle(1000, 10),
  ];
  let ranges = coalesce_sorted_handles(&handles, 64, 1024);
  assert_eq!(
    ranges,
    vec![
      CoalescedRange {
        off: 0,
        len: 130,
        start_idx: 0,
        end_idx: 2,
      },
      CoalescedRange {
        off: 200,
        len: 10,
        start_idx: 2,
        end_idx: 3,
      },
      CoalescedRange {
        off: 1000,
        len: 10,
        start_idx: 3,
        end_idx: 4,
      },
    ]
  );
}

#[test]
fn splits_on_range_cap_and_handles_empty_input() {
  let handles = [handle(0, 100), handle(100, 100), handle(200, 100)];
  let ranges = coalesce_sorted_handles(&handles, 64, 200);
  assert_eq!(ranges.len(), 2);
  assert_eq!((ranges[0].off, ranges[0].len), (0, 200));
  assert_eq!((ranges[1].off, ranges[1].len), (200, 100));
  assert!(coalesce_sorted_handles(&[], 64, 200).is_empty());
}
