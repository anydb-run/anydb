//! Segment cap applied to a scatter/gather table.
#![cfg(unix)]

use hio_fsblock::__cap_iov_lens;

#[test]
fn iov_cap_shortens_the_segment_crossing_the_limit() {
  // Ten segments spill the table to the heap, and the cap lands inside the
  // second segment: it ends at exactly the limit and the table drops every
  // later entry.
  let lens: Vec<usize> = (0..10).map(|idx| 1000 + idx).collect();
  assert_eq!(__cap_iov_lens(&lens, 1500), vec![1000, 500]);
  // A spilled table already below the cap keeps every segment untouched.
  assert_eq!(__cap_iov_lens(&lens, 1 << 20), lens);
  // An inline-sized table caps inside its third segment the same way.
  assert_eq!(__cap_iov_lens(&lens[..4], 2500), vec![1000, 1001, 499]);
  // An inline table already below the cap keeps every segment untouched.
  assert_eq!(__cap_iov_lens(&lens[..2], 1 << 20), vec![1000, 1001]);
}
