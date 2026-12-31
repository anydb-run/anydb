//! Alignment, growth and sliding consumption of `AlignedBufMut`.

use hio_buf::{ALIGN_4K, AlignedBufMut, BufError, block_io_align, io_align};
use hio_trait::{IoBuf, IoBufMut, SetLen};

#[test]
fn empty_buffer_aligns_without_allocating() {
  let buf = AlignedBufMut::new();
  assert_eq!(buf.cap(), 0);
  assert_eq!(buf.len(), 0);
  assert!(buf.is_empty());
  assert_eq!(buf.align(), io_align());
  assert_eq!(buf.as_ptr() as usize % io_align(), 0);
  assert_eq!(buf.remaining_mut(), 0);
  assert!(buf.as_slice().is_empty());
}

#[test]
fn capped_buffer_keeps_direct_io_alignment() {
  for cap in [1usize, 17, 64, ALIGN_4K, ALIGN_4K * 2 + 13] {
    let buf = AlignedBufMut::with_cap(cap);
    assert_eq!(buf.cap(), cap);
    assert_eq!(buf.len(), 0);
    assert_eq!(buf.remaining_mut(), cap);
    assert_eq!(buf.as_ptr() as usize % io_align(), 0);
  }
}

#[test]
fn custom_alignment_scales_and_invalid_inputs_are_rejected() {
  let align = block_io_align();
  let buf = AlignedBufMut::with_cap_align(64, align);
  assert_eq!(buf.align(), align);
  assert_eq!(buf.as_ptr() as usize % align, 0);

  let not_power_of_two = AlignedBufMut::try_with_cap_align(16, 3);
  assert!(matches!(
    not_power_of_two,
    Err(BufError::InvalidAlign { align: 3, .. })
  ));
  let below_minimum = AlignedBufMut::try_with_cap_align(16, io_align() / 2);
  assert!(matches!(below_minimum, Err(BufError::InvalidAlign { .. })));
  let overflow = AlignedBufMut::try_with_cap(usize::MAX);
  assert!(matches!(overflow, Err(BufError::CapOverflow { .. })));
  // A zero capacity needs no allocation but still validates the alignment.
  let empty = AlignedBufMut::try_with_cap_align(0, align);
  assert!(empty.is_ok());
}

#[test]
fn growth_keeps_alignment_and_prefix() {
  let mut buf = AlignedBufMut::with_cap(16);
  let align = buf.align();
  buf.put_slice(&[1u8; 16]);
  buf.put_u8(2);
  assert_eq!(buf.len(), 17);
  assert!(buf.cap() >= 17);
  assert_eq!(buf.as_ptr() as usize % align, 0);

  let tail: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
  buf.put_slice(&tail);
  assert_eq!(buf.as_ptr() as usize % align, 0);

  let mut expect = vec![1u8; 16];
  expect.push(2);
  expect.extend_from_slice(&tail);
  assert_eq!(buf.len(), expect.len());
  assert_eq!(&buf[..], expect.as_slice());
}

#[test]
fn advance_and_compact_slide_inside_the_same_block() {
  let mut buf = AlignedBufMut::with_cap(ALIGN_4K);
  let base = buf.as_ptr();
  let payload: Vec<u8> = (0..64u32).map(|i| i as u8).collect();
  buf.put_slice(&payload);
  assert_eq!(buf.as_ptr(), base);

  // Advancing moves the visible window without touching the block.
  assert!(buf.advance(10));
  assert_eq!(buf.as_ptr() as usize, base as usize + 10);
  assert_eq!(buf.len(), 54);
  assert_eq!(buf.cap(), ALIGN_4K - 10);
  assert_eq!(&buf[..], &payload[10..]);

  // Compacting reclaims the consumed front in place.
  assert_eq!(buf.compact(), 10);
  assert_eq!(buf.as_ptr(), base);
  assert_eq!(buf.len(), 54);
  assert_eq!(buf.cap(), ALIGN_4K);
  assert_eq!(&buf[..], &payload[10..]);
  // A second compaction has nothing left to reclaim.
  assert_eq!(buf.compact(), 0);
}

#[test]
fn reserve_reuses_the_reclaimed_front_without_a_new_block() {
  let mut buf = AlignedBufMut::with_cap(ALIGN_4K);
  let base = buf.as_ptr();
  buf.put_slice(&[7u8; 64]);
  assert!(buf.advance(64));
  assert!(buf.is_empty());

  let payload: Vec<u8> = (0..ALIGN_4K).map(|i| (i % 256) as u8).collect();
  buf.put_slice(&payload);
  assert_eq!(buf.as_ptr(), base, "the reclaimed front holds the append");
  assert_eq!(buf.cap(), ALIGN_4K);
  assert_eq!(buf.len(), ALIGN_4K);
  assert_eq!(&buf[..], payload.as_slice());
}

#[test]
fn advance_rejects_a_length_past_the_visible_prefix() {
  let mut buf = AlignedBufMut::with_cap(8);
  buf.put_slice(&[1, 2, 3]);
  assert!(!buf.advance(4));
  assert_eq!(buf.len(), 3);
  assert_eq!(&buf[..], &[1, 2, 3][..]);
  assert!(buf.advance(0));
  assert!(buf.advance(3));
  assert!(buf.is_empty());
}

#[test]
fn clear_reclaims_the_front_and_truncate_hides_the_tail() {
  let mut buf = AlignedBufMut::with_cap(64);
  let base = buf.as_ptr();
  buf.put_slice(&[5u8; 32]);
  assert!(buf.advance(8));
  buf.truncate(10);
  assert_eq!(buf.len(), 10);
  buf[0] = 9;
  assert_eq!(buf[0], 9);
  buf.clear();
  assert_eq!(buf.len(), 0);
  assert_eq!(buf.cap(), 64);
  assert_eq!(buf.as_ptr(), base);
}

#[test]
fn io_traits_round_trip_the_owner() {
  let mut buf = AlignedBufMut::with_cap(16);
  // SAFETY: the test writes exactly the three bytes it publishes.
  unsafe {
    let slice = buf.as_uninit();
    slice[0].write(b'o');
    slice[1].write(b'k');
    slice[2].write(b'!');
    SetLen::set_len(&mut buf, 3);
  }
  assert_eq!(buf.as_slice(), b"ok!");

  let (raw, head, len) = buf.into_raw();
  assert_eq!(len, 3);
  // SAFETY: `raw` is the un-restored token of this buffer.
  let restored = unsafe { AlignedBufMut::from_raw(raw) };
  assert_eq!(restored.as_ptr(), head);
  assert_eq!(restored.as_slice(), b"ok!");
}

#[test]
fn drop_releases_a_slid_block_at_its_original_base() {
  for cap in [1usize, 64, ALIGN_4K] {
    let mut buf = AlignedBufMut::with_cap(cap);
    buf.put_slice(&vec![3u8; cap.min(32)]);
    let visible = buf.len();
    assert!(buf.advance(visible));
    // The whole block stays owned and is released exactly once.
    assert_eq!(buf.len(), 0);
    drop(buf);
  }
}
