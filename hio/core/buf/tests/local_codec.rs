//! Fixed-width codec and sliding consumption of `LocalBufMut`.

use hio_buf::LocalBufMut;

#[test]
fn codec_round_trips_every_width_in_both_orders() {
  let mut buf = LocalBufMut::with_cap(64);
  buf.put_u16_be(0x1234);
  buf.put_u16_le(0x1234);
  buf.put_u32_be(0x89ab_cdef);
  buf.put_u32_le(0x89ab_cdef);
  buf.put_u64_be(0x0123_4567_89ab_cdef);
  buf.put_u64_le(0x0123_4567_89ab_cdef);
  buf.put_i16_be(-2);
  buf.put_i16_le(-2);
  buf.put_i32_be(-3);
  buf.put_i32_le(-3);
  buf.put_i64_be(-4);
  buf.put_i64_le(-4);

  assert_eq!(buf.len(), 56);
  assert_eq!(&buf[0..2], &0x1234u16.to_be_bytes()[..]);
  assert_eq!(&buf[2..4], &0x1234u16.to_le_bytes()[..]);
  assert_eq!(&buf[4..8], &0x89ab_cdefu32.to_be_bytes()[..]);
  assert_eq!(&buf[8..12], &0x89ab_cdefu32.to_le_bytes()[..]);
  assert_eq!(&buf[12..20], &0x0123_4567_89ab_cdefu64.to_be_bytes()[..]);
  assert_eq!(&buf[20..28], &0x0123_4567_89ab_cdefu64.to_le_bytes()[..]);
  assert_eq!(&buf[28..30], &(-2i16).to_be_bytes()[..]);
  assert_eq!(&buf[30..32], &(-2i16).to_le_bytes()[..]);
  assert_eq!(&buf[32..36], &(-3i32).to_be_bytes()[..]);
  assert_eq!(&buf[36..40], &(-3i32).to_le_bytes()[..]);
  assert_eq!(&buf[40..48], &(-4i64).to_be_bytes()[..]);
  assert_eq!(&buf[48..56], &(-4i64).to_le_bytes()[..]);

  assert_eq!(buf.get_u8(0), Some(0x12));
  assert_eq!(buf.get_u16_be(0), Some(0x1234));
  assert_eq!(buf.get_u16_le(2), Some(0x1234));
  assert_eq!(buf.get_u32_be(4), Some(0x89ab_cdef));
  assert_eq!(buf.get_u32_le(8), Some(0x89ab_cdef));
  assert_eq!(buf.get_u64_be(12), Some(0x0123_4567_89ab_cdef));
  assert_eq!(buf.get_u64_le(20), Some(0x0123_4567_89ab_cdef));
  assert_eq!(buf.get_i16_be(28), Some(-2));
  assert_eq!(buf.get_i16_le(30), Some(-2));
  assert_eq!(buf.get_i32_be(32), Some(-3));
  assert_eq!(buf.get_i32_le(36), Some(-3));
  assert_eq!(buf.get_i64_be(40), Some(-4));
  assert_eq!(buf.get_i64_le(48), Some(-4));

  // A read past the visible prefix reports no value.
  assert_eq!(buf.get_u8(56), None);
  assert_eq!(buf.get_u16_be(55), None);
  assert_eq!(buf.get_u32_le(53), None);
  assert_eq!(buf.get_u64_be(56), None);
  assert_eq!(buf.get_i64_le(56), None);
  assert_eq!(buf.get_u32_be(usize::MAX), None);
}

#[test]
fn codec_grows_the_block_on_demand() {
  let mut buf = LocalBufMut::new();
  buf.put_u32_be(0xdead_beef);
  buf.put_u64_le(7);
  assert_eq!(buf.len(), 12);
  assert_eq!(buf.remaining_mut(), buf.cap() - 12);
  assert_eq!(buf.get_u32_be(0), Some(0xdead_beef));
  assert_eq!(buf.get_u64_le(4), Some(7));
}

#[test]
fn advance_and_compact_decode_a_frame_without_allocating() {
  let mut buf = LocalBufMut::with_cap(64);
  let base = buf.as_ptr();
  buf.put_u16_be(5);
  buf.put_u32_be(0x0102_0304);
  buf.put_slice(b"hello");

  // Peek the header, then slide past it.
  assert_eq!(buf.get_u16_be(0), Some(5));
  assert_eq!(buf.get_u32_be(2), Some(0x0102_0304));
  let payload_addr = buf.as_ptr() as usize + 6;
  assert!(buf.advance(6));
  assert_eq!(buf.len(), 5);
  assert_eq!(buf.as_ptr() as usize, payload_addr);
  assert_eq!(&buf[..], b"hello");

  // Compacting copies the payload back to the block base in place.
  assert_eq!(buf.compact(), Some(6));
  assert_eq!(buf.as_ptr(), base);
  assert_eq!(buf.len(), 5);
  assert_eq!(buf.cap(), 64);
  assert_eq!(&buf[..], b"hello");
  assert_eq!(buf.compact(), Some(0));

  // The reclaimed front holds the next append without a new block.
  let long: Vec<u8> = (0..64u32).map(|i| i as u8).collect();
  buf.clear();
  buf.put_slice(&long);
  assert_eq!(buf.as_ptr(), base);
  assert_eq!(buf.cap(), 64);
  assert_eq!(&buf[..], long.as_slice());
}

#[test]
fn advance_out_of_bounds_leaves_the_buffer_untouched() {
  let mut buf = LocalBufMut::with_cap(16);
  buf.put_slice(b"abc");
  assert!(!buf.advance(4));
  assert_eq!(buf.len(), 3);
  assert_eq!(&buf[..], b"abc");
  assert!(buf.advance(0));
  assert!(buf.advance(3));
  assert!(buf.is_empty());
}

#[test]
fn compact_reclaims_only_a_solely_owned_block() {
  let mut buf = LocalBufMut::with_shared_cap(64);
  let base = buf.as_ptr();
  buf.put_slice(&[1u8; 16]);
  assert!(buf.advance(4));
  let head = buf.split_to_frozen(4);
  assert_eq!(&*head, &[1u8; 4][..]);
  // A frozen sibling keeps the block shared, so the prefix cannot move.
  assert_eq!(buf.compact(), None);
  drop(head);
  assert_eq!(buf.compact(), Some(8));
  assert_eq!(buf.as_ptr(), base);
  assert_eq!(buf.len(), 8);
  assert_eq!(buf.cap(), 64);
  assert_eq!(&buf[..], &[1u8; 8][..]);
}

#[test]
fn freeze_after_advance_keeps_the_tail_payload() {
  let mut buf = LocalBufMut::with_cap(64);
  buf.put_slice(&[6u8; 32]);
  assert!(buf.advance(4));
  let frozen = buf.freeze();
  assert_eq!(frozen.len(), 28);
  assert_eq!(&*frozen, &[6u8; 28][..]);
  drop(frozen);

  // A short tail below the inline capacity is copied instead of adopted.
  let mut buf = LocalBufMut::with_cap(64);
  buf.put_slice(&[9u8; 26]);
  assert!(buf.advance(10));
  let frozen = buf.freeze();
  assert_eq!(frozen.len(), 16);
  assert_eq!(&*frozen, &[9u8; 16][..]);
}

#[test]
fn split_after_advance_shares_the_advanced_headless_block() {
  let mut buf = LocalBufMut::with_cap(64);
  let payload: Vec<u8> = (0..32u32).map(|i| i as u8).collect();
  buf.put_slice(&payload);
  assert!(buf.advance(4));
  let head = buf.split_to_frozen(8);
  assert_eq!(&*head, &payload[4..12]);
  assert_eq!(&buf[..], &payload[12..32]);
  drop(head);
  // The mutable owner still reclaims the front of the whole block.
  assert_eq!(buf.compact(), Some(12));
  assert_eq!(buf.len(), 20);
  assert_eq!(buf.cap(), 64);
  assert_eq!(&buf[..], &payload[12..32]);
}
