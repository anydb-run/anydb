//! Behavior of the non-atomic local buffers under Tree Borrows and strict
//! provenance.

use std::{
  hash::{Hash, Hasher},
  mem::size_of,
  ops::Bound,
  ptr::from_ref,
  slice::from_raw_parts,
};

use hio_buf::{BufError, LocalBuf, LocalBufMut};
use hio_trait::{IoBuf, IoBufMut, SetLen};
use ihash::IHasher;

#[test]
fn inline_roundtrip() {
  for n in [0usize, 1, 22, 23, 24] {
    let src: Vec<u8> = (0..n).map(|i| i as u8).collect();
    let buf = LocalBuf::copy_from_slice(&src);
    assert_eq!(buf.len(), n);
    assert_eq!(buf.is_empty(), n == 0);
    assert_eq!(&*buf, src.as_slice());
    let clone = buf.clone();
    assert_eq!(clone, buf);
    assert_eq!(&clone[..], &src[..]);
  }
}

#[test]
fn inline_promote() {
  let expect: &'static [u8] = b"tiny payload";
  let (raw, head, len) = LocalBuf::copy_from_slice(expect).into_raw();
  assert_eq!(len, expect.len());
  let token = from_ref(&raw).cast::<u8>() as usize;
  let head_addr = head as usize;
  assert!(
    head_addr < token || head_addr >= token + size_of::<<LocalBuf as IoBuf>::Raw>(),
    "an inline payload must be promoted out of the moving token"
  );
  // SAFETY: `raw` is the un-restored token of this buffer.
  let restored = unsafe { LocalBuf::from_raw(raw) };
  assert_eq!(restored.as_ptr(), head);
  assert_eq!(&*restored, expect);
}

#[test]
fn empty_into_raw() {
  let (raw, head, len) = LocalBuf::new().into_raw();
  assert_eq!(len, 0);
  assert!(!head.is_null());
  // SAFETY: `raw` is the un-restored token of this empty buffer.
  let restored = unsafe { LocalBuf::from_raw(raw) };
  assert!(restored.is_empty());
}

#[test]
fn slice_bound() {
  let buf = LocalBuf::copy_from_slice(b"0123456789");
  let part = buf.slice((Bound::Excluded(2), Bound::Included(5)));
  assert_eq!(&*part, &b"345"[..]);
  let edge = buf.slice((Bound::Unbounded, Bound::Excluded(0)));
  assert!(edge.is_empty());
}

#[test]
fn split_boundary() {
  let mut buf = LocalBuf::copy_from_slice(b"0123456789012345678901234");
  let all = buf.clone();
  let whole = buf.split_to(buf.len());
  assert_eq!(whole, all);
  assert!(buf.is_empty());
  let mut buf = all.clone();
  let whole = buf.split_off(0);
  assert_eq!(whole, all);
  assert!(buf.is_empty());
}

#[test]
fn inline_split_mid() {
  let src = *b"abcdefghijk";
  let mut buf = LocalBuf::copy_from_slice(&src);
  let head = buf.split_to(4);
  assert_eq!(&*head, b"abcd");
  assert_eq!(&*buf, b"efghijk");
  let mut buf = LocalBuf::copy_from_slice(&src);
  let tail = buf.split_off(4);
  assert_eq!(&*buf, b"abcd");
  assert_eq!(&*tail, b"efghijk");
}

#[test]
fn slice_range() {
  let src: &'static [u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
  let buf_li = [
    LocalBuf::copy_from_slice(src),
    LocalBuf::from_static(src),
    LocalBuf::copy_from_slice(&src[..10]),
  ];
  for buf in buf_li {
    let all = &src[..buf.len()];
    let mid = buf.slice(2..6);
    assert_eq!(&*mid, &all[2..6]);
    let tail = buf.slice(5..);
    assert_eq!(&*tail, &all[5..]);
    let head = buf.slice(..4);
    assert_eq!(&*head, &all[..4]);
    let full = buf.slice(..);
    assert_eq!(&*full, all);
    let empty = buf.slice(3..3);
    assert!(empty.is_empty());
  }
}

#[test]
fn static_source() {
  let src: &'static [u8] = b"static payload over here";
  let buf = LocalBuf::from_static(src);
  assert_eq!(buf.as_ptr(), src.as_ptr());
  let sub = buf.slice(7..);
  assert_eq!(sub.as_ptr() as usize, src.as_ptr() as usize + 7);
  assert_eq!(&*sub, b"payload over here");
  let mut split = buf.clone();
  let front = split.split_to(6);
  assert_eq!(&*front, b"static");
  assert_eq!(&*split, b" payload over here");
  let mut off = buf.clone();
  let tail = off.split_off(7);
  assert_eq!(&*off, b"static ");
  assert_eq!(&*tail, b"payload over here");
}

#[test]
fn shared_view() {
  let src: Vec<u8> = (0..80).map(|i| i as u8).collect();
  let root = LocalBuf::copy_from_slice(&src);
  let base = root.as_ptr() as usize;
  let clone = root.clone();
  assert_eq!(clone.as_ptr() as usize, base);
  let mid = root.slice(8..40);
  assert_eq!(mid.as_ptr() as usize, base + 8);
  assert_eq!(&*mid, &src[8..40]);
  let mut rest = root.clone();
  let front = rest.split_to(10);
  assert_eq!(front.as_ptr() as usize, base);
  assert_eq!(rest.as_ptr() as usize, base + 10);
  assert_eq!(&*front, &src[..10]);
  let tail = rest.split_off(20);
  assert_eq!(tail.as_ptr() as usize, base + 30);
  assert_eq!(&*rest, &src[10..30]);
  assert_eq!(&*tail, &src[30..]);
}

#[test]
fn vec_source() {
  let small = LocalBuf::from_vec(b"tiny".to_vec());
  assert_eq!(&*small, b"tiny");
  let large = LocalBuf::from_vec(vec![3u8; 40]);
  assert_eq!(large.len(), 40);
  assert!(large.iter().all(|&b| b == 3));
  let mut mutable = large.try_into_mut().expect("unique shared block");
  assert_eq!(mutable.cap(), 40);
  assert_eq!(&*mutable, [3u8; 40].as_slice());
  mutable.put_slice(b"tail");
  assert_eq!(mutable.len(), 44);
}

#[test]
fn trait_surface() {
  let src: &'static [u8] = b"hello";
  let a = LocalBuf::from("hello");
  let b: LocalBuf = src.into();
  let inline = LocalBuf::copy_from_slice(b"hello");
  assert_eq!(a, b);
  assert_eq!(a, inline);
  let mut h1 = IHasher::new();
  a.hash(&mut h1);
  let mut h2 = IHasher::new();
  inline.hash(&mut h2);
  assert_eq!(h1.finish(), h2.finish());
  let v = LocalBuf::from(vec![1u8, 2, 3]);
  assert_eq!(&v[..], &[1, 2, 3]);
  assert!(!format!("{a:?}").is_empty());
  assert!(!format!("{v:?}").is_empty());
  assert!(LocalBuf::default().is_empty());
}

#[test]
fn mut_put_grow() {
  let mut out = LocalBufMut::new();
  out.clear();
  assert!(out.is_empty());
  assert_eq!(out.cap(), 0);
  assert_eq!(out.remaining_mut(), 0);
  // SAFETY: the view is only measured, never written.
  assert_eq!(unsafe { out.as_uninit() }.len(), 0);
  out.put_slice(b"ab");
  assert_eq!(&*out, b"ab");
  out.put_u8(b'c');
  assert_eq!(&*out, b"abc");
  assert!(out.cap() >= 64);
  out.truncate(2);
  assert_eq!(&*out, b"ab");
  out.as_mut_slice()[0] = b'A';
  assert_eq!(out.as_slice(), b"Ab");
  assert_eq!(out.as_ref(), b"Ab");
  out.clear();
  assert!(out.is_empty());
  assert_eq!(out.len(), 0);
  assert_eq!(out.remaining_mut(), out.cap());
}

#[test]
fn mut_cap_overflow() {
  let err = LocalBufMut::try_with_cap(usize::MAX).unwrap_err();
  assert!(matches!(err, BufError::CapOverflow { cap } if cap == usize::MAX));
  assert!(LocalBufMut::try_with_cap(0).unwrap().is_empty());
}

#[test]
fn mut_front_reclaim() {
  let mut out = LocalBufMut::with_cap(64);
  let base = out.as_ptr() as usize;
  out.put_slice(b"abcdef");
  let head = out.split_to_frozen(3);
  assert_eq!(&*out, b"def");
  assert_eq!(out.cap(), 61);
  assert_eq!(head.as_ptr() as usize, base);
  drop(head);
  out.reserve(60);
  assert_eq!(out.cap(), 64);
  assert_eq!(out.as_ptr() as usize, base);
  assert_eq!(&*out, b"def");
  out.put_slice(b"ghi");
  assert_eq!(&*out, b"defghi");
}

#[test]
fn mut_uninit_full_cap() {
  let mut out = LocalBufMut::with_cap(16);
  out.put_slice(b"head");
  assert_eq!(out.len(), 4);
  // SAFETY: the view is only measured, never written.
  assert_eq!(unsafe { out.as_uninit() }.len(), 16);
  let (raw, head, cap) = out.into_raw_mut();
  assert_eq!(cap, 16);
  // SAFETY: the token owns `cap` writable bytes at `head`.
  unsafe {
    for idx in 0..cap {
      head.add(idx).write(b'a' + idx as u8);
    }
  }
  // SAFETY: `raw` is the un-restored token, and the loop above initialized every
  // byte of its capacity.
  let mut back = unsafe { LocalBufMut::from_raw(raw) };
  // SAFETY: all 16 bytes below the new length are initialized.
  unsafe { SetLen::set_len(&mut back, 16) };
  assert_eq!(&*back, b"abcdefghijklmnop");
}

#[test]
fn inline_promote_into_mut() {
  let buf = LocalBuf::copy_from_slice(b"tiny payload");
  let (raw, head, len) = buf.into_raw();
  // SAFETY: `raw` is the un-restored token of the buffer above.
  let restored = unsafe { LocalBuf::from_raw(raw) };
  assert_eq!(restored.len(), len);
  assert_eq!(restored.as_ptr(), head);
  let mut back = restored.try_into_mut().expect("promoted unique block");
  assert_eq!(&*back, b"tiny payload");
  assert_eq!(back.cap(), len);
  back.put_slice(b"!!");
  assert_eq!(&*back, b"tiny payload!!");
}

#[test]
fn mut_clear() {
  let mut out = LocalBufMut::with_cap(32);
  let base = out.as_ptr() as usize;
  out.put_slice(b"abcdef");
  let head = out.split_to_frozen(2);
  out.clear();
  assert_eq!(out.cap(), 30);
  assert_eq!(&*head, b"ab");
  drop(head);
  out.clear();
  assert_eq!(out.cap(), 32);
  assert_eq!(out.as_ptr() as usize, base);
  out.put_slice(b"xy");
  assert_eq!(&*out, b"xy");
}

#[test]
fn mut_grow_shared() {
  let mut out = LocalBufMut::with_cap(16);
  out.put_slice(b"12345678");
  let head = out.split_to_frozen(4);
  out.reserve(100);
  assert_eq!(&*out, b"5678");
  assert!(out.cap() >= 104);
  assert_eq!(&*head, b"1234");
}

#[test]
fn split_frame() {
  let mut out = LocalBufMut::with_cap(128);
  out.put_slice(b"HEADpayload");
  let head = out.split_to_frozen(4);
  assert_eq!(&*head, b"HEAD");
  assert_eq!(&*out, b"payload");
  out.as_mut_slice()[0] = b'P';
  out.put_slice(b"-more");
  assert_eq!(&*head, b"HEAD");
  assert_eq!(&*out, b"Payload-more");
  let frozen = out.freeze();
  assert_eq!(&*frozen, b"Payload-more");
  assert_eq!(&*head, b"HEAD");
  assert!(LocalBufMut::new().split_to_frozen(0).is_empty());
}

#[test]
fn freeze_into_mut() {
  let src: Vec<u8> = (0..40).map(|idx| b'a' + (idx % 26) as u8).collect();
  let mut out = LocalBufMut::with_cap(64);
  out.put_slice(&src);
  let frozen = out.freeze();
  let copy = frozen.clone();
  let returned = copy.try_into_mut().unwrap_err();
  drop(frozen);
  let mut back = returned.try_into_mut().expect("unique detached block");
  assert_eq!(&*back, src.as_slice());
  assert_eq!(back.cap(), 64);
  back.put_slice(b" tail");
  assert_eq!(back.len(), src.len() + 5);
}

#[test]
fn try_into_mut_offset() {
  let mut out = LocalBufMut::with_cap(64);
  let base = out.as_ptr() as usize;
  out.put_slice(b"0123456789abcdefghijklmn");
  let mut whole = out.freeze();
  let tail = whole.split_off(8);
  drop(whole);
  let mut back = tail.try_into_mut().expect("unique offset block");
  assert_eq!(back.cap(), 56);
  assert_eq!(back.as_ptr() as usize, base + 8);
  assert_eq!(&*back, b"89abcdefghijklmn");
  back.put_slice(&[b'!'; 40]);
  assert_eq!(back.len(), 56);
  assert_eq!(back.cap(), 56);
  assert_eq!(back.remaining_mut(), 0);

  // The view begins inside the payload, so clearing it reclaims the front; the
  // view at the base then already spans the whole payload again.
  back.clear();
  assert_eq!(back.as_ptr() as usize, base);
  assert_eq!(back.cap(), 64);
  back.clear();
  assert_eq!(back.as_ptr() as usize, base);
  assert_eq!(back.cap(), 64);
  back.put_slice(&[b'?'; 64]);
  assert_eq!(back.len(), 64);
}

#[test]
fn headless_freeze_detached_clone() {
  let src: Vec<u8> = (0..96).map(|idx| idx as u8).collect();
  let mut out = LocalBufMut::with_cap(4096);
  let base = out.as_ptr();
  out.put_slice(&src);
  let frozen = out.freeze();
  // The 4 KiB block is adopted, not copied: the view keeps the same address.
  assert_eq!(frozen.as_ptr(), base);
  assert_eq!(frozen.len(), src.len());
  assert_eq!(&*frozen, src.as_slice());
  let clone = frozen.clone();
  assert_eq!(&*clone, src.as_slice());
  drop(frozen);
  // The surviving clone reaches the block after the first view is gone and
  // releases it when the last handle drops.
  assert_eq!(&*clone, src.as_slice());
  drop(clone);
}

#[test]
fn headless_try_into_mut_reclaims_detached() {
  let src = [7u8; 64];
  let mut out = LocalBufMut::with_cap(4096);
  let base = out.as_ptr();
  out.put_slice(&src);
  let mut back = out.freeze().try_into_mut().expect("unique detached block");
  // The header is gone and the block is writable again at its own address.
  assert_eq!(back.as_ptr(), base);
  assert_eq!(back.cap(), 4096);
  assert_eq!(&*back, &src[..]);
  back.put_slice(&[9u8; 16]);
  assert_eq!(back.len(), 80);
  drop(back);
}

#[test]
fn headless_clear_and_grow() {
  let mut out = LocalBufMut::with_cap(64);
  let base = out.as_ptr();
  out.put_slice(b"abcdefgh");
  let head = out.split_to_frozen(3);
  assert_eq!(&*head, b"abc");
  assert_eq!(out.cap(), 61);
  drop(head);
  // With the sibling gone the detached header turns headless and reclaims the
  // front bytes it no longer needs.
  out.clear();
  assert_eq!(out.as_ptr(), base);
  assert_eq!(out.cap(), 64);
  out.put_slice(&[1u8; 64]);
  assert_eq!(out.len(), 64);
  // Growing past the exact size allocates a fresh bare block and frees the old.
  out.reserve(1);
  assert!(out.cap() >= 65);
  assert_eq!(&out[..64], &[1u8; 64][..]);
}

#[test]
fn from_vec_zero_copy_adopt() {
  let data: Vec<u8> = (0..200).map(|idx| idx as u8).collect();
  let mut src = Vec::with_capacity(4096);
  src.extend_from_slice(&data);
  let cap = src.capacity();
  let base = src.as_ptr();
  let buf = LocalBuf::from_vec(src);
  // Adopting the vector keeps its address and capacity.
  assert_eq!(buf.as_ptr(), base);
  assert_eq!(&*buf, data.as_slice());
  let mut back = buf.try_into_mut().expect("unique adopted block");
  assert_eq!(back.as_ptr(), base);
  assert_eq!(back.cap(), cap);
  assert_eq!(&back[..], data.as_slice());
  back.put_slice(b"tail");
  assert_eq!(back.len(), data.len() + 4);

  // Short, empty and exact-size vectors still take their own paths.
  assert_eq!(&*LocalBuf::from_vec(b"tiny".to_vec()), b"tiny");
  assert!(LocalBuf::from_vec(Vec::new()).is_empty());
  assert_eq!(LocalBuf::from_vec(vec![5u8; 32]).len(), 32);
}

#[test]
fn try_into_mut_reject() {
  let inline = LocalBuf::copy_from_slice(b"abc");
  assert!(inline.try_into_mut().is_err());
  let src: &'static [u8] = b"static";
  let fixed = LocalBuf::from_static(src);
  assert!(fixed.try_into_mut().is_err());
}

#[test]
fn buf_io_roundtrip() {
  let expect: Vec<u8> = (0..64).map(|i| i as u8).collect();
  let buf = LocalBuf::copy_from_slice(&expect);
  let base = buf.as_ptr();
  let (raw, head, len) = buf.into_raw();
  assert_eq!(head, base);
  assert_eq!(len, expect.len());
  // SAFETY: the token owns `len` initialized readable bytes at `head`.
  let seen = unsafe { from_raw_parts(head, len) };
  assert_eq!(seen, expect.as_slice());
  // SAFETY: `raw` is the un-restored token of the buffer above.
  let back = unsafe { LocalBuf::from_raw(raw) };
  assert_eq!(&*back, expect.as_slice());

  let src: &'static [u8] = b"static io payload";
  let (raw, head, len) = LocalBuf::from_static(src).into_raw();
  assert_eq!(head, src.as_ptr());
  assert_eq!(len, src.len());
  // SAFETY: `raw` is the un-restored token of the static buffer above.
  let back = unsafe { LocalBuf::from_raw(raw) };
  assert_eq!(&*back, src);
}

#[test]
fn mut_io_roundtrip() {
  let mut out = LocalBufMut::with_cap(8);
  out.put_slice(b"ab");
  let (raw, head, cap) = out.into_raw_mut();
  assert_eq!(cap, 8);
  // SAFETY: the token owns `cap` writable bytes at `head`, and bytes `0..2` are
  // already initialized.
  unsafe { head.add(2).write(b'c') };
  // SAFETY: `raw` is the un-restored token of the buffer above.
  let mut back = unsafe { LocalBufMut::from_raw(raw) };
  assert_eq!(back.buf_cap(), 8);
  // SAFETY: bytes `0..3` are initialized by the write above.
  unsafe { SetLen::set_len(&mut back, 3) };
  assert_eq!(&*back, b"abc");
  assert_eq!(back.as_mut_slice(), b"abc");
}

#[test]
fn raw_orphan_drop() {
  let (raw, ..) = LocalBuf::copy_from_slice(&[9u8; 64]).into_raw();
  drop(raw);
  let (raw, ..) = LocalBufMut::with_cap(64).into_raw_mut();
  drop(raw);
  let (raw, ..) = LocalBufMut::with_cap(64).into_raw();
  drop(raw);
}

#[test]
fn shared_cap_rejects_unrepresentable_layout() {
  assert!(matches!(
    LocalBufMut::try_with_shared_cap(usize::MAX),
    Err(BufError::CapOverflow { cap: usize::MAX })
  ));
  let empty = LocalBufMut::try_with_shared_cap(0).unwrap();
  assert!(empty.freeze().is_empty());
}

#[test]
fn shared_cap_freezes_without_a_second_header_allocation() {
  let mut out = LocalBufMut::try_with_shared_cap(4096).unwrap();
  assert_eq!(out.cap(), 4096);
  out.put_slice(b"shared payload");
  let frozen = out.freeze();
  assert_eq!(&*frozen, b"shared payload");
  let clone = frozen.clone();
  drop(frozen);
  assert_eq!(&*clone, b"shared payload");
}

#[test]
fn shared_cap_recovers_a_unique_block() {
  let mut out = LocalBufMut::with_shared_cap(64);
  out.put_slice(b"abc");
  let frozen = out.freeze();
  let mut back = frozen
    .try_into_mut()
    .expect("the only owner gets the block");
  assert_eq!(back.as_slice(), b"abc");
  back.put_slice(b"def");
  assert_eq!(back.as_slice(), b"abcdef");
}

#[test]
fn try_copy_from_slice_and_try_from_vec_preserve_semantics() {
  let empty = LocalBuf::try_copy_from_slice(b"").expect("empty slice");
  assert!(empty.is_empty());

  let inline = LocalBuf::try_copy_from_slice(b"short-inline").expect("inline slice");
  assert_eq!(inline.as_slice(), b"short-inline");
  assert!(inline.try_into_mut().is_err());

  let shared_src = vec![0x5A_u8; 128];
  let shared = LocalBuf::try_copy_from_slice(&shared_src).expect("shared slice");
  assert_eq!(shared.as_slice(), shared_src.as_slice());
  let mut recovered = shared.try_into_mut().expect("unique shared block");
  recovered.put_slice(b"tail");
  assert_eq!(recovered.len(), 132);

  let inline_vec = LocalBuf::try_from_vec(b"tiny".to_vec()).expect("inline vec");
  assert_eq!(inline_vec.as_slice(), b"tiny");

  let mut raw_vec = Vec::with_capacity(256);
  raw_vec.extend_from_slice(&[0xA5_u8; 64]);
  let ptr_before = raw_vec.as_ptr();
  let adopted = LocalBuf::try_from_vec(raw_vec).expect("adopted vec");
  assert_eq!(adopted.as_ptr(), ptr_before);
  let recovered = adopted.try_into_mut().expect("unique detached vec");
  assert_eq!(recovered.as_ptr(), ptr_before);
  assert_eq!(recovered.cap(), 256);
}
