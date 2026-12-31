use super::*;

#[test]
fn array_vec_mut_decompose() {
  let buf_li = [
    Vec::with_capacity(4),
    Vec::with_capacity(4),
    Vec::with_capacity(2),
  ];
  let cap_li = [
    buf_li[0].capacity(),
    buf_li[1].capacity(),
    buf_li[2].capacity(),
  ];
  assert_eq!(IoVecBufMut::vec_len(&buf_li), 3);
  assert_eq!(buf_li.total_cap(), cap_li.iter().sum());
  let mut dst_li = [IoSliceMutRaw::EMPTY; 3];
  let (raw, wrote) = buf_li.into_raw_mut_vec(&mut dst_li);
  assert_eq!(wrote, 3);
  assert_eq!(dst_li[0].len, cap_li[0]);
  assert_eq!(dst_li[1].len, cap_li[1]);
  assert_eq!(dst_li[2].len, cap_li[2]);
  // SAFETY: every entry covers the capacity of its live element allocation.
  unsafe {
    copy_nonoverlapping(b"abcd".as_ptr(), dst_li[0].ptr, 4);
    copy_nonoverlapping(b"efg".as_ptr(), dst_li[1].ptr, 3);
  }
  // SAFETY: `raw` came from the matching `into_raw_mut_vec` call.
  let mut buf_li = unsafe { <[Vec<u8>; 3] as IoVecBufMut>::from_raw(raw) };
  // SAFETY: the first seven bytes of the vector were initialized above.
  unsafe { buf_li.set_vec_len(7) };
  assert_eq!(buf_li[0].as_slice(), b"abcd");
  assert_eq!(buf_li[1].as_slice(), b"efg");
  assert!(buf_li[2].is_empty());
  assert_eq!(buf_li.iter().map(Vec::len).sum::<usize>(), 7);
}

#[test]
fn vec_vec_mut_decompose() {
  let buf_li = vec![Vec::with_capacity(2), Vec::with_capacity(3)];
  let mut dst_li = [IoSliceMutRaw::EMPTY; 2];
  let (raw, wrote) = buf_li.into_raw_mut_vec(&mut dst_li);
  assert_eq!(wrote, 2);
  // SAFETY: both entries cover the capacity of their live allocations.
  unsafe {
    copy_nonoverlapping(b"hi".as_ptr(), dst_li[0].ptr, 2);
    copy_nonoverlapping(b"the".as_ptr(), dst_li[1].ptr, 3);
  }
  // SAFETY: `raw` came from the matching `into_raw_mut_vec` call.
  let mut buf_li = unsafe { <Vec<Vec<u8>> as IoVecBufMut>::from_raw(raw) };
  // SAFETY: the five initialized bytes fit the summed capacity of five.
  unsafe { buf_li.set_vec_len(5) };
  assert_eq!(buf_li[0].as_slice(), b"hi");
  assert_eq!(buf_li[1].as_slice(), b"the");
}

#[test]
fn vec_vec_mut_empty_dst() {
  let buf_li = vec![Vec::<u8>::with_capacity(2)];
  let (raw, wrote) = buf_li.into_raw_mut_vec(&mut []);
  assert_eq!(wrote, 0);
  // SAFETY: `raw` came from the matching `into_raw_mut_vec` call.
  let mut buf_li = unsafe { <Vec<Vec<u8>> as IoVecBufMut>::from_raw(raw) };
  // SAFETY: a zero length always fits the summed capacity.
  unsafe { buf_li.set_vec_len(0) };
  assert_eq!(IoVecBufMut::vec_len(&buf_li), 1);
}

#[test]
fn box_slice_of_box_mut_decompose() {
  let buf_li: Box<[Box<[u8]>]> = Vec::new().into_boxed_slice();
  let mut dst_li = [IoSliceMutRaw::EMPTY];
  let (raw, wrote) = buf_li.into_raw_mut_vec(&mut dst_li);
  // An empty box has no element, so no entry is written.
  assert_eq!(wrote, 0);
  assert_eq!(dst_li[0].len, 0);
  // SAFETY: `raw` came from the matching `into_raw_mut_vec` call.
  let mut buf_li = unsafe { <Box<[Box<[u8]>]> as IoVecBufMut>::from_raw(raw) };
  // SAFETY: a zero length is always inside the summed capacity.
  unsafe { buf_li.set_vec_len(0) };
  assert!(buf_li.is_empty());
}

#[test]
fn box_slice_of_box_mut_decompose_full() {
  let buf_li: Box<[Box<[u8]>]> = vec![
    b"aa".to_vec().into_boxed_slice(),
    b"bb".to_vec().into_boxed_slice(),
  ]
  .into_boxed_slice();
  let mut dst_li = [IoSliceMutRaw::EMPTY; 2];
  let (raw, wrote) = buf_li.into_raw_mut_vec(&mut dst_li);
  assert_eq!(wrote, 2);
  // SAFETY: both entries cover the full extent of their live box.
  unsafe { copy_nonoverlapping(b"c".as_ptr(), dst_li[0].ptr, 1) };
  // SAFETY: `raw` came from the matching `into_raw_mut_vec` call.
  let mut buf_li = unsafe { <Box<[Box<[u8]>]> as IoVecBufMut>::from_raw(raw) };
  // SAFETY: the payload bytes were initialized above and fit both slices.
  unsafe { buf_li.set_vec_len(3) };
  // A boxed slice cannot hide its tail, so both slices stay fully visible even
  // though only three bytes were offered.
  assert_eq!(&*buf_li[0], b"ca");
  assert_eq!(&*buf_li[1], b"bb");
}

#[test]
fn set_vec_len_shrinks() {
  let buf_li = [Vec::from(b"abcd"), Vec::from(b"efgh")];
  let mut dst_li = [IoSliceMutRaw::EMPTY; 2];
  let (raw, wrote) = buf_li.into_raw_mut_vec(&mut dst_li);
  assert_eq!(wrote, 2);
  // SAFETY: `raw` came from the matching `into_raw_mut_vec` call.
  let mut buf_li = unsafe { <[Vec<u8>; 2] as IoVecBufMut>::from_raw(raw) };
  assert_eq!(buf_li.iter().map(Vec::len).sum::<usize>(), 8);
  // SAFETY: the first byte is initialized, and every later element is emptied.
  unsafe { buf_li.set_vec_len(1) };
  assert_eq!(buf_li[0].as_slice(), b"a");
  assert!(buf_li[1].is_empty());
  assert_eq!(buf_li.iter().map(Vec::len).sum::<usize>(), 1);
}

#[test]
fn box_slice_mut_write() {
  let mut data: Box<[u8]> = b"seed".to_vec().into_boxed_slice();
  assert_eq!(data.buf_cap(), 4);
  // SAFETY: the view is only measured, never written.
  assert_eq!(unsafe { data.as_uninit() }.len(), 4);
  let head = data.buf_mut_ptr();
  // SAFETY: `head` covers the four writable bytes of the live box.
  unsafe { copy_nonoverlapping(b"read".as_ptr(), head, 4) };
  assert_eq!(data.as_init(), b"read");
  let (raw, head, len) = data.into_raw_mut();
  assert_eq!(len, 4);
  // SAFETY: `head` still covers the four bytes owned by `raw`.
  unsafe { copy_nonoverlapping(b"done".as_ptr(), head, 4) };
  // SAFETY: `raw` came from the matching `into_raw_mut` call.
  let mut data = unsafe { <Box<[u8]> as IoBuf>::from_raw(raw) };
  // SAFETY: the whole boxed slice is initialized and `4` fits it.
  unsafe { data.set_len(4) };
  assert_eq!(data.as_init(), b"done");
}

#[test]
fn vec_vec_mut_truncated_dst() {
  let buf_li = vec![Vec::<u8>::with_capacity(2), Vec::with_capacity(2)];
  let mut dst_li = [IoSliceMutRaw::EMPTY];
  let (raw, wrote) = buf_li.into_raw_mut_vec(&mut dst_li);
  assert_eq!(wrote, 1);
  assert_eq!(dst_li[0].len, 2);
  // SAFETY: `raw` came from the matching `into_raw_mut_vec` call.
  let mut buf_li = unsafe { <Vec<Vec<u8>> as IoVecBufMut>::from_raw(raw) };
  // SAFETY: a zero length fits the summed capacity.
  unsafe { buf_li.set_vec_len(0) };
  assert_eq!(IoVecBufMut::vec_len(&buf_li), 2);
  assert!(buf_li.iter().all(Vec::is_empty));
}

#[test]
fn dst_longer_than_vec() {
  let buf_li = [b"xy".to_vec()];
  let mut dst_li = [IoSliceRaw::EMPTY; 3];
  let (raw, wrote) = buf_li.into_raw_vec(&mut dst_li);
  assert_eq!(wrote, 1);
  assert_eq!(dst_li[0].len, 2);
  // Entries past the vector stay untouched.
  assert!(dst_li[1].ptr.is_null());
  assert_eq!(dst_li[1].len, 0);
  assert!(dst_li[2].ptr.is_null());
  // SAFETY: `raw` came from the matching `into_raw_vec` call.
  let buf_li = unsafe { <[Vec<u8>; 1] as IoVecBuf>::from_raw(raw) };
  assert_eq!(buf_li[0], b"xy");
}

#[test]
fn wide_vec_decompose() {
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(usize::MAX));
  let buf_li = vec![
    WideBuf::new(4, &made, &gone, &budget),
    WideBuf::new(2, &made, &gone, &budget),
  ];
  let mut dst_li = [IoSliceRaw::EMPTY; 2];
  let (raw, wrote) = buf_li.into_raw_vec(&mut dst_li);
  assert_eq!(wrote, 2);
  assert_eq!(dst_li[0].len, 4);
  assert_eq!(dst_li[1].len, 2);
  // SAFETY: every entry covers the live payload of its element.
  assert_eq!(unsafe { from_raw_parts(dst_li[0].ptr, 4) }, [0; 4]);
  // SAFETY: `raw` came from the matching `into_raw_vec` call.
  let buf_li = unsafe { <Vec<WideBuf> as IoVecBuf>::from_raw(raw) };
  assert_eq!(buf_li[1].buf_len(), 2);
  assert_eq!(made.get(), 2);
  assert_eq!(gone.get(), 0);
  drop(buf_li);
  assert_balanced(&made, &gone, 2);
}

#[test]
fn wide_vec_mut_decompose() {
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(usize::MAX));
  let buf_li = vec![
    WideBuf::new(0, &made, &gone, &budget),
    WideBuf::new(0, &made, &gone, &budget),
  ];
  let mut dst_li = [IoSliceMutRaw::EMPTY; 2];
  let (raw, wrote) = buf_li.into_raw_mut_vec(&mut dst_li);
  assert_eq!(wrote, 2);
  // SAFETY: every entry covers the capacity of its live element.
  unsafe { copy_nonoverlapping(b"abcd".as_ptr(), dst_li[0].ptr, 4) };
  // SAFETY: `raw` came from the matching `into_raw_mut_vec` call.
  let mut buf_li = unsafe { <Vec<WideBuf> as IoVecBufMut>::from_raw(raw) };
  // SAFETY: the four bytes written above fit the summed capacity.
  unsafe { buf_li.set_vec_len(4) };
  assert_eq!(buf_li[0].as_init(), b"abcd");
  assert_eq!(buf_li[1].buf_len(), 0);
  drop(buf_li);
  assert_balanced(&made, &gone, 2);
}

#[test]
fn wide_box_decompose() {
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(usize::MAX));
  let buf_li: Box<[WideBuf]> = (0..2)
    .map(|_| WideBuf::new(1, &made, &gone, &budget))
    .collect();
  let mut dst_li = [IoSliceRaw::EMPTY; 2];
  let (raw, wrote) = buf_li.into_raw_vec(&mut dst_li);
  assert_eq!(wrote, 2);
  // SAFETY: `raw` came from the matching `into_raw_vec` call.
  let buf_li = unsafe { <Box<[WideBuf]> as IoVecBuf>::from_raw(raw) };
  assert_eq!(buf_li.len(), 2);
  drop(buf_li);
  assert_balanced(&made, &gone, 2);
}

#[test]
fn wide_array_mut_decompose() {
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(usize::MAX));
  let buf_li: [WideBuf; 2] = from_fn(|_| WideBuf::new(0, &made, &gone, &budget));
  let mut dst_li = [IoSliceMutRaw::EMPTY; 2];
  let (raw, wrote) = buf_li.into_raw_mut_vec(&mut dst_li);
  assert_eq!(wrote, 2);
  // SAFETY: `raw` came from the matching `into_raw_mut_vec` call.
  let buf_li = unsafe { <[WideBuf; 2] as IoVecBufMut>::from_raw(raw) };
  drop(buf_li);
  assert_balanced(&made, &gone, 2);
}

#[test]
fn panic_restore_same_layout_read() {
  // Array token table.
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let arr: [TrackBuf; 3] = from_fn(|_| TrackBuf::new(&made, &gone, &budget));
  assert!(into_raw_panic(arr));
  assert_balanced(&made, &gone, 3);

  // Vector rewritten in place.
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let buf_li: Vec<TrackBuf> = (0..3)
    .map(|_| TrackBuf::new(&made, &gone, &budget))
    .collect();
  assert!(into_raw_panic(buf_li));
  assert_balanced(&made, &gone, 3);

  // Boxed slice rewritten in place.
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let buf_li: Box<[TrackBuf]> = (0..3)
    .map(|_| TrackBuf::new(&made, &gone, &budget))
    .collect();
  assert!(into_raw_panic(buf_li));
  assert_balanced(&made, &gone, 3);
}

#[test]
fn panic_restore_same_layout_write() {
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let arr: [TrackBuf; 3] = from_fn(|_| TrackBuf::new(&made, &gone, &budget));
  assert!(into_raw_mut_panic(arr));
  assert_balanced(&made, &gone, 3);

  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let buf_li: Vec<TrackBuf> = (0..3)
    .map(|_| TrackBuf::new(&made, &gone, &budget))
    .collect();
  assert!(into_raw_mut_panic(buf_li));
  assert_balanced(&made, &gone, 3);

  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let buf_li: Box<[TrackBuf]> = (0..3)
    .map(|_| TrackBuf::new(&made, &gone, &budget))
    .collect();
  assert!(into_raw_mut_panic(buf_li));
  assert_balanced(&made, &gone, 3);
}

#[test]
fn panic_restore_wide_layout_read() {
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let arr: [WideBuf; 3] = from_fn(|_| WideBuf::new(0, &made, &gone, &budget));
  assert!(into_raw_panic(arr));
  assert_balanced(&made, &gone, 3);

  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let buf_li: Vec<WideBuf> = (0..3)
    .map(|_| WideBuf::new(0, &made, &gone, &budget))
    .collect();
  assert!(into_raw_panic(buf_li));
  assert_balanced(&made, &gone, 3);

  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let buf_li: Box<[WideBuf]> = (0..3)
    .map(|_| WideBuf::new(0, &made, &gone, &budget))
    .collect();
  assert!(into_raw_panic(buf_li));
  assert_balanced(&made, &gone, 3);
}

#[test]
fn panic_restore_wide_layout_write() {
  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let arr: [WideBuf; 3] = from_fn(|_| WideBuf::new(0, &made, &gone, &budget));
  assert!(into_raw_mut_panic(arr));
  assert_balanced(&made, &gone, 3);

  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let buf_li: Vec<WideBuf> = (0..3)
    .map(|_| WideBuf::new(0, &made, &gone, &budget))
    .collect();
  assert!(into_raw_mut_panic(buf_li));
  assert_balanced(&made, &gone, 3);

  let (made, gone) = count_new();
  let budget = Rc::new(Cell::new(1));
  let buf_li: Box<[WideBuf]> = (0..3)
    .map(|_| WideBuf::new(0, &made, &gone, &budget))
    .collect();
  assert!(into_raw_mut_panic(buf_li));
  assert_balanced(&made, &gone, 3);
}

/// Address used for a slot whose metadata was not reported.
const NO_ADDR: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));

/// Metadata of a slot that was not reported.
const ZERO_META: UdpPktMeta = UdpPktMeta {
  addr: NO_ADDR,
  len: 0,
  gso_seg: 0,
  ecn: 0,
  truncated: false,
};

/// Fixed send batch backed by an array of read buffers.
struct SendBatch<const N: usize> {
  buf_li: [Vec<u8>; N],
  addr_li: [SocketAddr; N],
}

impl<const N: usize> SendBatch<N> {
  fn new(payload_li: [&[u8]; N], addr_li: [SocketAddr; N]) -> Self {
    Self {
      buf_li: payload_li.map(<[u8]>::to_vec),
      addr_li,
    }
  }
}

// SAFETY: the batch delegates datagram decomposition to the array scatter path,
// which keeps every owner token alive in `Raw`, and both destination slices are
// truncated to the same entry count.
unsafe impl<const N: usize> UdpBatch for SendBatch<N> {
  type Raw = <[Vec<u8>; N] as IoVecBuf>::Raw;

  fn batch_len(&self) -> usize {
    N
  }

  fn batch_cap(&self) -> usize {
    N
  }

  fn into_raw_batch(
    self,
    slice_li: &mut [IoSliceRaw],
    addr_li: &mut [SocketAddr],
  ) -> (Self::Raw, usize) {
    let wrote = N.min(slice_li.len()).min(addr_li.len());
    let (raw, _) = IoVecBuf::into_raw_vec(self.buf_li, &mut slice_li[..wrote]);
    for (dst, src) in addr_li[..wrote].iter_mut().zip(self.addr_li) {
      *dst = src;
    }
    (raw, wrote)
  }

  unsafe fn from_raw_batch(raw: Self::Raw) -> Self {
    Self {
      // SAFETY: forwarded from this method's contract.
      buf_li: unsafe { <[Vec<u8>; N] as IoVecBuf>::from_raw(raw) },
      addr_li: [NO_ADDR; N],
    }
  }
}

/// Capacity of one receive slot.
const RECV_CAP: usize = 32;

/// Fixed receive batch backed by an array of write buffers.
struct RecvBatch<const N: usize> {
  buf_li: [Vec<u8>; N],
  meta_li: [UdpPktMeta; N],
}

impl<const N: usize> RecvBatch<N> {
  fn new() -> Self {
    Self {
      buf_li: from_fn(|_| Vec::with_capacity(RECV_CAP)),
      meta_li: [ZERO_META; N],
    }
  }
}

// SAFETY: the batch delegates datagram decomposition to the array write path,
// and `set_batch_len` applies at most one metadata entry per live slot, keeping
// `batch_len` unchanged.
unsafe impl<const N: usize> UdpBatchMut for RecvBatch<N> {
  type Raw = <[Vec<u8>; N] as IoVecBufMut>::Raw;

  fn batch_len(&self) -> usize {
    N
  }

  fn batch_cap(&self) -> usize {
    N
  }

  fn into_raw_mut_batch(self, slice_li: &mut [IoSliceMutRaw]) -> (Self::Raw, usize) {
    let wrote = N.min(slice_li.len());
    let (raw, _) = IoVecBufMut::into_raw_mut_vec(self.buf_li, &mut slice_li[..wrote]);
    (raw, wrote)
  }

  unsafe fn from_raw_mut_batch(raw: Self::Raw) -> Self {
    Self {
      // SAFETY: forwarded from this method's contract.
      buf_li: unsafe { <[Vec<u8>; N] as IoVecBufMut>::from_raw(raw) },
      meta_li: [ZERO_META; N],
    }
  }

  unsafe fn set_batch_len(&mut self, meta_li: &[UdpPktMeta]) {
    for (slot, meta) in meta_li.iter().enumerate() {
      // SAFETY: the caller guarantees `meta.len` fits the slot capacity and
      // that every byte below it is initialized.
      unsafe { self.buf_li[slot].set_len(meta.len) };
      self.meta_li[slot] = *meta;
    }
    for (buf, meta) in self
      .buf_li
      .iter_mut()
      .zip(&mut self.meta_li)
      .skip(meta_li.len())
    {
      // SAFETY: a zero length always fits the slot capacity.
      unsafe { buf.set_len(0) };
      *meta = ZERO_META;
    }
  }
}

// `ecn` must fit in the existing tail padding.
assert_size!(UdpPktMeta, 48);

#[test]
fn udp_batch_decompose() {
  let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 53));
  let batch = SendBatch::<2>::new([&b"one"[..], &b"two!"[..]], [addr, addr]);
  assert_eq!(UdpBatch::batch_len(&batch), 2);
  assert_eq!(batch.batch_cap(), 2);
  let mut slice_li = [IoSliceRaw::EMPTY; 2];
  let mut addr_li = [NO_ADDR; 2];
  let (raw, wrote) = batch.into_raw_batch(&mut slice_li, &mut addr_li);
  assert_eq!(wrote, 2);
  assert_eq!(addr_li[0], addr);
  // SAFETY: the entry stays valid while `raw` owns the datagram allocations.
  let first = unsafe { from_raw_parts(slice_li[0].ptr, slice_li[0].len) };
  assert_eq!(first, b"one");
  // SAFETY: the second entry stays valid for the same reason.
  let second = unsafe { from_raw_parts(slice_li[1].ptr, slice_li[1].len) };
  assert_eq!(second, b"two!");
  // SAFETY: `raw` came from the matching `into_raw_batch` call.
  let batch = unsafe { <SendBatch<2> as UdpBatch>::from_raw_batch(raw) };
  assert_eq!(batch.buf_li[1], b"two!");
}

#[test]
fn udp_batch_truncates_table() {
  let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 53));
  let batch = SendBatch::<3>::new([&b"a"[..], &b"bb"[..], &b"ccc"[..]], [addr, addr, addr]);
  let mut slice_li = [IoSliceRaw::EMPTY; 3];
  let mut addr_li = [NO_ADDR];
  let (raw, wrote) = batch.into_raw_batch(&mut slice_li, &mut addr_li);
  // The shortest destination slice caps the batch at one entry.
  assert_eq!(wrote, 1);
  assert_eq!(addr_li[0], addr);
  // Entries past the reported count stay untouched.
  assert!(slice_li[1].ptr.is_null());
  assert!(slice_li[2].ptr.is_null());
  // SAFETY: `raw` came from the matching `into_raw_batch` call.
  let batch = unsafe { <SendBatch<3> as UdpBatch>::from_raw_batch(raw) };
  assert_eq!(batch.buf_li[2], b"ccc");
}

#[test]
fn udp_batch_empty_addr_table() {
  let batch = SendBatch::<2>::new([&b"a"[..], &b"bb"[..]], [NO_ADDR; 2]);
  let mut slice_li = [IoSliceRaw::EMPTY; 2];
  let (raw, wrote) = batch.into_raw_batch(&mut slice_li, &mut []);
  assert_eq!(wrote, 0);
  assert!(slice_li[0].ptr.is_null());
  // SAFETY: `raw` came from the matching `into_raw_batch` call.
  let _ = unsafe { <SendBatch<2> as UdpBatch>::from_raw_batch(raw) };
}

#[test]
fn udp_batch_mut_round_trip() {
  let batch = RecvBatch::<3>::new();
  let mut slice_li = [IoSliceMutRaw::EMPTY; 3];
  let (raw, wrote) = batch.into_raw_mut_batch(&mut slice_li);
  assert_eq!(wrote, 3);
  assert_eq!(slice_li[0].len, RECV_CAP);
  // SAFETY: every entry covers the capacity of its live slot.
  unsafe {
    copy_nonoverlapping(b"ab".as_ptr(), slice_li[0].ptr, 2);
    copy_nonoverlapping(b"cde".as_ptr(), slice_li[1].ptr, 3);
  }
  // SAFETY: `raw` came from the matching `into_raw_mut_batch` call.
  let mut batch = unsafe { <RecvBatch<3> as UdpBatchMut>::from_raw_mut_batch(raw) };
  let addr0 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 7));
  let meta_li = [
    UdpPktMeta {
      addr: addr0,
      len: 2,
      gso_seg: 1400,
      ecn: 1,
      truncated: false,
    },
    UdpPktMeta {
      addr: addr0,
      len: 3,
      gso_seg: 0,
      ecn: 3,
      truncated: false,
    },
  ];
  // SAFETY: the payload bytes up to each reported length were written above.
  unsafe { batch.set_batch_len(&meta_li) };
  // The metadata never shrinks the batch itself.
  assert_eq!(batch.batch_len(), 3);
  assert_eq!(batch.buf_li[0].as_slice(), b"ab");
  assert_eq!(batch.buf_li[1].as_slice(), b"cde");
  assert!(batch.buf_li[2].is_empty());
  assert_eq!(batch.meta_li[0].ecn, 1);
  assert_eq!(batch.meta_li[0].gso_seg, 1400);
  assert_eq!(batch.meta_li[1].ecn, 3);
  assert_eq!(batch.meta_li[2], ZERO_META);
}

#[test]
fn udp_batch_mut_truncates_table() {
  let batch = RecvBatch::<3>::new();
  let mut slice_li = [IoSliceMutRaw::EMPTY];
  let (raw, wrote) = batch.into_raw_mut_batch(&mut slice_li);
  assert_eq!(wrote, 1);
  assert_eq!(slice_li[0].len, RECV_CAP);
  // SAFETY: `raw` came from the matching `into_raw_mut_batch` call.
  let mut batch = unsafe { <RecvBatch<3> as UdpBatchMut>::from_raw_mut_batch(raw) };
  // SAFETY: a zero length always fits the slot capacity.
  unsafe { batch.set_batch_len(&[]) };
  assert_eq!(batch.batch_len(), 3);
  assert!(batch.buf_li.iter().all(Vec::is_empty));
  assert!(batch.meta_li.iter().all(|meta| *meta == ZERO_META));

  let batch = RecvBatch::<2>::new();
  let (raw, wrote) = batch.into_raw_mut_batch(&mut []);
  assert_eq!(wrote, 0);
  // SAFETY: `raw` came from the matching `into_raw_mut_batch` call.
  let _ = unsafe { <RecvBatch<2> as UdpBatchMut>::from_raw_mut_batch(raw) };
}
