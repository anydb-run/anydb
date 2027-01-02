//! Allocation gate verifying zero heap allocations during hot-path RESP command
//! decoding, command table lookup, and reply serialization (`VK2_01`).

use core::cell::Cell;
use std::alloc::{GlobalAlloc, Layout, System};

use anydb_valkey_proto::{
  CmdArgLi, RequestCursor, RequestDecoder, RespFrame, RespVersion, command_spec, put_bulk,
  put_integer, put_ok, put_reply_frame_limited,
};
use hio_buf::LocalBufMut;

thread_local! {
  static TRACK_ALLOCS: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

fn record_alloc() {
  let Ok(true) = TRACK_ALLOCS.try_with(Cell::get) else {
    return;
  };
  let Ok(()) = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get().saturating_add(1))) else {
    return;
  };
}

fn measure_allocs(f: impl FnOnce()) -> usize {
  ALLOC_CNT.with(|cnt| cnt.set(0));
  TRACK_ALLOCS.with(|track| track.set(true));
  f();
  TRACK_ALLOCS.with(|track| track.set(false));
  ALLOC_CNT.with(Cell::get)
}

struct CountingAlloc;

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

// SAFETY: Delegates all allocations directly to `System` and counts allocations thread-locally when armed.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_alloc();
    // SAFETY: Caller upholds `GlobalAlloc::alloc` layout invariants; forwarded directly to `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: Caller upholds `GlobalAlloc::dealloc` invariants for pointers allocated via `System`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record_alloc();
    // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` layout invariants; forwarded directly to `System`.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_alloc();
    // SAFETY: Caller upholds `GlobalAlloc::realloc` invariants; forwarded directly to `System`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[test]
fn hot_path_pipeline_decode_lookup_and_reply_encode_make_zero_allocations() {
  let batch = concat!(
    "*3\r\n$3\r\nSET\r\n$5\r\nk:hot\r\n$5\r\nv:hot\r\n",
    "*2\r\n$4\r\nINCR\r\n$5\r\nc:hot\r\n",
    "*2\r\n$3\r\nDEL\r\n$5\r\nk:hot\r\n",
    "*2\r\n$6\r\nEXISTS\r\n$5\r\nk:hot\r\n",
    "*2\r\n$3\r\nTTL\r\n$5\r\nk:hot\r\n",
    "*3\r\n$4\r\nHGET\r\n$5\r\nh:hot\r\n$1\r\nf\r\n",
  )
  .as_bytes();

  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();
  let mut reply_buf = LocalBufMut::with_cap(1024);

  // Warm once so thread-local cells and buffers are initialized.
  let mut warm_dec = RequestDecoder::new(batch);
  while warm_dec.next_cmd_into(&mut cursor, &mut cmd).unwrap() {
    assert!(command_spec(cmd.name().unwrap()).is_some());
  }
  put_reply_frame_limited(
    &mut reply_buf,
    &RespFrame::Simple(b"OK"),
    RespVersion::Resp3,
    usize::MAX,
  )
  .unwrap();
  reply_buf.clear();

  let allocs = measure_allocs(|| {
    for _ in 0..32 {
      for version in [RespVersion::Resp2, RespVersion::Resp3] {
        let mut dec = RequestDecoder::new(batch);
        let mut seen = 0usize;
        while dec.next_cmd_into(&mut cursor, &mut cmd).unwrap() {
          let name = cmd.name().unwrap();
          let spec = command_spec(name).unwrap();
          match spec.name {
            b"SET" => put_ok(&mut reply_buf).unwrap(),
            b"INCR" | b"DEL" | b"EXISTS" | b"TTL" => put_integer(&mut reply_buf, 1).unwrap(),
            b"HGET" => put_bulk(&mut reply_buf, Some(b"val")).unwrap(),
            _ => panic!("unexpected hot-path command"),
          }
          put_reply_frame_limited(&mut reply_buf, &RespFrame::Null, version, usize::MAX).unwrap();
          seen += 1;
        }
        assert_eq!(seen, 6);
        assert_eq!(dec.position(), batch.len());
        reply_buf.clear();
      }
    }
  });

  assert_eq!(
    allocs, 0,
    "expected 0 heap allocations in hot-path proto decode + lookup + reply encode, got {allocs}"
  );
}
