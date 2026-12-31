//! Compile-time coverage for the consumer-facing facade paths.
//!
//! Application code reaches the driver contract, the slot tables, the
//! deterministic backend and the HTTP wire primitives through `hio` alone.
//! The test names each path and pins the function or trait shape behind it, so
//! a rename or an over-eager `pub(crate)` is a build failure here instead of a
//! downstream break.

#![cfg(all(
  feature = "http2",
  feature = "mock",
  feature = "req",
  feature = "tcp",
  not(miri)
))]

use hio::{
  ErrorKind, MaybeYield, PlatDriver,
  buf::AsyncReadManaged,
  http::{
    h1::{HeadScan, find_colon, find_lf, parse_chunk_size},
    h2::{
      frame::PREFACE,
      hpack::{HpackDecoder, HpackEncoder, HpackField},
    },
  },
  maybe_yield,
  mock::{MockDriver, MockSock},
  need_preempt,
  req::H1Conn,
  slab::{GenSlab, PagedSlab, ReadyKey, Slab},
  sync::AbortGuard,
  tcp::TcpStream,
  r#trait::TcpDriver,
};

/// Shape of the shared HTTP/1 control-byte scanners.
type FindFn = fn(&[u8]) -> Option<usize>;

const _: () = {
  let _: FindFn = find_lf;
  let _: FindFn = find_colon;
  let _ = HpackEncoder::new;
  let _ = HpackDecoder::new;
  let _ = Slab::<u8>::new;
  let _ = GenSlab::<u8>::new;
  let _ = PagedSlab::new;
  let _: fn() -> bool = need_preempt;
  let _ = maybe_yield;
  let _: &[u8] = PREFACE;
  let _ = parse_chunk_size;
  name::<AbortGuard>();
  name::<HeadScan<()>>();
  name::<HpackField>();
  name::<H1Conn<()>>();
  name::<MaybeYield>();
  name::<ReadyKey>();
  name::<MockDriver>();
  name::<MockSock>();
  name::<ErrorKind>();
  bound_managed::<TcpStream>();
  bound_driver::<PlatDriver>();
};

const fn name<T>() {}

const fn bound_managed<T: AsyncReadManaged>() {}

const fn bound_driver<D: TcpDriver>() {}
