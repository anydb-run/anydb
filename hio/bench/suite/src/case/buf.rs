//! Buffer allocation, handle clone, view split and fill scenarios.
//!
//! Measures the implemented `hio_buf` types against `Vec` and `bytes`:
//! allocation and release at four size points, the cheap handle clone, the
//! cheap range view and the write path into a reused buffer.

use std::hint::black_box;

#[cfg(feature = "bench-bytes")]
use bytes::BufMut;
use hio_buf::{AlignedBuf, BufPool, LocalBuf, LocalBufMut};

use crate::{
  Registry, RowMeta,
  base::{SyncCase, Work},
  lib_meta::META_HIO_BUF,
};

/// `Vec` allocation baseline rows.
const META_VEC: RowMeta = RowMeta::new("std", "std", 0, "none", false);
/// `bytes` allocation rows.
#[cfg(feature = "bench-bytes")]
const META_BYTES: RowMeta = RowMeta::new("bytes 1.12", "bench-bytes", 0, "none", false);
/// Size points of the alloc scene as `tag, byte` pairs.
const SIZE_LI: [(&str, usize); 4] = [("64b", 64), ("4k", 4096), ("64k", 65536), ("1m", 1 << 20)];
/// Allocation scene ids, aligned with [`SIZE_LI`].
const SCENE_ALLOC: [&str; 4] = [
  "buf/alloc_free_64b",
  "buf/alloc_free_4k",
  "buf/alloc_free_64k",
  "buf/alloc_free_1m",
];
/// Pool scene ids, aligned with [`SIZE_LI`].
const SCENE_POOL: [&str; 4] = ["buf/pool_64b", "buf/pool_4k", "buf/pool_64k", "buf/pool_1m"];
/// Payload size of the clone, view and fill scenes.
const PAYLOAD: usize = 4096;
/// View window offset of the split scene.
const SPLIT_AT: usize = 1024;

/// `Vec<u8>` allocation baseline.
struct VecAlloc(usize);

impl SyncCase for VecAlloc {
  const NAME: &'static str = "vec";
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      black_box(Vec::<u8>::with_capacity(black_box(self.0)));
    }
    iter
  }
}

/// `bytes::BytesMut` allocation.
#[cfg(feature = "bench-bytes")]
struct BytesAlloc(usize);

#[cfg(feature = "bench-bytes")]
impl SyncCase for BytesAlloc {
  const NAME: &'static str = "bytes";
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      black_box(bytes::BytesMut::with_capacity(black_box(self.0)));
    }
    iter
  }
}

/// `hio_buf::LocalBufMut` allocation.
struct LocalAlloc(usize);

impl SyncCase for LocalAlloc {
  const NAME: &'static str = "hio-local";
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      black_box(LocalBufMut::with_cap(black_box(self.0)));
    }
    iter
  }
}

/// `hio_buf::BufPool` block checkout with the drop returning it to the pool.
struct PoolAlloc(BufPool, usize);

impl SyncCase for PoolAlloc {
  const NAME: &'static str = "hio-pool";
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      drop(black_box(self.0.alloc_for(black_box(self.1))));
    }
    iter
  }
}

/// `hio_buf::AlignedBuf` allocation with page alignment.
struct AlignedAlloc(usize);

impl SyncCase for AlignedAlloc {
  const NAME: &'static str = "hio-aligned";
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      black_box(AlignedBuf::with_cap(black_box(self.0)));
    }
    iter
  }
}

/// Deep `Vec` clone baseline of the handle scene.
struct VecClone(Vec<u8>);

impl SyncCase for VecClone {
  const NAME: &'static str = "vec";
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      drop(black_box(self.0.clone()));
    }
    iter * u64::try_from(self.0.len()).unwrap_or(u64::MAX)
  }
}

/// `bytes::Bytes` handle clone, one reference count bump.
#[cfg(feature = "bench-bytes")]
struct BytesClone(bytes::Bytes);

#[cfg(feature = "bench-bytes")]
impl SyncCase for BytesClone {
  const NAME: &'static str = "bytes";
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      drop(black_box(self.0.clone()));
    }
    iter
  }
}

/// `hio_buf::LocalBuf` window clone, one cell reference count bump.
struct LocalClone(LocalBuf);

impl SyncCase for LocalClone {
  const NAME: &'static str = "hio-local";
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      drop(black_box(self.0.clone()));
    }
    iter
  }
}

/// `bytes::Bytes` range view.
#[cfg(feature = "bench-bytes")]
struct BytesSplit(bytes::Bytes);

#[cfg(feature = "bench-bytes")]
impl SyncCase for BytesSplit {
  const NAME: &'static str = "bytes";
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      drop(black_box(self.0.slice(SPLIT_AT..PAYLOAD)));
    }
    iter
  }
}

/// `hio_buf::LocalBuf` range view.
struct LocalSplit(LocalBuf);

impl SyncCase for LocalSplit {
  const NAME: &'static str = "hio-local";
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      drop(black_box(self.0.slice(SPLIT_AT..PAYLOAD)));
    }
    iter
  }
}

/// Fill payload reused by every fill case.
const FILL_SRC: [u8; PAYLOAD] = [7; PAYLOAD];

/// `Vec` clear plus extend fill.
struct VecFill(Vec<u8>);

impl SyncCase for VecFill {
  const NAME: &'static str = "vec";
  fn prep(&mut self) {
    self.0.clear();
    self.0.reserve(PAYLOAD);
  }
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      self.0.clear();
      self.0.extend_from_slice(&FILL_SRC);
      black_box(&self.0[..]);
    }
    iter * u64::try_from(PAYLOAD).unwrap_or(u64::MAX)
  }
}

/// `bytes::BytesMut` clear plus put fill.
#[cfg(feature = "bench-bytes")]
struct BytesFill(bytes::BytesMut);

#[cfg(feature = "bench-bytes")]
impl SyncCase for BytesFill {
  const NAME: &'static str = "bytes";
  fn prep(&mut self) {
    self.0.clear();
    self.0.reserve(PAYLOAD);
  }
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      self.0.clear();
      self.0.put_slice(&FILL_SRC);
      black_box(&self.0[..]);
    }
    iter * u64::try_from(PAYLOAD).unwrap_or(u64::MAX)
  }
}

/// `hio_buf::LocalBufMut` clear plus put fill.
struct LocalFill(LocalBufMut);

impl SyncCase for LocalFill {
  const NAME: &'static str = "hio-local";
  fn prep(&mut self) {
    self.0.clear();
    self.0.reserve(PAYLOAD);
  }
  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      self.0.clear();
      self.0.put_slice(&FILL_SRC);
      black_box(&self.0[..]);
    }
    iter * u64::try_from(PAYLOAD).unwrap_or(u64::MAX)
  }
}

/// Payload for the clone and view scenes.
fn payload() -> Vec<u8> {
  vec![0x5a; PAYLOAD]
}

/// Registers the buffer scenes.
pub fn reg(reg: &mut Registry) {
  for (idx, (_tag, size)) in SIZE_LI.into_iter().enumerate() {
    let unit = vec![("size", size as u64)];
    let scene = SCENE_ALLOC[idx];
    // A pool hit reuses a block instead of allocating, so it is not comparable
    // with the allocator rows and gets its own hio-only baseline scene.
    let pool_scene = SCENE_POOL[idx];
    // Allocation, release and a pool hit move no bytes: the size is the block
    // the allocator picks, not memory that is read or written. Registering the
    // rows as `Work::Byte` would multiply it by `ops_s` and print a terabyte
    // rate that no allocator can reach, so they report operations only.
    reg.set_meta(META_VEC);
    reg.sync(scene, Work::Op, unit.clone(), || VecAlloc(size));
    #[cfg(feature = "bench-bytes")]
    {
      reg.set_meta(META_BYTES);
      reg.sync(scene, Work::Op, unit.clone(), || BytesAlloc(size));
    }
    reg.set_meta(META_HIO_BUF);
    reg.sync(scene, Work::Op, unit.clone(), || LocalAlloc(size));
    reg.sync(pool_scene, Work::Op, unit.clone(), || {
      PoolAlloc(BufPool::new(), size)
    });
    reg.sync(scene, Work::Op, unit, || AlignedAlloc(size));
  }

  let unit = vec![("size", PAYLOAD as u64)];
  reg.set_meta(META_VEC);
  reg.sync("buf/clone_handle", Work::Byte, unit.clone(), || {
    VecClone(payload())
  });
  // `bytes` and `hio_buf` clone a handle, a refcount bump that copies nothing,
  // while `Vec` copies the payload; only the copying row reports a byte rate.
  // Both `buf/clone_handle` and `buf/split_view` below stay handle-only because
  // `PAYLOAD` exceeds the inline capacity of `LocalBuf`, so the hio rows never
  // fall back to copying. Lowering `PAYLOAD` under that cap would make the
  // `Work::Op` tag below wrong.
  #[cfg(feature = "bench-bytes")]
  {
    reg.set_meta(META_BYTES);
    reg.sync("buf/clone_handle", Work::Op, unit.clone(), || {
      BytesClone(bytes::Bytes::from(payload()))
    });
  }
  reg.set_meta(META_HIO_BUF);
  reg.sync("buf/clone_handle", Work::Op, unit, || {
    LocalClone(LocalBuf::copy_from_slice(&payload()))
  });

  // A view split produces two ranges over the same buffer, moving no bytes.
  let unit = vec![("size", (PAYLOAD - SPLIT_AT) as u64)];
  #[cfg(feature = "bench-bytes")]
  {
    reg.set_meta(META_BYTES);
    reg.sync("buf/split_view", Work::Op, unit.clone(), || {
      BytesSplit(bytes::Bytes::from(payload()))
    });
  }
  reg.set_meta(META_HIO_BUF);
  reg.sync("buf/split_view", Work::Op, unit, || {
    LocalSplit(LocalBuf::copy_from_slice(&payload()))
  });

  let unit = vec![("size", PAYLOAD as u64)];
  reg.set_meta(META_VEC);
  reg.sync("buf/fill", Work::Byte, unit.clone(), || {
    VecFill(Vec::with_capacity(PAYLOAD))
  });
  #[cfg(feature = "bench-bytes")]
  {
    reg.set_meta(META_BYTES);
    reg.sync("buf/fill", Work::Byte, unit.clone(), || {
      BytesFill(bytes::BytesMut::with_capacity(PAYLOAD))
    });
  }
  reg.set_meta(META_HIO_BUF);
  reg.sync("buf/fill", Work::Byte, unit, || {
    LocalFill(LocalBufMut::with_cap(PAYLOAD))
  });
  reg.set_meta(RowMeta::default());
}
