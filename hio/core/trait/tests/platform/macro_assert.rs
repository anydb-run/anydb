//! Compile-time layout assertion macro.

use hio_trait::{assert_align, assert_size};

/// Layout pinned by the single-core in-flight slot table.
#[repr(C)]
struct InFlightSlot {
  state: u32,
  data: [u8; 60],
}

/// Authentication cache entry whose layout may shrink but never grow.
#[repr(C)]
struct SmolAuth {
  tag: u64,
  key: [u8; 16],
}

/// Namespace used to prove the upper bound splits a qualified type on `<=`.
mod inner {
  /// Generic pair whose size is checked from outside the module.
  #[repr(C)]
  pub struct Pair<T> {
    pub first: T,
    pub second: T,
  }
}

// Layout drift fails the build instead of silently inflating the hot table.
assert_size!(InFlightSlot, 64);
assert_align!(InFlightSlot, 4);
// The upper bound forbids growth while leaving room for a smaller future layout.
assert_size!(SmolAuth <= 24);

// Exercise both literal and upper-bound forms inside a block.
const _: () = {
  assert_size!(InFlightSlot, 64);
  assert_align!(InFlightSlot, 4);
  assert_size!(SmolAuth <= 24);
  // `u64` is 8 bytes on every target, but its alignment is only 4 bytes on i686.
  assert_size!(u64, 8);
  assert_size!(u16 <= 24);
  // The upper bound munches tokens, so qualified, generic and array types work.
  assert_size!(inner::Pair<u64> <= 16);
  assert_size!([u8; 24] <= 24);
  assert_align!(u32, 4);
};
