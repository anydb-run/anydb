//! Fixed-width integer codec and sliding consumption for [`LocalBufMut`].
//!
//! Every encoder appends the native `to_be_bytes` / `to_le_bytes` image through
//! [`LocalBufMut::put_slice`], so a codec call adds no allocation of its own.
//! Every decoder reads from a byte offset into the visible prefix without
//! consuming it, which lets a parser peek a header and then slide the buffer
//! with [`LocalBufMut::advance`] or reclaim the consumed front with
//! [`LocalBufMut::compact`] without copying into a fresh block.

use core::ptr::{self, copy_nonoverlapping};

use super::LocalBufMut;

impl LocalBufMut {
  /// Consumes the first `n` visible bytes without copying or allocating.
  ///
  /// The visible prefix moves forward inside the same block, so the remaining
  /// bytes keep their addresses and the writable tail keeps its capacity.
  /// Returns `false` and leaves the value untouched when `n` exceeds the visible
  /// length.
  #[inline]
  pub fn advance(&mut self, n: usize) -> bool {
    if n > self.len {
      return false;
    }
    if n == 0 {
      return true;
    }
    // SAFETY: `n <= len <= cap`, so the advanced pointer stays inside the block
    // this value owns.
    self.ptr = unsafe { self.ptr.add(n) };
    self.len -= n;
    self.cap -= n;
    true
  }

  /// Moves the visible prefix back to the front of its block.
  ///
  /// The prefix is copied inside the existing block, so compacting never
  /// allocates. Returns the number of front bytes reclaimed, which become free
  /// space for the next append, `Some(0)` when the prefix already starts at the
  /// block head, or `None` when the value holds no block or another owner still
  /// shares it.
  #[inline]
  pub fn compact(&mut self) -> Option<usize> {
    let (base, total_cap) = self.reclaim_block()?;
    let front = total_cap - self.cap;
    if front == 0 {
      return Some(0);
    }
    if self.len > 0 && self.ptr != base {
      // SAFETY: both ranges lie in the same block, and `copy` accepts the
      // overlap between the prefix and the front it moves into.
      unsafe { ptr::copy(self.ptr.as_ptr(), base.as_ptr(), self.len) };
    }
    self.ptr = base;
    self.cap = total_cap;
    Some(front)
  }

  /// Appends `value` in big-endian order.
  #[inline]
  pub fn put_u16_be(&mut self, value: u16) {
    self.put_slice(&value.to_be_bytes());
  }

  /// Appends `value` in little-endian order.
  #[inline]
  pub fn put_u16_le(&mut self, value: u16) {
    self.put_slice(&value.to_le_bytes());
  }

  /// Appends `value` in big-endian order.
  #[inline]
  pub fn put_u32_be(&mut self, value: u32) {
    self.put_slice(&value.to_be_bytes());
  }

  /// Appends `value` in little-endian order.
  #[inline]
  pub fn put_u32_le(&mut self, value: u32) {
    self.put_slice(&value.to_le_bytes());
  }

  /// Appends `value` in big-endian order.
  #[inline]
  pub fn put_u64_be(&mut self, value: u64) {
    self.put_slice(&value.to_be_bytes());
  }

  /// Appends `value` in little-endian order.
  #[inline]
  pub fn put_u64_le(&mut self, value: u64) {
    self.put_slice(&value.to_le_bytes());
  }

  /// Appends `value` in big-endian order.
  #[inline]
  pub fn put_i16_be(&mut self, value: i16) {
    self.put_slice(&value.to_be_bytes());
  }

  /// Appends `value` in little-endian order.
  #[inline]
  pub fn put_i16_le(&mut self, value: i16) {
    self.put_slice(&value.to_le_bytes());
  }

  /// Appends `value` in big-endian order.
  #[inline]
  pub fn put_i32_be(&mut self, value: i32) {
    self.put_slice(&value.to_be_bytes());
  }

  /// Appends `value` in little-endian order.
  #[inline]
  pub fn put_i32_le(&mut self, value: i32) {
    self.put_slice(&value.to_le_bytes());
  }

  /// Appends `value` in big-endian order.
  #[inline]
  pub fn put_i64_be(&mut self, value: i64) {
    self.put_slice(&value.to_be_bytes());
  }

  /// Appends `value` in little-endian order.
  #[inline]
  pub fn put_i64_le(&mut self, value: i64) {
    self.put_slice(&value.to_le_bytes());
  }

  /// Copies `N` bytes at `off` into `out`, or returns `false` when the read
  /// would leave the visible prefix.
  #[inline]
  fn peek<const N: usize>(&self, off: usize, out: &mut [u8; N]) -> bool {
    let Some(end) = off.checked_add(N) else {
      return false;
    };
    if end > self.len {
      return false;
    }
    // SAFETY: `off..end` lies inside the visible initialized prefix this value
    // owns, and `out` holds exactly `N` bytes.
    unsafe { copy_nonoverlapping(self.ptr.as_ptr().add(off), out.as_mut_ptr(), N) };
    true
  }

  /// Reads the byte at `off`, or `None` when it is past the visible prefix.
  #[inline]
  pub fn get_u8(&self, off: usize) -> Option<u8> {
    let mut out = [0u8; 1];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(out[0])
  }

  /// Reads a big-endian `u16` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_u16_be(&self, off: usize) -> Option<u16> {
    let mut out = [0u8; 2];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(u16::from_be_bytes(out))
  }

  /// Reads a little-endian `u16` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_u16_le(&self, off: usize) -> Option<u16> {
    let mut out = [0u8; 2];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(u16::from_le_bytes(out))
  }

  /// Reads a big-endian `u32` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_u32_be(&self, off: usize) -> Option<u32> {
    let mut out = [0u8; 4];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(u32::from_be_bytes(out))
  }

  /// Reads a little-endian `u32` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_u32_le(&self, off: usize) -> Option<u32> {
    let mut out = [0u8; 4];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(u32::from_le_bytes(out))
  }

  /// Reads a big-endian `u64` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_u64_be(&self, off: usize) -> Option<u64> {
    let mut out = [0u8; 8];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(u64::from_be_bytes(out))
  }

  /// Reads a little-endian `u64` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_u64_le(&self, off: usize) -> Option<u64> {
    let mut out = [0u8; 8];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(u64::from_le_bytes(out))
  }

  /// Reads a big-endian `i16` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_i16_be(&self, off: usize) -> Option<i16> {
    let mut out = [0u8; 2];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(i16::from_be_bytes(out))
  }

  /// Reads a little-endian `i16` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_i16_le(&self, off: usize) -> Option<i16> {
    let mut out = [0u8; 2];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(i16::from_le_bytes(out))
  }

  /// Reads a big-endian `i32` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_i32_be(&self, off: usize) -> Option<i32> {
    let mut out = [0u8; 4];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(i32::from_be_bytes(out))
  }

  /// Reads a little-endian `i32` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_i32_le(&self, off: usize) -> Option<i32> {
    let mut out = [0u8; 4];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(i32::from_le_bytes(out))
  }

  /// Reads a big-endian `i64` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_i64_be(&self, off: usize) -> Option<i64> {
    let mut out = [0u8; 8];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(i64::from_be_bytes(out))
  }

  /// Reads a little-endian `i64` at `off`, or `None` past the visible prefix.
  #[inline]
  pub fn get_i64_le(&self, off: usize) -> Option<i64> {
    let mut out = [0u8; 8];
    if !self.peek(off, &mut out) {
      return None;
    }
    Some(i64::from_le_bytes(out))
  }
}
