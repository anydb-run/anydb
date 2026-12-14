//! Uniform panic barrier for every exported C ABI entry point.
//!
//! A Rust panic must never unwind across an `extern "C"` boundary. Each entry
//! wraps its body in [`ffi_guard`], which turns an unwind into the caller's
//! documented fallback value (`null`, `0`, `false` or unit).

use std::panic::{AssertUnwindSafe, catch_unwind};

/// Runs `body` behind the FFI panic barrier and returns `fallback` on unwind.
///
/// The barrier is deliberately allocation-free on the success path: the
/// closure runs in place and the fallback is only consumed when a panic is
/// caught.
#[inline]
pub fn ffi_guard<R>(fallback: R, body: impl FnOnce() -> R) -> R {
  catch_unwind(AssertUnwindSafe(body)).unwrap_or(fallback)
}

/// Runs `body` behind the FFI panic barrier, reporting the unwind through
/// `on_panic` instead of a pre-built fallback.
#[inline]
pub fn ffi_guard_with<R>(on_panic: impl FnOnce(), body: impl FnOnce() -> R) -> Option<R> {
  match catch_unwind(AssertUnwindSafe(body)) {
    Ok(value) => Some(value),
    Err(_) => {
      on_panic();
      None
    }
  }
}
