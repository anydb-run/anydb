//! Stack sizing shared by every runtime that spawns a worker thread.
//!
//! A spawned thread gets 2 MiB by default, which a debug build with deep async
//! frames overflows, so both the core and the shard runtimes ask for the same
//! generous floor.

use std::env;

/// Stack every runtime worker thread starts with.
const WORKER_STACK_BYTE: usize = 8 * 1024 * 1024;

/// Stack size of one runtime worker thread, never below `WORKER_STACK_BYTE`.
///
/// `RUST_MIN_STACK` can ask for more, but `Builder::stack_size` disables the
/// standard library's own reading of it, so a larger request is honoured here.
pub fn worker_stack_byte() -> usize {
  env::var_os("RUST_MIN_STACK")
    .and_then(|text| text.to_str().and_then(|text| text.parse().ok()))
    .map_or(WORKER_STACK_BYTE, |want: usize| want.max(WORKER_STACK_BYTE))
}
