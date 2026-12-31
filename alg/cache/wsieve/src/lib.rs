//! Compact `#![no_std]` + `alloc` dual-limit (entry count + weight) SIEVE eviction cache.
//!
//! Based on the SIEVE eviction algorithm (NSDI 2024). Entries live in a single
//! slot arena indexed by a `hashbrown::HashTable<u32>` using `ihash::IHasher`,
//! so each key is stored once and cache hits only flip `visited = true` with
//! zero linked-list mutation.

#![no_std]

extern crate alloc;

mod cache;
mod due_hint;
mod error;

pub use cache::{InsertOut, Iter, WSieve};
pub use due_hint::{DEFAULT_DUE_HINT_CAP, DueHintCache};
pub use error::Error;
