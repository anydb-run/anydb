//! Static integer operator, cast and aggregate matrix.
//!
//! `tool/genMatrix.js` owns the contents of [`generated`]. Keeping the
//! generated body in a private child module freezes one stable module path
//! (`crate::matrix`) while later work may split `generated` into additional
//! shards and declare them here without touching `lib.rs`.

mod generated;
