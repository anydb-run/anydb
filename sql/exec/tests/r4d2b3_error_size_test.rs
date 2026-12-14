//! r4d2b3 Error audit: every heap-carrying payload variant stays boxed.
//!
//! Audit of the 42 variants in `sql/exec/src/error.rs` (2026-12-14): fourteen
//! variants already carry a `Box` payload (`Base`, `Plan`, `Store`, `Kv`,
//! `Expr`, `Frame`, `Io`, `AutoId`, `SysView`, `UnknownRelation`, `Index`,
//! `Diag`, `CurrvalBeforeNextval`, `SequenceExhausted`); eleven carry a
//! `&'static str`, a 16-byte fat pointer with no heap cost that a `Box<str>`
//! could not shrink; `Timeout(TimeoutKind)` carries a one-byte `Copy` enum;
//! the remaining sixteen are unit variants. No unboxed heap-carrying payload
//! remains, so the enum stays at one tag word plus one payload word and the
//! existing 24-byte gate in `exec_size_test.rs` keeps holding.

use core::mem::size_of;

use anydb_exec::{Error, Result};

#[test]
fn exec_error_stays_at_one_tag_word_plus_one_payload_word() {
  assert_eq!(
    size_of::<Error>(),
    24,
    "a new variant grew Error to {} bytes",
    size_of::<Error>()
  );
}

#[test]
fn exec_result_fits_in_the_error_slot() {
  assert_eq!(
    size_of::<Result<()>>(),
    size_of::<Error>(),
    "Result<()> grew to {} bytes",
    size_of::<Result<()>>()
  );
}
