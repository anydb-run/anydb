//! Consolidated Oracle-dialect executor test suite.

mod support;

#[path = "oracle/builtins.rs"]
mod builtins;

#[path = "oracle/hierarchy.rs"]
mod hierarchy;

#[path = "oracle/insert_all.rs"]
mod insert_all;

#[path = "oracle/merge.rs"]
mod merge;

#[path = "oracle/rownum.rs"]
mod rownum;

#[path = "oracle/semantics.rs"]
mod semantics;

#[path = "oracle/sequence.rs"]
mod sequence;

#[path = "oracle/gv9_10_sequence_key.rs"]
mod gv9_10_sequence_key;
