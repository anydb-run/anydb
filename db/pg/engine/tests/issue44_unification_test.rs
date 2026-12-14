//! Integration verification for Issue 44: unified `sql/exec` + pushdown
//! execution, full DDL/DML/RLS/extended-query support, Tier-2 runtime
//! (PL/pgSQL savepoints, row triggers, partition row-move, FTS/GIN), and
//! non-mock cluster/repl/GC readiness.
//!
//! The cases are grouped by topic in [`issue44_suite`].

mod issue44_suite;
mod support;
