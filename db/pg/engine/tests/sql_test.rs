//! Real parser/plan/exec pipeline: joins, filters, DML, catalogs and portals.
//!
//! The cases are grouped by topic in [`sql_test_suite`] so every source file
//! stays readable while the integration-test entry point and its fixtures stay
//! shared.

mod sql_test_suite;
mod support;
