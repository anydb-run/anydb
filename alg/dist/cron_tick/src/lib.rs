#![cfg_attr(docsrs, feature(doc_cfg))]

//! Pure-Rust cron expression parser and next-fire calculator.
//!
//! Supports 5-field and 6-field Gregorian expressions, standard macros,
//! `[1-59] second[s]` intervals, the `$` last-day-of-month symbol, and
//! one-shot `at <unix_sec>` schedules.

mod error;
mod expr;

pub use error::{Error, Result};
pub use expr::CronExpr;
