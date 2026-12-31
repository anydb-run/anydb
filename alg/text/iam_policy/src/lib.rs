//! Zero-I/O IAM and S3 bucket policy JSON compiler and evaluator.
//!
//! Enforces strict JSON limits (bounded document size, bounded nesting depth,
//! no duplicate keys, no unescaped control characters), compiles statement
//! wildcards via `byte_wild`, and evaluates requests with explicit-Deny
//! precedence and fail-closed `Condition` semantics.

#![forbid(unsafe_code)]

mod compile;
mod error;
mod eval;
mod json;
mod wild;

pub use compile::{CompiledPolicy, compile};
pub use error::PolicyErr;
pub use eval::{Decision, EvalContext, evaluate};
pub use json::{JsonVal, PolicyLimits, parse_json};
