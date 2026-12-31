//! PostgreSQL Set-Returning Function shims.
//!
//! The module is split into tuple descriptors (`desc`), materialized rows and
//! tuplestores (`tuple`), and the `FuncCallContext` driver (`context`).

pub(crate) mod context;
pub(crate) mod desc;
pub(crate) mod tuple;
