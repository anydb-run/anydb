//! Shared object-layer retry decorators and borrowed store adapters.

#![forbid(unsafe_code)]

mod retrying_obj;
mod subset;

pub use retrying_obj::{ObjRef, RetryCfg, RetryingObj};
pub use subset::next_k_subset;
