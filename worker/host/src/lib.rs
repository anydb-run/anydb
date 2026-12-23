//! Per-core `!Send` host capability implementations built on `hio`.

#![forbid(unsafe_code)]

mod bridge;
mod egress;
mod email;
mod fetch;
mod socket;

pub use bridge::{DbHostAdapter, ERROR_KEY_PREFIX, KvErrorSink, ObjHostAdapter};
pub use egress::{EgressDeadline, EgressPolicy};
pub use email::EmailHostAdapter;
pub use fetch::HioFetchHost;
pub use socket::{HioSocketHost, HioSocketStream};
