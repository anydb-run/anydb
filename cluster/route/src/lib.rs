//! Any-node local routing with override precedence and `StaleEpoch` retry.

mod error;
mod router;

pub use error::{RouteErr, RouteResult};
pub use router::{ClusterRouter, RouteSource, RouteTarget};
