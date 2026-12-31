//! Any-node local routing with override precedence and `StaleEpoch` retry.

mod error;
mod router;
mod spi;

pub use error::{RouteErr, RouteResult, TransportKind};
pub use router::{
  ClusterRouter, RetrySelector, RetryState, RouteRetryErr, RouteSource, RouteTarget, StaleInfo,
  StaleStep,
};
