//! Any-node local routing with override precedence and `StaleEpoch` retry.

mod error;
mod retry;
mod router;
mod spi;

pub use error::{RouteErr, RouteResult, TransportKind};
pub use retry::{RetrySelector, RetryState, StaleInfo, StaleStep};
pub use router::{ClusterRouter, RouteRetryErr, RouteSource, RouteTarget};
