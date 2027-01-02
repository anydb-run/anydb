//! Any-node local routing with override precedence and `StaleEpoch` retry.

mod error;
mod placement;
mod retry;
mod router;
mod spi;

pub use error::{RouteErr, RouteResult, TransportKind};
pub use placement::{
  BucketTable, FaultDomainPlacer, MAX_BUCKET_TABLE_LEN, PlacementPolicy, PlacementReport,
  WeightSource, WeightedPlacementCfg,
};
pub use retry::{RetrySelector, RetryState, StaleInfo, StaleStep};
pub use router::{ClusterRouter, DirectRouteTarget, RouteRetryErr, RouteSource, RouteTarget};
