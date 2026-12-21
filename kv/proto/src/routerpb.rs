//! Placement driver router microservice RPC surface.
//!
//! `routerpb.Router` reuses the `pdpb` request and response messages and only
//! adds an independent gRPC service name, so this module carries service
//! documentation while [`crate::path::router`] carries the wire paths.

use crate::pdpb;

/// One router `QueryRegion` response frame.
pub type QueryRegionResponse = pdpb::QueryRegionResponse;

/// One router `QueryRegion` request frame.
pub type QueryRegionRequest = pdpb::QueryRegionRequest;

/// Region response returned by the router service.
pub type RegionResponse = pdpb::RegionResponse;
