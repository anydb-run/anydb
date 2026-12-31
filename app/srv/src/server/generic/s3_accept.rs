//! Re-export of the shared-listener accept route for the S3 gateway.
//!
//! The route and its Darwin cross-core handoff live in `hio_tcp`; this module
//! only keeps the S3 listener alias local to the server assembly.

pub(in crate::server) type Route = hio_tcp::AcceptRoute<hio::PlatDriver>;
pub(in crate::server) type SharedListener = hio_tcp::SharedListener<hio::PlatDriver>;
