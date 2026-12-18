//! Stateless PostgreSQL high-availability integration suite.
//!
//! The scenarios share one cluster fixture in [`harness`] and cover peer
//! read/write, cross-node notification, lease expiry, graceful drain and
//! cross-node cancellation.

mod cancel;
mod drain;
mod harness;
mod issue07f3e4b_parked;
mod lease;
mod read_write;
