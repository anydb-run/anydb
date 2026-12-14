//! Two independent `EngineCtx<MockTiKvClient>` nodes sharing one `MockCluster`.
//!
//! Each node owns its own catalog cache, Tier-2 state and transaction
//! coordinator; the only shared resource is the storage cluster. The cases are
//! grouped by topic in [`multi_node_suite`].

mod multi_node_suite;
mod support;
