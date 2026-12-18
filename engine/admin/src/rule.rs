//! Protocol-agnostic validation rules for usage manifests, bills and payments.

pub mod bill;
pub mod usage;

/// Default CPU group identifier when an organization user has no explicit selection.
pub const DEFAULT_GROUP: u32 = 1;

/// Built-in default CPU groups `(group_id, cpu_ms)` seeded on initialization.
pub const DEFAULT_GROUP_LI: [(u32, u32); 2] = [(DEFAULT_GROUP, 1_000), (2, 30_000)];
