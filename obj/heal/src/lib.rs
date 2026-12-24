//! Background bitrot shard healing and rate-limited hot-expansion pool rebalancing.

#![forbid(unsafe_code)]

mod balance;
mod balance_types;
mod error;
mod heal;
mod switch;

pub use balance::PoolRebalancer;
pub use balance_types::{
  DecommissionReport, PoolTopologyDrain, RebalanceCfg, RebalanceCheckpoint, RebalanceStats,
  SeenGenerations,
};
pub use error::{HealErr, HealResult};
pub use heal::{
  BitrotHealer, HealCfg, HealDeduplicator, HealStats, WindowHealCfg, WindowHealReq,
};
pub use switch::{
  ConditionalDeleteStore, LocatorSwitch, NoopLocatorSwitch, StoreLocatorSwitch, SwitchCommit,
};
