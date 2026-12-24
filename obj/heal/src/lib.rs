//! Background bitrot shard healing and rate-limited hot-expansion pool rebalancing.

#![forbid(unsafe_code)]

mod balance;
mod error;
mod heal;
mod switch;

pub use balance::{
  DecommissionReport, PoolRebalancer, PoolTopologyDrain, RebalanceCfg, RebalanceCheckpoint,
  RebalanceStats,
};
pub use error::{HealErr, HealResult};
pub use heal::{
  BitrotHealer, HealCfg, HealDeduplicator, HealStats, WindowHealCfg, WindowHealReq,
};
pub use switch::{
  ConditionalDeleteStore, LocatorSwitch, NoopLocatorSwitch, StoreLocatorSwitch, SwitchCommit,
};
