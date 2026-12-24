//! Background bitrot shard healing and rate-limited hot-expansion pool rebalancing.

#![forbid(unsafe_code)]

mod balance;
mod error;
mod heal;
mod switch;

pub use balance::{PoolRebalancer, RebalanceCfg, RebalanceStats};
pub use error::{HealErr, HealResult};
pub use heal::{BitrotHealer, HealCfg, HealStats};
pub use switch::{
  ConditionalDeleteStore, LocatorSwitch, NoopLocatorSwitch, StoreLocatorSwitch, SwitchCommit,
};
