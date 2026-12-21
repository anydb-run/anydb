//! Background bitrot shard healing and rate-limited hot-expansion pool rebalancing.

mod balance;
mod error;
mod heal;

pub use balance::{PoolRebalancer, RebalanceCfg, RebalanceStats};
pub use error::{HealErr, HealResult};
pub use heal::{BitrotHealer, HealCfg, HealStats};
