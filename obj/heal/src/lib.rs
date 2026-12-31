//! Background bitrot shard healing and rate-limited hot-expansion pool rebalancing.

#![forbid(unsafe_code)]

mod balance;
mod balance_types;
mod budget;
mod error;
mod heal;
mod switch;

pub use balance::{PoolRebalancer, RebalanceTarget};
pub use balance_types::{RebalanceCfg, RebalanceCheckpoint, RebalanceStats, SeenGenerations};
pub use budget::{
  BudgetClock, BudgetExhausted, ForegroundIoGuard, ForegroundLoad, HealBudget, HealBudgetCfg,
  HealBudgetSnapshot, HioClock, IoPressureHook, NoopIoPressure, SharedIoBudget,
};
pub use error::{HealErr, HealResult};
pub use heal::{
  BitrotHealer, ChunkHealSpec, HealCfg, HealCheckpoint, HealDeduplicator, HealStats, ObjHealCursor,
  ObjHealReq, WindowHealCfg, WindowHealReport, WindowHealReq, purge_obj_stage, sweep_stale_stage,
};
pub use switch::{LocatorSwitch, NoopLocatorSwitch, StoreLocatorSwitch, SwitchCommit};
