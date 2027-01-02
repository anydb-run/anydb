//! Structured cold-start bootstrap retry and shard acquire error tests (`RV19_05`).

#![cfg(feature = "role-kv")]
#![recursion_limit = "256"]

mod bootstrap_and_acquire;
mod mesh_and_budget;
