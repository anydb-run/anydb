//! Startup validation of configured QoS resource groups.
//!
//! All six traffic-layer groups are validated before any listener serves a
//! connection. An empty group, a collision across layers, or the reserved
//! `default` name is rejected explicitly as a configuration failure.

use crate::{
  config::{AnyDbConfig, ResourceGroupPolicy},
  error::Result,
};

/// Validates the configured QoS resource group policy of `cfg`.
///
/// # Errors
///
/// Returns [`crate::Error::Config`] when any configured resource group is empty,
/// collides with another layer, or names the reserved `default` group.
pub fn validate_resource_groups(cfg: &AnyDbConfig) -> Result<ResourceGroupPolicy> {
  cfg.resource_group_policy()
}
