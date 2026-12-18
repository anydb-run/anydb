//! Startup verification of the configured TiKV resource groups.
//!
//! Both traffic groups are verified against PD before any listener serves a
//! connection. A missing group is a configuration failure, never a silent
//! fallback to the shared `default` group.

use anydb_kv::PdClient;

use crate::{
  config::{AnyDbConfig, ResourceGroupPolicy, TrafficClass},
  error::{Error, Result},
};

/// Resource groups of the two traffic classes in verification order.
fn resource_group_names(policy: &ResourceGroupPolicy) -> [(TrafficClass, &str); 2] {
  [
    (TrafficClass::External, policy.external()),
    (TrafficClass::Internal, policy.internal()),
  ]
}

/// Verifies every traffic resource group against an already connected PD.
///
/// # Errors
///
/// Returns the PD transport failure or [`Error::Config`] naming the first
/// configured resource group that PD does not know.
pub async fn verify_pd_resource_groups(pd: &PdClient, policy: &ResourceGroupPolicy) -> Result<()> {
  for (class, name) in resource_group_names(policy) {
    if pd.resource_group_exists(name).await.map_err(Error::from)? {
      continue;
    }
    let class = match class {
      TrafficClass::External => "external",
      TrafficClass::Internal => "internal",
    };
    return Err(Error::config(format!(
      "TiKV resource group `{name}` configured for {class} traffic does not exist in PD"
    )));
  }
  Ok(())
}

/// Connects PD and verifies the configured resource groups of `cfg`.
///
/// Engines that construct their storage client outside [`CoreClusterRuntime`]
/// call this at startup so a missing group still fails before serving traffic.
///
/// # Errors
///
/// Returns a configuration, PD connection or missing resource group failure.
pub async fn verify_configured_resource_groups(cfg: &AnyDbConfig) -> Result<()> {
  let policy = cfg.resource_group_policy()?;
  if cfg.pd_endpoint_li.is_empty() {
    return Err(Error::config("pd_endpoint_li must not be empty"));
  }
  let pd = PdClient::connect_li(cfg.pd_endpoint_li.clone(), Default::default())
    .await
    .map_err(Error::from)?;
  verify_pd_resource_groups(&pd, &policy).await
}
