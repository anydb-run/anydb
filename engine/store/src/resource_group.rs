//! Shared bounded TiKV resource-group policy and traffic classification.

use core::result::Result as CoreResult;

/// Default resource group of user traffic.
pub const DEFAULT_RESOURCE_GROUP_EXTERNAL: &str = "anydb_external";
/// Default resource group of internal maintenance traffic.
pub const DEFAULT_RESOURCE_GROUP_INTERNAL: &str = "anydb_internal";
/// Default resource group of priority OLTP traffic.
pub const DEFAULT_RESOURCE_GROUP_OLTP_HIGH: &str = "anydb_oltp_high";
/// Default resource group of large scans, aggregation and bulk loads.
pub const DEFAULT_RESOURCE_GROUP_OLAP_BATCH: &str = "anydb_olap_batch";
/// Default resource group of throttled noisy-tenant traffic.
pub const DEFAULT_RESOURCE_GROUP_THROTTLED: &str = "anydb_throttled";
/// Default resource group of background DDL, GC and backfill work.
pub const DEFAULT_RESOURCE_GROUP_INTERNAL_BG: &str = "anydb_internal_bg";
/// Reserved resource group name; configuration must never fall back to it.
const RESERVED_RESOURCE_GROUP: &str = "default";

/// Traffic class used to select one configured QoS resource group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrafficClass {
  /// User-facing protocol traffic of authenticated tenants.
  External,
  /// Internal background work such as GC, sync and maintenance.
  Internal,
  /// Interactive priority OLTP work.
  OltpHigh,
  /// Standard OLTP work.
  OltpStd,
  /// Large scans, aggregation and bulk loads.
  OlapBatch,
  /// Throttled noisy-tenant work.
  Throttled,
  /// Internal metadata maintenance.
  InternalMeta,
  /// Internal DDL, GC and backfill work.
  InternalBg,
}

/// Validated fixed bounded pool of dedicated QoS resource groups.
///
/// The policy is built only from server configuration and exposes no setter,
/// so a client protocol parameter cannot override the group of a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceGroupPolicy {
  external: String,
  oltp_high: String,
  olap_batch: String,
  throttled: String,
  internal: String,
  internal_bg: String,
}

impl ResourceGroupPolicy {
  /// Validates and normalizes the pair of configured resource groups.
  ///
  /// # Errors
  ///
  /// Returns an error message when a name is empty, names the reserved
  /// `default` group, or when two traffic layers share one group.
  pub fn new(external: &str, internal: &str) -> CoreResult<Self, String> {
    Self::from_fields(
      external,
      DEFAULT_RESOURCE_GROUP_OLTP_HIGH,
      DEFAULT_RESOURCE_GROUP_OLAP_BATCH,
      DEFAULT_RESOURCE_GROUP_THROTTLED,
      internal,
      DEFAULT_RESOURCE_GROUP_INTERNAL_BG,
    )
  }

  /// Validates the six bounded resource groups of the layered policy.
  ///
  /// # Errors
  ///
  /// Returns an error message when a name is empty, names the reserved
  /// `default` group, or when two traffic layers share one group.
  pub fn from_fields(
    external: &str,
    oltp_high: &str,
    olap_batch: &str,
    throttled: &str,
    internal: &str,
    internal_bg: &str,
  ) -> CoreResult<Self, String> {
    let field_li = [
      ("resource_group_external", external),
      ("resource_group_oltp_high", oltp_high),
      ("resource_group_olap_batch", olap_batch),
      ("resource_group_throttled", throttled),
      ("resource_group_internal", internal),
      ("resource_group_internal_bg", internal_bg),
    ];
    let mut name_li = [""; 6];
    for (idx, (field, name)) in field_li.iter().enumerate() {
      let name = check_resource_group(field, name)?;
      if let Some(prev) = name_li[..idx].iter().find(|prev| **prev == name) {
        return Err(format!(
          "{field} conflicts with `{prev}`; every resource group must be distinct"
        ));
      }
      name_li[idx] = name;
    }
    Ok(Self {
      external: name_li[0].to_owned(),
      oltp_high: name_li[1].to_owned(),
      olap_batch: name_li[2].to_owned(),
      throttled: name_li[3].to_owned(),
      internal: name_li[4].to_owned(),
      internal_bg: name_li[5].to_owned(),
    })
  }

  /// Resource group of user traffic.
  #[inline]
  pub fn external(&self) -> &str {
    &self.external
  }

  /// Resource group of internal background traffic.
  #[inline]
  pub fn internal(&self) -> &str {
    &self.internal
  }

  /// Resource group of priority OLTP traffic.
  #[inline]
  pub fn oltp_high(&self) -> &str {
    &self.oltp_high
  }

  /// Resource group of standard OLTP traffic.
  #[inline]
  pub fn oltp_std(&self) -> &str {
    &self.external
  }

  /// Resource group of large scans, aggregation and bulk loads.
  #[inline]
  pub fn olap_batch(&self) -> &str {
    &self.olap_batch
  }

  /// Resource group of throttled noisy-tenant traffic.
  #[inline]
  pub fn throttled(&self) -> &str {
    &self.throttled
  }

  /// Resource group of internal metadata traffic.
  #[inline]
  pub fn internal_meta(&self) -> &str {
    &self.internal
  }

  /// Resource group of internal DDL, GC and backfill work.
  #[inline]
  pub fn internal_bg(&self) -> &str {
    &self.internal_bg
  }

  /// All six resource groups in registry layer order.
  #[inline]
  pub fn layered_groups(&self) -> [&str; 6] {
    [
      self.oltp_high(),
      self.oltp_std(),
      self.olap_batch(),
      self.throttled(),
      self.internal_meta(),
      self.internal_bg(),
    ]
  }

  /// Resolves `class` to its configured TiKV resource group name.
  #[inline]
  pub fn group(&self, class: TrafficClass) -> &str {
    match class {
      TrafficClass::External | TrafficClass::OltpStd => self.oltp_std(),
      TrafficClass::Internal | TrafficClass::InternalMeta => self.internal_meta(),
      TrafficClass::OltpHigh => self.oltp_high(),
      TrafficClass::OlapBatch => self.olap_batch(),
      TrafficClass::Throttled => self.throttled(),
      TrafficClass::InternalBg => self.internal_bg(),
    }
  }

  /// Alias of [`Self::group`] resolving `class` to its configured resource group.
  #[inline]
  pub fn group_for(&self, class: TrafficClass) -> &str {
    self.group(class)
  }
}

/// Normalizes and validates one configured resource group name.
fn check_resource_group<'a>(field: &str, name: &'a str) -> CoreResult<&'a str, String> {
  let name = name.trim();
  if name.is_empty() {
    return Err(format!("{field} must not be empty"));
  }
  if name.eq_ignore_ascii_case(RESERVED_RESOURCE_GROUP) {
    return Err(format!(
      "{field} must not name the reserved `{RESERVED_RESOURCE_GROUP}` group"
    ));
  }
  Ok(name)
}
