//! Persisted HNSW index-kind configuration (`metric`, `m`, `ef_construction`).

use super::metric::VectorMetric;
use crate::error::{Error, Result};

/// Minimum supported graph degree `m`.
pub const HNSW_M_MIN: usize = 2;
/// Maximum supported graph degree `m`.
pub const HNSW_M_MAX: usize = 100;
/// Minimum supported construction beam `ef_construction`.
pub const HNSW_EF_CONSTRUCTION_MIN: usize = 4;
/// Maximum supported construction beam `ef_construction`.
pub const HNSW_EF_CONSTRUCTION_MAX: usize = 1000;

/// Durable construction parameters of one HNSW index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HnswKindConfig {
  /// Distance metric.
  pub metric: VectorMetric,
  /// Graph degree `m`.
  pub m: usize,
  /// Construction beam `ef_construction`.
  pub ef_construction: usize,
}

impl HnswKindConfig {
  /// Builds one configuration from validated values.
  pub const fn new(metric: VectorMetric, m: usize, ef_construction: usize) -> Self {
    Self {
      metric,
      m,
      ef_construction,
    }
  }

  /// Whether `m` and `ef_construction` fall inside the supported ranges.
  pub fn in_range(&self) -> bool {
    (HNSW_M_MIN..=HNSW_M_MAX).contains(&self.m)
      && (HNSW_EF_CONSTRUCTION_MIN..=HNSW_EF_CONSTRUCTION_MAX).contains(&self.ef_construction)
  }
}

/// Decoded persisted HNSW index kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HnswStoredKind {
  /// Parsed construction configuration.
  pub config: HnswKindConfig,
  /// Whether this descriptor owns the Tier-2 registry entry.
  pub registrable: bool,
}

#[derive(Debug, icode::Encode, icode::Decode)]
enum HnswKindWire {
  Registered(u8, u32, u32),
  NonRegistrable(u8, u32, u32),
}

/// Encodes the durable HNSW index-kind payload after validating [`HnswKindConfig::in_range`].
pub fn try_encode_hnsw_kind_raw(config: HnswKindConfig, registrable: bool) -> Result<Vec<u8>> {
  if !config.in_range() {
    return Err(Error::CorruptEntry("hnsw kind parameters"));
  }
  let metric = config.metric.code();
  let m = u32::try_from(config.m).map_err(|_| Error::CorruptEntry("hnsw kind parameters"))?;
  let ef_construction = u32::try_from(config.ef_construction)
    .map_err(|_| Error::CorruptEntry("hnsw kind parameters"))?;
  let wire = if registrable {
    HnswKindWire::Registered(metric, m, ef_construction)
  } else {
    HnswKindWire::NonRegistrable(metric, m, ef_construction)
  };
  Ok(icode::encode(&wire))
}

fn saturating_u32(val: usize) -> u32 {
  let Ok(v) = u32::try_from(val) else {
    return u32::MAX;
  };
  v
}

/// Encodes the durable HNSW index-kind payload.
///
/// Legacy infallible wrapper retained temporarily for external caller
/// `db/pg/engine/src/catalog_store/ext_codec.rs`; new callers must use
/// [`try_encode_hnsw_kind_raw`].
pub fn encode_hnsw_kind_raw(config: HnswKindConfig, registrable: bool) -> Vec<u8> {
  let metric = config.metric.code();
  let m = saturating_u32(config.m);
  let ef_construction = saturating_u32(config.ef_construction);
  let wire = if registrable {
    HnswKindWire::Registered(metric, m, ef_construction)
  } else {
    HnswKindWire::NonRegistrable(metric, m, ef_construction)
  };
  icode::encode(&wire)
}

/// Decodes the durable HNSW index-kind payload.
pub fn decode_hnsw_kind_raw(raw: &[u8]) -> Result<HnswStoredKind> {
  let (registrable, tag, m, ef_construction) = match icode::decode::<HnswKindWire>(raw)
    .map_err(|_| Error::CorruptEntry("hnsw kind payload"))?
  {
    HnswKindWire::Registered(tag, m, ef_construction) => (true, tag, m, ef_construction),
    HnswKindWire::NonRegistrable(tag, m, ef_construction) => (false, tag, m, ef_construction),
  };
  let metric = VectorMetric::from_code(tag).ok_or(Error::CorruptEntry("hnsw kind metric"))?;
  let config = HnswKindConfig {
    metric,
    m: usize::try_from(m).map_err(|_| Error::CorruptEntry("hnsw kind parameters"))?,
    ef_construction: usize::try_from(ef_construction)
      .map_err(|_| Error::CorruptEntry("hnsw kind parameters"))?,
  };
  if !config.in_range() {
    return Err(Error::CorruptEntry("hnsw kind parameters"));
  }
  Ok(HnswStoredKind {
    config,
    registrable,
  })
}
