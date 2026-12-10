//! `GEOSEARCH` and `GEOSEARCHSTORE` over sorted-set geohash scores.
//!
//! The search reads the whole sorted set through its score index, decodes every
//! valid geohash and applies the radius or box predicate in meters. `ASC` and
//! `DESC` order by distance, `COUNT` truncates the result, and `STOREDIST`
//! stores the unit distance as the destination score instead of the geohash.

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  Error, Result, ValkeyStore,
  geo::{
    GeoFrom, GeoPos, GeoResult, GeoSearchCfg, GeoShape, GeoSort, GeoUnit, geo_decode,
    geo_distance_meters, geo_encode, geo_lat_distance, geo_lon_distance,
  },
  store::View,
  zset::ZItem,
};

/// One matched element before the reply projection is applied.
struct GeoPoint {
  member: Vec<u8>,
  pos: GeoPos,
  hash: u64,
  dist_m: f64,
}

use crate::store_ctx::MetaDst;
impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `GEOSEARCH`: elements inside the configured radius or box.
  pub async fn geosearch(&self, key: &[u8], cfg: &GeoSearchCfg) -> Result<Vec<GeoResult>> {
    let point_li = self.geo_match_li(key, cfg).await?;
    Ok(
      point_li
        .into_iter()
        .map(|point| GeoResult {
          member: point.member,
          dist: cfg.with_dist.then(|| cfg.unit.convert_meters(point.dist_m)),
          hash: cfg.with_hash.then_some(point.hash),
          coord: cfg.with_coord.then_some(point.pos),
        })
        .collect(),
    )
  }

  /// `GEOSEARCHSTORE`: writes the matching elements into `dst`.
  ///
  /// The source read and the destination rewrite share one transaction, so a
  /// `dst` equal to `src`, a non-sorted-set destination and an empty match that
  /// drops `dst` all observe and replace the same snapshot.
  pub async fn geosearch_store(
    &self,
    dst: &[u8],
    src: &[u8],
    cfg: &GeoSearchCfg,
    store_dist: bool,
  ) -> Result<u64> {
    validate_from(&cfg.from)?;
    validate_shape(cfg.shape)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let point_li = self
      .geo_match_view(&view, src, cfg, &mut mutation_li)
      .await?;
    let item_li: Vec<ZItem> = point_li
      .into_iter()
      .map(|point| {
        let score = if store_dist {
          cfg.unit.convert_meters(point.dist_m)
        } else {
          point.hash as f64
        };
        ZItem::new(score, point.member)
      })
      .collect();
    let count = u64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
    let old = self
      .zset_load_dst_view(&view, dst, &mut mutation_li)
      .await?;
    self
      .zset_store(
        &txn,
        dst,
        MetaDst {
          old: old.as_ref(),
          expire_at_ms: 0,
        },
        item_li,
        &mut mutation_li,
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(count)
  }

  /// Loads every ordered element in a fresh transaction and matches it.
  async fn geo_match_li(&self, key: &[u8], cfg: &GeoSearchCfg) -> Result<Vec<GeoPoint>> {
    validate_from(&cfg.from)?;
    validate_shape(cfg.shape)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let point_li = self
      .geo_match_view(&view, key, cfg, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(point_li)
  }

  /// Loads every ordered element through `view` and applies the predicate.
  ///
  /// The caller validates the origin and shape before opening the transaction.
  async fn geo_match_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    cfg: &GeoSearchCfg,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<GeoPoint>> {
    let meta = self.zset_load_view(view, key, mutation_li).await?;
    let item_li = match &meta {
      Some(meta) => self.zset_item_li(view, meta).await?,
      None => Vec::new(),
    };
    if item_li.is_empty() {
      return Ok(Vec::new());
    }
    let center = geo_center(&item_li, &cfg.from)?;
    let mut out = Vec::new();
    for item in item_li {
      let Some(pos) = geo_decode(item.score) else {
        continue;
      };
      let dist_m = geo_distance_meters(center.lon, center.lat, pos.lon, pos.lat);
      if geo_inside(cfg.shape, cfg.unit, center, pos, dist_m) {
        out.push(GeoPoint {
          member: item.member,
          pos,
          hash: item.score as u64,
          dist_m,
        });
      }
    }
    geo_sort_limit(&mut out, cfg);
    Ok(out)
  }
}

/// Resolves the search center from a member or an explicit coordinate.
fn geo_center(item_li: &[ZItem], from: &GeoFrom) -> Result<GeoPos> {
  match from {
    GeoFrom::LonLat { lon, lat } => Ok(GeoPos {
      lon: *lon,
      lat: *lat,
    }),
    GeoFrom::Member(member) => {
      let score = item_li
        .iter()
        .find(|item| item.member == *member)
        .map(|item| item.score)
        .ok_or(Error::BadOption)?;
      geo_decode(score).ok_or(Error::BadGeo)
    }
  }
}

/// Rejects an out-of-range or non-finite search origin.
fn validate_from(from: &GeoFrom) -> Result<()> {
  if let GeoFrom::LonLat { lon, lat } = from {
    geo_encode(*lon, *lat)?;
  }
  Ok(())
}

/// Rejects a malformed radius or box.
fn validate_shape(shape: GeoShape) -> Result<()> {
  match shape {
    GeoShape::Radius { radius } if !radius.is_finite() || radius < 0.0 => Err(Error::BadOption),
    GeoShape::Box { width, height }
      if !width.is_finite() || !height.is_finite() || width < 0.0 || height < 0.0 =>
    {
      Err(Error::BadOption)
    }
    _ => Ok(()),
  }
}

/// Whether one candidate lies inside the configured shape.
fn geo_inside(shape: GeoShape, unit: GeoUnit, center: GeoPos, pos: GeoPos, dist_m: f64) -> bool {
  match shape {
    GeoShape::Radius { radius } => dist_m <= radius * unit.to_meters(),
    GeoShape::Box { width, height } => {
      let lat_distance = geo_lat_distance(center.lat, pos.lat);
      let lon_distance = geo_lon_distance(center.lon, pos.lon, pos.lat);
      lat_distance <= height * unit.to_meters() / 2.0
        && lon_distance <= width * unit.to_meters() / 2.0
    }
  }
}

/// Applies distance ordering and the `COUNT` limiter.
fn geo_sort_limit(point_li: &mut Vec<GeoPoint>, cfg: &GeoSearchCfg) {
  let sort = match cfg.sort {
    Some(sort) => Some(sort),
    None if cfg.count.is_some_and(|(_, any)| !any) => Some(GeoSort::Asc),
    None => None,
  };
  match sort {
    Some(GeoSort::Asc) => point_li.sort_by(|left, right| {
      left
        .dist_m
        .total_cmp(&right.dist_m)
        .then_with(|| left.member.cmp(&right.member))
    }),
    Some(GeoSort::Desc) => point_li.sort_by(|left, right| {
      right
        .dist_m
        .total_cmp(&left.dist_m)
        .then_with(|| left.member.cmp(&right.member))
    }),
    None => {}
  }
  if let Some((count, _)) = cfg.count {
    point_li.truncate(count);
  }
}
