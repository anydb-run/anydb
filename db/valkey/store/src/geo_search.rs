//! `GEOSEARCH` and `GEOSEARCHSTORE` over sorted-set geohash scores.
//!
//! The search area is converted into a latitude/longitude box. The box chooses
//! the finest geohash precision whose cell still covers it, so the nine cells
//! around the center cell cover the whole search area. Because a geohash cell
//! fixes the high interleaved bits of the score, each of those cells is one
//! contiguous score interval: the search scans nine bounded index ranges and
//! never materializes the whole sorted set. Every candidate is then filtered by
//! the exact radius or box predicate. `COUNT ... ANY` stops after the first
//! matching elements instead of ordering the whole result.

use core::{f64::consts::PI, result::Result as CoreResult, slice::from_ref};

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashSet;

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore,
  geo::{
    EARTH_RADIUS_M, GEO_LAT_MAX, GEO_LAT_MIN, GEO_LON_MAX, GEO_LON_MIN, GeoFrom, GeoPos, GeoResult,
    GeoSearchCfg, GeoShape, GeoSort, GeoUnit, geo_decode, geo_distance_meter, geo_encode,
    geo_interleave, geo_lat_distance, geo_lon_distance, geo_step_offset,
  },
  store::View,
  zset::{
    ZItem, ZSET_SWEEP_PAGE, zset_index_decode, zset_inline_decode, zset_is_inline,
    zset_sortable_decode, zset_sortable_encode,
  },
};

/// Interleaved bit count per axis of one geohash score.
const GEO_STEP_BIT: u32 = 26;
/// Degrees per radian.
const DEG_PER_RAD: f64 = 180.0 / PI;

/// One matched element before the reply projection is applied.
struct GeoPoint {
  member: Vec<u8>,
  pos: GeoPos,
  hash: u64,
  dist_m: f64,
}

/// Half-extent of one search area in degrees.
#[derive(Clone, Copy)]
struct GeoBox {
  lat_half: f64,
  lon_half: f64,
}

/// One contiguous geohash cell of a search scan.
struct GeoCell<'a> {
  base: u64,
  end: u64,
  center: GeoPos,
  cfg: &'a GeoSearchCfg,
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
          dist: cfg.with_dist.then(|| cfg.unit.convert_meter(point.dist_m)),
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
    self
      .geosearch_store_with_hook(dst, src, cfg, store_dist, &NoHook)
      .await
  }

  /// `GEOSEARCHSTORE` with a secondary-index hook running in the same transaction.
  pub async fn geosearch_store_with_hook<H, E>(
    &self,
    dst: &[u8],
    src: &[u8],
    cfg: &GeoSearchCfg,
    store_dist: bool,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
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
          cfg.unit.convert_meter(point.dist_m)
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
    self
      .finish_txn_with_hook(txn, mutation_li, &[dst], hook)
      .await?;
    Ok(count)
  }

  /// Loads the matching elements in a fresh transaction.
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

  /// Resolves the center and scans the nine covering geohash cells.
  async fn geo_match_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    cfg: &GeoSearchCfg,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<GeoPoint>> {
    let Some(meta) = self.zset_load_view(view, key, mutation_li).await? else {
      return Ok(Vec::new());
    };
    let Some(center) = self.geo_center_of(view, &meta, &cfg.from).await? else {
      return Ok(Vec::new());
    };
    let mut out = Vec::new();
    if zset_is_inline(&meta) {
      for item in zset_inline_decode(&meta.ext_header)? {
        geo_push_match(&mut out, item, center, cfg);
      }
      geo_sort_limit(&mut out, cfg);
      return Ok(out);
    }
    let bbox = geo_box_of(center, cfg.shape, cfg.unit);
    let step = geo_precision(bbox);
    let shift = GEO_STEP_BIT - step;
    let cell_cnt = 1_u64 << step;
    let lat_idx = geo_step_offset(center.lat, GEO_LAT_MIN, GEO_LAT_MAX) >> shift;
    let lon_idx = geo_step_offset(center.lon, GEO_LON_MIN, GEO_LON_MAX) >> shift;
    let mut visited: HashSet<u64> = HashSet::default();
    let any_limit = cfg.count.filter(|(_, any)| *any).map(|(count, _)| count);
    'cell: for dlat in -1_i64..=1 {
      let lat_cell = i64::try_from(lat_idx).unwrap_or(i64::MAX) + dlat;
      if lat_cell < 0 || lat_cell >= i64::try_from(cell_cnt).unwrap_or(i64::MAX) {
        continue;
      }
      for dlon in -1_i64..=1 {
        let lon_cell = (i64::try_from(lon_idx).unwrap_or(0) + dlon)
          .rem_euclid(i64::try_from(cell_cnt).unwrap_or(1));
        let base = geo_interleave(
          u64::try_from(lat_cell).unwrap_or(0) << shift,
          u64::try_from(lon_cell).unwrap_or(0) << shift,
        );
        if !visited.insert(base) {
          continue;
        }
        let end = base.saturating_add(1_u64 << (2 * shift));
        self
          .geo_scan_cell(
            view,
            &meta,
            GeoCell {
              base,
              end,
              center,
              cfg,
            },
            &mut out,
          )
          .await?;
        if any_limit.is_some_and(|limit| out.len() >= limit) {
          break 'cell;
        }
      }
    }
    geo_sort_limit(&mut out, cfg);
    Ok(out)
  }

  /// Scans one contiguous geohash cell and filters every candidate exactly.
  async fn geo_scan_cell(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cell: GeoCell<'_>,
    out: &mut Vec<GeoPoint>,
  ) -> Result<()> {
    let GeoCell {
      base,
      end,
      center,
      cfg,
    } = cell;
    let start = self.zset_index_key_of(meta.version, zset_sortable_encode(base as f64), b"");
    let stop = if end >= (1_u64 << 52) {
      self.zset_index_range(meta.version).1
    } else {
      self.zset_index_key_of(meta.version, zset_sortable_encode(end as f64), b"")
    };
    if start >= stop {
      return Ok(());
    }
    let prefix = self.zset_index_range(meta.version).0;
    let mut cursor = start;
    while cursor < stop {
      let pair_li = self
        .view_scan(view, &cursor, &stop, ZSET_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
        let score = zset_sortable_decode(sortable);
        geo_push_match(out, ZItem::new(score, member), center, cfg);
        cursor = row_key;
        cursor.push(0);
      }
      if let Some((count, true)) = cfg.count
        && out.len() >= count
      {
        break;
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(())
  }

  /// Resolves the search center from a member or an explicit coordinate.
  async fn geo_center_of(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    from: &GeoFrom,
  ) -> Result<Option<GeoPos>> {
    match from {
      GeoFrom::LonLat { lon, lat } => Ok(Some(GeoPos {
        lon: *lon,
        lat: *lat,
      })),
      GeoFrom::Member(member) => {
        let score = if zset_is_inline(meta) {
          zset_inline_decode(&meta.ext_header)?
            .into_iter()
            .find(|item| item.member == *member)
            .map(|item| item.score)
        } else {
          self
            .zset_score_li(view, meta.version, from_ref(member))
            .await?
            .into_iter()
            .next()
            .flatten()
        };
        let Some(score) = score else {
          return Err(Error::BadOption);
        };
        let pos = geo_decode(score).ok_or(Error::BadGeo)?;
        Ok(Some(pos))
      }
    }
  }
}

/// Applies the exact predicate and appends one matching candidate.
fn geo_push_match(out: &mut Vec<GeoPoint>, item: ZItem, center: GeoPos, cfg: &GeoSearchCfg) {
  let Some(pos) = geo_decode(item.score) else {
    return;
  };
  let dist_m = geo_distance_meter(center.lon, center.lat, pos.lon, pos.lat);
  if geo_inside(cfg.shape, cfg.unit, center, pos, dist_m) {
    out.push(GeoPoint {
      member: item.member,
      pos,
      hash: item.score as u64,
      dist_m,
    });
  }
}

/// Half-extents in degrees of one search shape around its center.
///
/// The longitude half-extent follows the exact great-circle inversion at the
/// poleward edge instead of the small-angle `meters / (radius * cos)` estimate.
/// A high-latitude box whose height makes it reach the pole would otherwise
/// report a too-narrow longitude band, choose an over-fine geohash grid and skip
/// member cells at the box corners.
fn geo_box_of(center: GeoPos, shape: GeoShape, unit: GeoUnit) -> GeoBox {
  match shape {
    GeoShape::Radius { radius } => {
      let alpha = radius * unit.to_meter() / EARTH_RADIUS_M;
      let lat_half = (alpha * DEG_PER_RAD).max(0.0);
      let cos_lat = center.lat.to_radians().cos().abs();
      // A cap that reaches a pole or whose central angle covers the whole
      // latitude circle spans every longitude.
      let lon_half = if alpha.sin() >= cos_lat || center.lat.abs() + lat_half >= 90.0 {
        180.0
      } else {
        let ratio = (alpha.sin() / cos_lat).clamp(-1.0, 1.0);
        ratio.asin() * DEG_PER_RAD
      };
      GeoBox { lat_half, lon_half }
    }
    GeoShape::Box { width, height } => {
      let lat_half = ((height * unit.to_meter() / 2.0) / EARTH_RADIUS_M * DEG_PER_RAD).max(0.0);
      // At the poleward edge a fixed longitude span covers the most meters, so
      // invert the great-circle distance there to cover every box corner.
      let edge_lat = (center.lat.abs() + lat_half).min(GEO_LAT_MAX);
      let edge_cos = edge_lat.to_radians().cos().abs();
      let half_width = width * unit.to_meter() / 2.0;
      let lon_half = if edge_cos <= 1.0e-12 {
        180.0
      } else {
        let ratio = ((half_width / (2.0 * EARTH_RADIUS_M)).sin() / edge_cos).clamp(-1.0, 1.0);
        2.0 * ratio.asin() * DEG_PER_RAD
      };
      GeoBox { lat_half, lon_half }
    }
  }
}

/// Finest precision whose cell still covers the search box.
fn geo_precision(bbox: GeoBox) -> u32 {
  let lat_span = (bbox.lat_half * 2.0).min(GEO_LAT_MAX - GEO_LAT_MIN);
  let lon_span = (bbox.lon_half * 2.0).min(GEO_LON_MAX - GEO_LON_MIN);
  for step in (0..=GEO_STEP_BIT).rev() {
    let cell_cnt = f64::from(1_u32 << step);
    let lat_cell = (GEO_LAT_MAX - GEO_LAT_MIN) / cell_cnt;
    let lon_cell = (GEO_LON_MAX - GEO_LON_MIN) / cell_cnt;
    if lat_cell >= lat_span && lon_cell >= lon_span {
      return step;
    }
  }
  0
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
    GeoShape::Radius { radius } => dist_m <= radius * unit.to_meter(),
    GeoShape::Box { width, height } => {
      let lat_distance = geo_lat_distance(center.lat, pos.lat);
      let lon_distance = geo_lon_distance(center.lon, pos.lon, pos.lat);
      lat_distance <= height * unit.to_meter() / 2.0
        && lon_distance <= width * unit.to_meter() / 2.0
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
