//! 52-bit geohash encoding, coordinate validation, distance, and shape filtering.

use crate::{Failure, Result};

/// Precision steps per axis (26 lat + 26 lon = 52 bits, exact inside IEEE 754 `f64`).
pub(super) const GEO_STEP_MAX: u8 = 26;
/// Exclusive upper bound of valid 52-bit geohash values.
pub(super) const GEO_MAX_HASH: u64 = 1_u64 << 52;
pub(super) const GEO_LONG_MIN: f64 = -180.0;
pub(super) const GEO_LONG_MAX: f64 = 180.0;
pub(super) const GEO_LAT_MIN: f64 = -85.051_128_78;
pub(super) const GEO_LAT_MAX: f64 = 85.051_128_78;

/// Mean Earth radius in meters used by Valkey's Haversine formula.
const EARTH_RADIUS_M: f64 = 6_372_797.560_856;
/// Web Mercator half-circumference used by Valkey's step estimator.
const MERCATOR_MAX: f64 = 20_037_726.37;
const GEO_ALPHABET: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";
const SEG_EPS: f64 = 1e-12;

const INTERLEAVE_B: [u64; 5] = [
  0x5555_5555_5555_5555,
  0x3333_3333_3333_3333,
  0x0F0F_0F0F_0F0F_0F0F,
  0x00FF_00FF_00FF_00FF,
  0x0000_FFFF_0000_FFFF,
];
const DEINTERLEAVE_B: [u64; 6] = [
  0x5555_5555_5555_5555,
  0x3333_3333_3333_3333,
  0x0F0F_0F0F_0F0F_0F0F,
  0x00FF_00FF_00FF_00FF,
  0x0000_FFFF_0000_FFFF,
  0x0000_0000_FFFF_FFFF,
];

pub(super) const INVALID_COORD: Failure = Failure::Command("ERR invalid longitude,latitude pair");

/// Validated WGS84 coordinate pair in decimal degrees.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Coord {
  pub(super) lon: f64,
  pub(super) lat: f64,
}

/// Supported distance units matching Valkey conversion factors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unit {
  Meters,
  Km,
  Feet,
  Miles,
}

impl Unit {
  pub(super) fn parse(raw: &[u8]) -> Option<Self> {
    if raw.eq_ignore_ascii_case(b"m") {
      Some(Self::Meters)
    } else if raw.eq_ignore_ascii_case(b"km") {
      Some(Self::Km)
    } else if raw.eq_ignore_ascii_case(b"ft") {
      Some(Self::Feet)
    } else if raw.eq_ignore_ascii_case(b"mi") {
      Some(Self::Miles)
    } else {
      None
    }
  }

  fn meters_per_unit(self) -> f64 {
    match self {
      Self::Meters => 1.0,
      Self::Km => 1000.0,
      Self::Feet => 0.3048,
      Self::Miles => 1609.34,
    }
  }

  pub(super) fn to_meters(self, value: f64) -> f64 {
    value * self.meters_per_unit()
  }

  pub(super) fn meters_to_unit(self, meters: f64) -> f64 {
    meters / self.meters_per_unit()
  }
}

/// Half-open 52-bit geohash interval `[min, max)` within `0..=GEO_MAX_HASH`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct HashRange {
  pub(super) min: u64,
  pub(super) max: u64,
}

struct Bounds {
  lon_min: f64,
  lon_max: f64,
  lat_min: f64,
  lat_max: f64,
}

const MERCATOR_BOUNDS: Bounds = Bounds {
  lon_min: GEO_LONG_MIN,
  lon_max: GEO_LONG_MAX,
  lat_min: GEO_LAT_MIN,
  lat_max: GEO_LAT_MAX,
};

const FULL_BOUNDS: Bounds = Bounds {
  lon_min: -180.0,
  lon_max: 180.0,
  lat_min: -90.0,
  lat_max: 90.0,
};

/// Validates longitude in `[-180, 180]` and latitude in `[-85.05112878, 85.05112878]`.
pub(super) fn validate_coord(lon: f64, lat: f64) -> Result<Coord> {
  if !lon.is_finite()
    || !lat.is_finite()
    || !(GEO_LONG_MIN..=GEO_LONG_MAX).contains(&lon)
    || !(GEO_LAT_MIN..=GEO_LAT_MAX).contains(&lat)
  {
    return Err(INVALID_COORD);
  }
  Ok(Coord {
    lon: if lon == 0.0 { 0.0 } else { lon },
    lat: if lat == 0.0 { 0.0 } else { lat },
  })
}

/// Formats a distance using Valkey's four-decimal representation.
pub(super) fn format_dist(dist: f64) -> Vec<u8> {
  let clean = if dist == 0.0 { 0.0 } else { dist };
  format!("{clean:.4}").into_bytes()
}

fn interleave64(lat_idx: u32, lon_idx: u32) -> u64 {
  let mut x = u64::from(lat_idx);
  let mut y = u64::from(lon_idx);
  for (shift, mask) in [16_u32, 8, 4, 2, 1]
    .into_iter()
    .zip(INTERLEAVE_B.into_iter().rev())
  {
    x = (x | (x << shift)) & mask;
    y = (y | (y << shift)) & mask;
  }
  x | (y << 1)
}

fn deinterleave64(hash: u64) -> (u32, u32) {
  let mut x = hash;
  let mut y = hash >> 1;
  for (shift, mask) in [0_u32, 1, 2, 4, 8, 16].into_iter().zip(DEINTERLEAVE_B) {
    x = (x | (x >> shift)) & mask;
    y = (y | (y >> shift)) & mask;
  }
  (x as u32, y as u32)
}

fn axis_index(value: f64, min: f64, max: f64, step: u8) -> u32 {
  let scale = 1_u32 << step;
  let norm = ((value - min) / (max - min)) * f64::from(scale);
  if norm <= 0.0 {
    return 0;
  }
  let raw = norm as u64;
  let max_idx = u64::from(scale - 1);
  raw.min(max_idx) as u32
}

fn encode_in_bounds(coord: Coord, bounds: &Bounds, step: u8) -> u64 {
  let lat_idx = axis_index(coord.lat, bounds.lat_min, bounds.lat_max, step);
  let lon_idx = axis_index(coord.lon, bounds.lon_min, bounds.lon_max, step);
  interleave64(lat_idx, lon_idx)
}

/// Encodes a validated coordinate into its 52-bit Valkey Mercator geohash.
pub(super) fn encode_geohash(coord: Coord) -> u64 {
  encode_in_bounds(coord, &MERCATOR_BOUNDS, GEO_STEP_MAX)
}

/// Decodes a 52-bit Valkey geohash to the center of its quantized cell.
pub(super) fn decode_geohash(hash: u64) -> Coord {
  let masked = hash & (GEO_MAX_HASH - 1);
  let (lat_idx, lon_idx) = deinterleave64(masked);
  let scale = f64::from(1_u32 << GEO_STEP_MAX);
  let lat = GEO_LAT_MIN + (f64::from(lat_idx) + 0.5) / scale * (GEO_LAT_MAX - GEO_LAT_MIN);
  let lon = GEO_LONG_MIN + (f64::from(lon_idx) + 0.5) / scale * (GEO_LONG_MAX - GEO_LONG_MIN);
  Coord { lon, lat }
}

/// Converts a stored sorted-set score back into a 52-bit geohash when in range.
pub(super) fn score_to_hash(score: f64) -> Result<u64> {
  if !score.is_finite() || score < 0.0 || score >= GEO_MAX_HASH as f64 {
    return Err(Failure::Storage);
  }
  Ok(score as u64)
}

/// Encodes a coordinate into Valkey's 11-character base32 geohash string.
pub(super) fn encode_geohash_str(coord: Coord) -> [u8; 11] {
  let bits = encode_in_bounds(coord, &FULL_BOUNDS, GEO_STEP_MAX);
  let mut out = [b'0'; 11];
  for (idx, slot) in out.iter_mut().enumerate() {
    if idx == 10 {
      *slot = GEO_ALPHABET[0];
    } else {
      let shift = 52 - ((idx + 1) * 5);
      let alpha_idx = ((bits >> shift) & 0x1f) as usize;
      *slot = GEO_ALPHABET[alpha_idx];
    }
  }
  out
}

/// Computes the great-circle distance in meters using Valkey's Haversine formula.
pub(super) fn distance_meters(a: Coord, b: Coord) -> f64 {
  if a == b {
    return 0.0;
  }
  let lon1 = a.lon.to_radians();
  let lat1 = a.lat.to_radians();
  let lon2 = b.lon.to_radians();
  let lat2 = b.lat.to_radians();
  let v = ((lon2 - lon1) * 0.5).sin();
  let u = ((lat2 - lat1) * 0.5).sin();
  let root = (u * u + lat1.cos() * lat2.cos() * v * v)
    .clamp(0.0, 1.0)
    .sqrt();
  let dist = 2.0 * EARTH_RADIUS_M * root.asin();
  if dist == 0.0 { 0.0 } else { dist }
}

/// Returns the distance in meters if `point` lies within `radius_m` of `center`.
pub(super) fn in_radius(center: Coord, point: Coord, radius_m: f64) -> Option<f64> {
  let dist = distance_meters(center, point);
  (dist <= radius_m).then_some(dist)
}

/// Returns the distance in meters if `point` lies within the centered box.
pub(super) fn in_box(center: Coord, point: Coord, width_m: f64, height_m: f64) -> Option<f64> {
  let half_w = width_m * 0.5;
  let half_h = height_m * 0.5;
  let lon_dist = distance_meters(
    center,
    Coord {
      lon: point.lon,
      lat: center.lat,
    },
  );
  if lon_dist > half_w {
    return None;
  }
  let lat_dist = distance_meters(
    center,
    Coord {
      lon: center.lon,
      lat: point.lat,
    },
  );
  if lat_dist > half_h {
    return None;
  }
  Some(distance_meters(center, point))
}

/// Computes the 3D spherical mean centroid of polygon vertices matching Valkey 9.2.2.
pub(super) fn polygon_centroid(vertices: &[Coord]) -> Coord {
  if vertices.is_empty() {
    return Coord { lon: 0.0, lat: 0.0 };
  }
  let mut sx = 0.0;
  let mut sy = 0.0;
  let mut sz = 0.0;
  for v in vertices {
    let lon = v.lon.to_radians();
    let lat = v.lat.to_radians();
    let cos_lat = lat.cos();
    sx += cos_lat * lon.cos();
    sy += cos_lat * lon.sin();
    sz += lat.sin();
  }
  let n = vertices.len() as f64;
  sx /= n;
  sy /= n;
  sz /= n;
  let horiz = sx.hypot(sy);
  if horiz == 0.0 && sz == 0.0 {
    return Coord { lon: 0.0, lat: 0.0 };
  }
  Coord {
    lon: sy.atan2(sx).to_degrees(),
    lat: sz.atan2(horiz).to_degrees(),
  }
}

fn polygon_wraps_antimeridian(vertices: &[Coord]) -> bool {
  let Some(&first) = vertices.first() else {
    return false;
  };
  let mut prev = first.lon;
  for v in &vertices[1..] {
    if (v.lon - prev).abs() > 180.0 {
      return true;
    }
    prev = v.lon;
  }
  (first.lon - prev).abs() > 180.0
}

fn shift_lon_360(coord: Coord, shift: bool) -> Coord {
  if shift && coord.lon < 0.0 {
    Coord {
      lon: coord.lon + 360.0,
      lat: coord.lat,
    }
  } else {
    coord
  }
}

fn point_on_segment(p: Coord, a: Coord, b: Coord) -> bool {
  let cross = (p.lat - a.lat) * (b.lon - a.lon) - (p.lon - a.lon) * (b.lat - a.lat);
  if cross.abs() > SEG_EPS {
    return false;
  }
  let min_lon = a.lon.min(b.lon) - SEG_EPS;
  let max_lon = a.lon.max(b.lon) + SEG_EPS;
  let min_lat = a.lat.min(b.lat) - SEG_EPS;
  let max_lat = a.lat.max(b.lat) + SEG_EPS;
  p.lon >= min_lon && p.lon <= max_lon && p.lat >= min_lat && p.lat <= max_lat
}

/// Checks whether `point` lies inside or on the boundary of a polygon.
///
/// When any polygon edge crosses the antimeridian, all coordinates are shifted
/// into `[0, 360)` consistently so points on the far side of the globe are
/// never split across edges.
pub(super) fn in_polygon(point: Coord, vertices: &[Coord]) -> bool {
  let len = vertices.len();
  if len < 3 {
    return false;
  }
  let shift = polygon_wraps_antimeridian(vertices);
  let p = shift_lon_360(point, shift);
  let mut inside = false;
  let mut prev = shift_lon_360(vertices[len - 1], shift);
  for &raw_curr in vertices {
    let curr = shift_lon_360(raw_curr, shift);
    if point_on_segment(p, prev, curr) {
      return true;
    }
    let crosses_y = (prev.lat > p.lat) != (curr.lat > p.lat);
    if crosses_y {
      let x_int = (curr.lon - prev.lon) * (p.lat - prev.lat) / (curr.lat - prev.lat) + prev.lon;
      if p.lon < x_int {
        inside = !inside;
      }
    }
    prev = curr;
  }
  inside
}

fn estimate_step(radius_m: f64, lat: f64) -> u8 {
  if !radius_m.is_finite() || radius_m <= 0.0 {
    return GEO_STEP_MAX;
  }
  let mut step = 1_u8;
  let mut search = radius_m * 2.0;
  while search < MERCATOR_MAX && step < GEO_STEP_MAX {
    search *= 2.0;
    step += 1;
  }
  step = step.saturating_sub(2);
  if !(-66.0..=66.0).contains(&lat) {
    step = step.saturating_sub(1);
    if !(-80.0..=80.0).contains(&lat) {
      step = step.saturating_sub(1);
    }
  }
  step.clamp(1, GEO_STEP_MAX)
}

fn full_range() -> Vec<HashRange> {
  vec![HashRange {
    min: 0,
    max: GEO_MAX_HASH,
  }]
}

fn merge_ranges(mut ranges: Vec<HashRange>) -> Vec<HashRange> {
  if ranges.len() <= 1 {
    return ranges;
  }
  ranges.sort_unstable_by_key(|r| (r.min, r.max));
  let mut merged: Vec<HashRange> = Vec::with_capacity(ranges.len());
  for range in ranges {
    if let Some(last) = merged.last_mut()
      && range.min <= last.max
    {
      last.max = last.max.max(range.max);
    } else {
      merged.push(range);
    }
  }
  merged
}

/// Builds merged 52-bit geohash ranges from a 3x3 cell neighborhood around `center`.
///
/// Decrements `step` until a single cell spans at least `(dlon_deg, dlat_deg)`
/// so the 3x3 grid covers `[center - dlon_deg, center + dlon_deg]` with margin.
fn cell_ranges_for_bbox(
  center: Coord,
  dlon_deg: f64,
  dlat_deg: f64,
  mut step: u8,
) -> Vec<HashRange> {
  if !dlon_deg.is_finite()
    || !dlat_deg.is_finite()
    || dlon_deg >= 180.0
    || dlat_deg >= (GEO_LAT_MAX - GEO_LAT_MIN) * 0.5
    || center.lat + dlat_deg >= GEO_LAT_MAX
    || center.lat - dlat_deg <= GEO_LAT_MIN
  {
    return full_range();
  }
  let lat_span = GEO_LAT_MAX - GEO_LAT_MIN;
  while step > 1 {
    let scale = f64::from(1_u32 << step);
    if 360.0 / scale >= dlon_deg && lat_span / scale >= dlat_deg {
      break;
    }
    step -= 1;
  }
  if step <= 1 {
    return full_range();
  }
  let grid = 1_u32 << step;
  let max_idx = grid - 1;
  let lat_idx = axis_index(center.lat, GEO_LAT_MIN, GEO_LAT_MAX, step);
  let lon_idx = axis_index(center.lon, GEO_LONG_MIN, GEO_LONG_MAX, step);
  let shift = u32::from(GEO_STEP_MAX - step) * 2;
  let mut ranges = Vec::with_capacity(9);
  for dlat in -1_i64..=1 {
    let nlat = i64::from(lat_idx) + dlat;
    if !(0..=i64::from(max_idx)).contains(&nlat) {
      continue;
    }
    for dlon in -1_i64..=1 {
      let nlon = (i64::from(lon_idx) + dlon).rem_euclid(i64::from(grid));
      let prefix = interleave64(nlat as u32, nlon as u32);
      let min = prefix << shift;
      let max = (prefix + 1) << shift;
      ranges.push(HashRange { min, max });
    }
  }
  merge_ranges(ranges)
}

/// Computes candidate 52-bit geohash ranges covering a circle search.
pub(super) fn radius_ranges(center: Coord, radius_m: f64) -> Vec<HashRange> {
  if radius_m <= 0.0 {
    return cell_ranges_for_bbox(center, 0.0, 0.0, GEO_STEP_MAX);
  }
  let ang = radius_m / EARTH_RADIUS_M;
  if ang >= 1.5 {
    return full_range();
  }
  let dlat_deg = ang.to_degrees();
  let extreme_lat = (center.lat.abs() + dlat_deg).min(90.0).to_radians();
  let cos_lat = extreme_lat.cos();
  if cos_lat <= ang.sin() {
    return full_range();
  }
  let dlon_deg = (ang.sin() / cos_lat).asin().to_degrees();
  let step = estimate_step(radius_m, center.lat);
  cell_ranges_for_bbox(center, dlon_deg, dlat_deg, step)
}

/// Computes candidate 52-bit geohash ranges covering a rectangular box search.
pub(super) fn box_ranges(center: Coord, width_m: f64, height_m: f64) -> Vec<HashRange> {
  let half_w = width_m * 0.5;
  let half_h = height_m * 0.5;
  if half_w <= 0.0 && half_h <= 0.0 {
    return cell_ranges_for_bbox(center, 0.0, 0.0, GEO_STEP_MAX);
  }
  let dlat_deg = (half_h / EARTH_RADIUS_M).to_degrees();
  let cos_lat = center.lat.to_radians().cos();
  let sin_w = (half_w / (2.0 * EARTH_RADIUS_M)).sin();
  if cos_lat <= 0.0 || sin_w / cos_lat >= 1.0 || half_w / (2.0 * EARTH_RADIUS_M) >= 1.5 {
    return full_range();
  }
  let dlon_deg = (2.0 * (sin_w / cos_lat).asin()).to_degrees();
  let step = estimate_step(half_w.hypot(half_h), center.lat);
  cell_ranges_for_bbox(center, dlon_deg, dlat_deg, step)
}

/// Computes candidate 52-bit geohash ranges covering a polygon's bounding box.
pub(super) fn polygon_ranges(vertices: &[Coord]) -> Vec<HashRange> {
  let Some(&first) = vertices.first() else {
    return Vec::new();
  };
  let mut min_lat = first.lat;
  let mut max_lat = first.lat;
  let mut min_lon = first.lon;
  let mut max_lon = first.lon;
  let mut wraps = false;
  let mut prev_lon = first.lon;
  for v in &vertices[1..] {
    if (v.lon - prev_lon).abs() > 180.0 {
      wraps = true;
    }
    prev_lon = v.lon;
    min_lat = min_lat.min(v.lat);
    max_lat = max_lat.max(v.lat);
    min_lon = min_lon.min(v.lon);
    max_lon = max_lon.max(v.lon);
  }
  if (first.lon - prev_lon).abs() > 180.0 {
    wraps = true;
  }
  if wraps || (max_lon - min_lon) >= 180.0 {
    return full_range();
  }
  let center = Coord {
    lon: (min_lon + max_lon) * 0.5,
    lat: (min_lat + max_lat) * 0.5,
  };
  let dlon_deg = (max_lon - min_lon) * 0.5;
  let dlat_deg = (max_lat - min_lat) * 0.5;
  let half_h = dlat_deg.to_radians() * EARTH_RADIUS_M;
  let half_w = dlon_deg.to_radians() * EARTH_RADIUS_M * center.lat.to_radians().cos().abs();
  let step = estimate_step(half_w.hypot(half_h), center.lat);
  cell_ranges_for_bbox(center, dlon_deg, dlat_deg, step)
}
