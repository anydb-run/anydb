//! Argument parsing and option validation for all 10 Valkey Geo commands.

use anydb_valkey_proto::CmdArg;

use super::hash::{Coord, Unit, validate_coord};
use crate::{
  Failure, Result,
  storage::{SYNTAX, float, number},
};

const INVALID_UNIT: Failure =
  Failure::Command("ERR unsupported unit provided. please use M, KM, FT, MI");
const NEG_RADIUS: Failure = Failure::Command("ERR radius cannot be negative");
const NEG_BOX: Failure = Failure::Command("ERR height or width cannot be negative");
const BAD_COUNT: Failure = Failure::Command("ERR COUNT must be > 0");
const ANY_NEEDS_COUNT: Failure = Failure::Command("ERR the ANY option requires the COUNT option");
const STORE_WITH_OPTS: Failure = Failure::Command(
  "ERR STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options",
);
const BAD_ORIGIN: Failure =
  Failure::Command("ERR exactly one of FROMMEMBER or FROMLONLAT must be specified");
const BAD_SHAPE: Failure =
  Failure::Command("ERR exactly one of BYRADIUS, BYBOX and BYPOLYGON must be specified");
const BAD_POLYGON: Failure = Failure::Command("ERR BYPOLYGON requires at least 3 vertices");
pub(super) const MISSING_MEMBER: Failure =
  Failure::Command("ERR could not decode requested zset member");

/// Dispatched command variants for all 10 Valkey 9.2.2 Geo commands.
#[derive(Clone, Copy)]
pub(in crate::storage) enum GeoCmd {
  Add,
  Dist,
  Hash,
  Pos,
  Radius,
  RadiusByMember,
  RadiusRo,
  RadiusByMemberRo,
  Search,
  SearchStore,
}

pub(super) struct GeoAddPlan<'a> {
  pub(super) key: &'a [u8],
  pub(super) nx: bool,
  pub(super) xx: bool,
  pub(super) ch: bool,
  pub(super) items: Vec<(Coord, &'a [u8])>,
}

pub(super) enum GeoOrigin<'a> {
  None,
  LonLat(Coord),
  Member(&'a [u8]),
}

pub(super) enum GeoShape {
  Radius { radius_m: f64 },
  Box { width_m: f64, height_m: f64 },
  Polygon { vertices: Vec<Coord> },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum GeoSort {
  None,
  Asc,
  Desc,
}

pub(super) struct GeoStore<'a> {
  pub(super) dest: &'a [u8],
  pub(super) store_dist: bool,
}

#[derive(Clone, Copy, Default)]
pub(super) struct GeoReplyOpts {
  pub(super) with_coord: bool,
  pub(super) with_dist: bool,
  pub(super) with_hash: bool,
}

impl GeoReplyOpts {
  pub(super) fn any_with(self) -> bool {
    self.with_coord || self.with_dist || self.with_hash
  }
}

pub(super) struct GeoQuery<'a> {
  pub(super) src: &'a [u8],
  pub(super) origin: GeoOrigin<'a>,
  pub(super) shape: GeoShape,
  pub(super) unit: Unit,
  pub(super) sort: GeoSort,
  pub(super) count: Option<usize>,
  pub(super) any: bool,
  pub(super) reply: GeoReplyOpts,
  pub(super) store: Option<GeoStore<'a>>,
}

fn parse_unit(raw: &[u8]) -> Result<Unit> {
  Unit::parse(raw).ok_or(INVALID_UNIT)
}

fn parse_coord_pair(lon_raw: &[u8], lat_raw: &[u8]) -> Result<Coord> {
  let lon = float(lon_raw)?;
  let lat = float(lat_raw)?;
  validate_coord(lon, lat)
}

fn parse_nonneg_float(raw: &[u8], err: Failure) -> Result<f64> {
  let value = float(raw)?;
  if !value.is_finite() || value < 0.0 {
    return Err(err);
  }
  Ok(value)
}

fn parse_count(raw: &[u8]) -> Result<usize> {
  let count = number::<i64>(raw)?;
  if count <= 0 {
    return Err(BAD_COUNT);
  }
  usize::try_from(count).map_err(|_| BAD_COUNT)
}

pub(super) fn parse_geoadd<'a>(args: &'a [CmdArg<'_>]) -> Result<GeoAddPlan<'a>> {
  let key = args.first().ok_or(SYNTAX)?.as_bytes();
  let mut nx = false;
  let mut xx = false;
  let mut ch = false;
  let mut idx = 1_usize;
  while let Some(arg) = args.get(idx) {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"NX") {
      nx = true;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      xx = true;
    } else if opt.eq_ignore_ascii_case(b"CH") {
      ch = true;
    } else {
      break;
    }
    idx += 1;
  }
  if nx && xx {
    return Err(SYNTAX);
  }
  let rest = &args[idx..];
  if rest.len() < 3 || !rest.len().is_multiple_of(3) {
    return Err(SYNTAX);
  }
  let mut items = Vec::with_capacity(rest.len() / 3);
  for triplet in rest.as_chunks::<3>().0 {
    let coord = parse_coord_pair(triplet[0].as_bytes(), triplet[1].as_bytes())?;
    items.push((coord, triplet[2].as_bytes()));
  }
  Ok(GeoAddPlan {
    key,
    nx,
    xx,
    ch,
    items,
  })
}

pub(super) type GeoDistArgs<'a> = (&'a [u8], &'a [u8], &'a [u8], Unit);

pub(super) fn parse_geodist<'a>(args: &'a [CmdArg<'_>]) -> Result<GeoDistArgs<'a>> {
  match args {
    [key, m1, m2] => Ok((key.as_bytes(), m1.as_bytes(), m2.as_bytes(), Unit::Meters)),
    [key, m1, m2, unit] => Ok((
      key.as_bytes(),
      m1.as_bytes(),
      m2.as_bytes(),
      parse_unit(unit.as_bytes())?,
    )),
    _ => Err(SYNTAX),
  }
}

fn parse_common_tail_opt(
  args: &[CmdArg<'_>],
  idx: &mut usize,
  sort: &mut GeoSort,
  count: &mut Option<usize>,
  any: &mut bool,
) -> Result<bool> {
  let opt = args[*idx].as_bytes();
  if opt.eq_ignore_ascii_case(b"ASC") {
    *sort = GeoSort::Asc;
  } else if opt.eq_ignore_ascii_case(b"DESC") {
    *sort = GeoSort::Desc;
  } else if opt.eq_ignore_ascii_case(b"COUNT") {
    *idx += 1;
    let raw = args.get(*idx).ok_or(SYNTAX)?.as_bytes();
    *count = Some(parse_count(raw)?);
    if let Some(next) = args.get(*idx + 1)
      && next.as_bytes().eq_ignore_ascii_case(b"ANY")
    {
      *any = true;
      *idx += 1;
    }
  } else if opt.eq_ignore_ascii_case(b"ANY") {
    *any = true;
  } else {
    return Ok(false);
  }
  *idx += 1;
  Ok(true)
}

fn parse_with_opt(opt: &[u8], reply: &mut GeoReplyOpts) -> bool {
  if opt.eq_ignore_ascii_case(b"WITHCOORD") {
    reply.with_coord = true;
    true
  } else if opt.eq_ignore_ascii_case(b"WITHDIST") {
    reply.with_dist = true;
    true
  } else if opt.eq_ignore_ascii_case(b"WITHHASH") {
    reply.with_hash = true;
    true
  } else {
    false
  }
}

pub(super) fn parse_georadius<'a>(
  args: &'a [CmdArg<'_>],
  by_member: bool,
  read_only: bool,
) -> Result<GeoQuery<'a>> {
  let src = args.first().ok_or(SYNTAX)?.as_bytes();
  let (origin, mut idx) = if by_member {
    let member = args.get(1).ok_or(SYNTAX)?.as_bytes();
    (GeoOrigin::Member(member), 2_usize)
  } else {
    let lon_raw = args.get(1).ok_or(SYNTAX)?.as_bytes();
    let lat_raw = args.get(2).ok_or(SYNTAX)?.as_bytes();
    (
      GeoOrigin::LonLat(parse_coord_pair(lon_raw, lat_raw)?),
      3_usize,
    )
  };
  let radius_raw = args.get(idx).ok_or(SYNTAX)?.as_bytes();
  let radius = parse_nonneg_float(radius_raw, NEG_RADIUS)?;
  let unit = parse_unit(args.get(idx + 1).ok_or(SYNTAX)?.as_bytes())?;
  idx += 2;
  let mut sort = GeoSort::None;
  let mut count = None;
  let mut any = false;
  let mut reply = GeoReplyOpts::default();
  let mut store: Option<GeoStore<'a>> = None;
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if parse_with_opt(opt, &mut reply) {
      idx += 1;
      continue;
    }
    if parse_common_tail_opt(args, &mut idx, &mut sort, &mut count, &mut any)? {
      continue;
    }
    if !read_only && opt.eq_ignore_ascii_case(b"STORE") {
      idx += 1;
      let dest = args.get(idx).ok_or(SYNTAX)?.as_bytes();
      store = Some(GeoStore {
        dest,
        store_dist: false,
      });
      idx += 1;
      continue;
    }
    if !read_only && opt.eq_ignore_ascii_case(b"STOREDIST") {
      idx += 1;
      let dest = args.get(idx).ok_or(SYNTAX)?.as_bytes();
      store = Some(GeoStore {
        dest,
        store_dist: true,
      });
      idx += 1;
      continue;
    }
    return Err(SYNTAX);
  }
  if any && count.is_none() {
    return Err(ANY_NEEDS_COUNT);
  }
  if store.is_some() && reply.any_with() {
    return Err(STORE_WITH_OPTS);
  }
  if count.is_some() && !any && sort == GeoSort::None {
    sort = GeoSort::Asc;
  }
  Ok(GeoQuery {
    src,
    origin,
    shape: GeoShape::Radius {
      radius_m: unit.to_meters(radius),
    },
    unit,
    sort,
    count,
    any,
    reply,
    store,
  })
}

fn parse_polygon_vertices(args: &[CmdArg<'_>], idx: &mut usize) -> Result<Vec<Coord>> {
  let raw_n = args.get(*idx).ok_or(SYNTAX)?.as_bytes();
  let n = number::<i64>(raw_n)?;
  if n < 3 {
    return Err(BAD_POLYGON);
  }
  let count = usize::try_from(n).map_err(|_| BAD_POLYGON)?;
  let coord_len = count.checked_mul(2).ok_or(SYNTAX)?;
  let start = idx.checked_add(1).ok_or(SYNTAX)?;
  let end = start.checked_add(coord_len).ok_or(SYNTAX)?;
  let slice = args.get(start..end).ok_or(SYNTAX)?;
  let mut vertices = Vec::with_capacity(count);
  for pair in slice.as_chunks::<2>().0 {
    vertices.push(parse_coord_pair(pair[0].as_bytes(), pair[1].as_bytes())?);
  }
  *idx = end;
  Ok(vertices)
}

fn set_shape(
  slot: &mut Option<GeoShape>,
  next: GeoShape,
  allow_replace_polygon: bool,
) -> Result<()> {
  if let Some(existing) = slot {
    if allow_replace_polygon && matches!(existing, GeoShape::Polygon { .. }) {
      *existing = next;
      return Ok(());
    }
    return Err(SYNTAX);
  }
  *slot = Some(next);
  Ok(())
}

pub(super) fn parse_geosearch<'a>(args: &'a [CmdArg<'_>], is_store: bool) -> Result<GeoQuery<'a>> {
  let (src, mut store, mut idx) = if is_store {
    let dest = args.first().ok_or(SYNTAX)?.as_bytes();
    let src = args.get(1).ok_or(SYNTAX)?.as_bytes();
    (
      src,
      Some(GeoStore {
        dest,
        store_dist: false,
      }),
      2_usize,
    )
  } else {
    (args.first().ok_or(SYNTAX)?.as_bytes(), None, 1_usize)
  };
  let mut origin = GeoOrigin::None;
  let mut shape: Option<GeoShape> = None;
  let mut unit = Unit::Meters;
  let mut sort = GeoSort::None;
  let mut count = None;
  let mut any = false;
  let mut reply = GeoReplyOpts::default();
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if opt.eq_ignore_ascii_case(b"FROMMEMBER") {
      if !matches!(origin, GeoOrigin::None) {
        return Err(SYNTAX);
      }
      idx += 1;
      origin = GeoOrigin::Member(args.get(idx).ok_or(SYNTAX)?.as_bytes());
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"FROMLONLAT") {
      if !matches!(origin, GeoOrigin::None) {
        return Err(SYNTAX);
      }
      let lon = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      let lat = args.get(idx + 2).ok_or(SYNTAX)?.as_bytes();
      origin = GeoOrigin::LonLat(parse_coord_pair(lon, lat)?);
      idx += 3;
    } else if opt.eq_ignore_ascii_case(b"BYRADIUS") {
      let radius = parse_nonneg_float(args.get(idx + 1).ok_or(SYNTAX)?.as_bytes(), NEG_RADIUS)?;
      unit = parse_unit(args.get(idx + 2).ok_or(SYNTAX)?.as_bytes())?;
      set_shape(
        &mut shape,
        GeoShape::Radius {
          radius_m: unit.to_meters(radius),
        },
        false,
      )?;
      idx += 3;
    } else if opt.eq_ignore_ascii_case(b"BYBOX") {
      let width = parse_nonneg_float(args.get(idx + 1).ok_or(SYNTAX)?.as_bytes(), NEG_BOX)?;
      let height = parse_nonneg_float(args.get(idx + 2).ok_or(SYNTAX)?.as_bytes(), NEG_BOX)?;
      unit = parse_unit(args.get(idx + 3).ok_or(SYNTAX)?.as_bytes())?;
      set_shape(
        &mut shape,
        GeoShape::Box {
          width_m: unit.to_meters(width),
          height_m: unit.to_meters(height),
        },
        false,
      )?;
      idx += 4;
    } else if opt.eq_ignore_ascii_case(b"BYPOLYGON") {
      idx += 1;
      let vertices = parse_polygon_vertices(args, &mut idx)?;
      set_shape(&mut shape, GeoShape::Polygon { vertices }, true)?;
    } else if !is_store && parse_with_opt(opt, &mut reply) {
      idx += 1;
    } else if is_store && opt.eq_ignore_ascii_case(b"STOREDIST") {
      if let Some(target) = store.as_mut() {
        target.store_dist = true;
      }
      idx += 1;
    } else if parse_common_tail_opt(args, &mut idx, &mut sort, &mut count, &mut any)? {
      continue;
    } else {
      return Err(SYNTAX);
    }
  }
  let shape = shape.ok_or(BAD_SHAPE)?;
  match (&shape, &origin) {
    (GeoShape::Polygon { .. }, GeoOrigin::None) => {}
    (GeoShape::Polygon { .. }, _) => return Err(SYNTAX),
    (_, GeoOrigin::None) => return Err(BAD_ORIGIN),
    _ => {}
  }
  if any && count.is_none() {
    return Err(ANY_NEEDS_COUNT);
  }
  if count.is_some() && !any && sort == GeoSort::None {
    sort = GeoSort::Asc;
  }
  Ok(GeoQuery {
    src,
    origin,
    shape,
    unit,
    sort,
    count,
    any,
    reply,
    store,
  })
}
