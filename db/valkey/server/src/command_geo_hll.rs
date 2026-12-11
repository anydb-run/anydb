//! Valkey HyperLogLog and geospatial command dispatch over [`ValkeyStore`].

use anydb_kv::KvClient;
use anydb_valkey_store::{
  GeoAddCfg, GeoFrom, GeoItem, GeoSearchCfg, GeoShape, GeoSort, GeoUnit, HLL_DENSE_BYTES,
  ValkeyType,
};

use crate::{
  backend::StoreCtx,
  command_search::{index_err, sync_delete},
  command_store::{
    arity_err, bool_reply, format_f64, integer_reply, parse_f64, parse_i64, store_err, syntax_err,
  },
  command_zset::wake_pop_waiter,
  error::Result,
  reply::ReplySink,
};

/// Approximate logical payload bytes of one stored geo member.
const GEO_MEMBER_BYTE_EST: usize = 16;

/// Executes one HLL or geo command or returns `false` when `name` is not one.
pub(crate) async fn exec_geo_hll_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"PFADD") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, b"PFADD");
    };
    let item_li = arg_li.get(1..).unwrap_or(&[]);
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.pfadd(key, item_li).await {
      Ok(changed) => {
        if changed {
          let written: usize = item_li.iter().map(Vec::len).sum();
          ctx.add_written(written);
        }
        bool_reply(sink, changed)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"PFCOUNT") {
    if arg_li.is_empty() {
      return arity_err(sink, b"PFCOUNT");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.pfcount(arg_li).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"PFMERGE") {
    let Some(dst) = arg_li.first() else {
      return arity_err(sink, b"PFMERGE");
    };
    let src_li = arg_li.get(1..).unwrap_or(&[]);
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    // A HyperLogLog is not a plain string container, so its payload is bounded
    // by the dense register array rather than by `STRLEN`.
    let before = match handle.type_of(dst).await {
      Ok(Some(ValkeyType::Hll)) => HLL_DENSE_BYTES,
      Ok(_) => 0,
      Err(err) => return store_err(sink, err),
    };
    return match handle.pfmerge(dst, src_li).await {
      Ok(()) => {
        ctx.add_logical(
          i64::try_from(HLL_DENSE_BYTES).unwrap_or(i64::MAX)
            - i64::try_from(before).unwrap_or(i64::MAX),
        );
        // The destination is now an HLL, so any indexed container it replaced
        // must leave the search engine.
        if let Err(err) = sync_delete(ctx, dst).await {
          return index_err(sink, err);
        }
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"GEOADD") {
    return cmd_geoadd(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"GEOPOS") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, b"GEOPOS");
    };
    let member_li = arg_li.get(1..).unwrap_or(&[]);
    if member_li.is_empty() {
      return arity_err(sink, b"GEOPOS");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.geopos(key, member_li).await {
      Ok(pos_li) => {
        sink.array_len(pos_li.len())?;
        for pos in pos_li {
          match pos {
            Some(pos) => {
              sink.array_len(2)?;
              put_coord(sink, pos.lon, pos.lat)?;
              sink.end()?;
            }
            None => sink.null()?,
          }
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"GEODIST") {
    return cmd_geodist(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"GEOHASH") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, b"GEOHASH");
    };
    let member_li = arg_li.get(1..).unwrap_or(&[]);
    if member_li.is_empty() {
      return arity_err(sink, b"GEOHASH");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.geohash(key, member_li).await {
      Ok(hash_li) => {
        sink.array_len(hash_li.len())?;
        for hash in hash_li {
          sink.bulk(hash.as_deref().map(str::as_bytes))?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"GEOSEARCH") {
    return cmd_geosearch(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"GEOSEARCHSTORE") {
    return cmd_geosearch_store(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Serves `GEOADD key [NX|XX] [CH] longitude latitude member ...`.
async fn cmd_geoadd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"GEOADD");
  };
  let mut cfg = GeoAddCfg::default();
  let mut idx = 1_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"NX") {
      cfg.nx = true;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      cfg.xx = true;
    } else if opt.eq_ignore_ascii_case(b"CH") {
      cfg.ch = true;
    } else {
      break;
    }
    idx += 1;
  }
  let rest = arg_li.get(idx..).unwrap_or(&[]);
  if rest.is_empty() || !rest.len().is_multiple_of(3) {
    return arity_err(sink, b"GEOADD");
  }
  let mut item_li = Vec::with_capacity(rest.len() / 3);
  let mut written = 0_usize;
  for triple in rest.as_chunks::<3>().0 {
    let (Some(lon), Some(lat)) = (parse_f64(&triple[0]), parse_f64(&triple[1])) else {
      sink.error_body(b"ERR value is not a valid float")?;
      return Ok(true);
    };
    written = written.saturating_add(triple[2].len()).saturating_add(8);
    item_li.push(GeoItem {
      lon,
      lat,
      member: triple[2].clone(),
    });
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.geoadd(key, &item_li, cfg).await {
    Ok(cnt) => {
      if cnt > 0 {
        ctx.add_written(written);
        wake_pop_waiter(ctx, key);
      }
      integer_reply(sink, cnt)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `GEODIST key member1 member2 [unit]`.
async fn cmd_geodist<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(first), Some(second)) = (arg_li.first(), arg_li.get(1), arg_li.get(2))
  else {
    return arity_err(sink, b"GEODIST");
  };
  let unit = match arg_li.get(3) {
    Some(raw) => match parse_geo_unit(raw) {
      Some(unit) => unit,
      None => {
        sink.error_body(b"ERR unsupported unit provided. please use m, km, ft, mi")?;
        return Ok(true);
      }
    },
    None => GeoUnit::Meter,
  };
  if arg_li.len() > 4 {
    return arity_err(sink, b"GEODIST");
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.geodist(key, first, second, unit).await {
    Ok(Some(dist)) => {
      let text = format_f64(dist);
      sink.bulk(Some(text.as_bytes()))?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `GEOSEARCH key <from> <by> [ASC|DESC] [COUNT n [ANY]] [WITH*]`.
async fn cmd_geosearch<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"GEOSEARCH");
  };
  let Some((cfg, _)) = parse_geo_search(&arg_li[1..], true) else {
    sink.error_body(b"ERR syntax error")?;
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.geosearch(key, &cfg).await {
    Ok(result_li) => {
      sink.array_len(result_li.len())?;
      // Without a WITH* option every element is a flat member bulk string; the
      // nested `[member, ...]` form is only used when an extra attribute exists.
      let detailed = cfg.with_dist || cfg.with_hash || cfg.with_coord;
      for result in result_li {
        if !detailed {
          sink.bulk(Some(&result.member))?;
          continue;
        }
        let cap = 1
          + usize::from(result.dist.is_some())
          + usize::from(result.hash.is_some())
          + usize::from(result.coord.is_some());
        sink.array_len(cap)?;
        sink.bulk(Some(&result.member))?;
        if let Some(dist) = result.dist {
          sink.bulk(Some(format_f64(dist).as_bytes()))?;
        }
        if let Some(hash) = result.hash {
          sink.integer(i64::try_from(hash).unwrap_or(i64::MAX))?;
        }
        if let Some(pos) = result.coord {
          sink.array_len(2)?;
          put_coord(sink, pos.lon, pos.lat)?;
          sink.end()?;
        }
        sink.end()?;
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `GEOSEARCHSTORE destination source <from> <by> [ASC|DESC] ...`.
async fn cmd_geosearch_store<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(dst), Some(src)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"GEOSEARCHSTORE");
  };
  let rest = arg_li.get(2..).unwrap_or(&[]);
  let Some((cfg, store_dist)) = parse_geo_search(rest, false) else {
    return syntax_err(sink);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.geosearch_store(dst, src, &cfg, store_dist).await {
    Ok(cnt) => {
      if cnt > 0 {
        ctx.add_written(
          usize::try_from(cnt)
            .unwrap_or(usize::MAX)
            .saturating_mul(GEO_MEMBER_BYTE_EST),
        );
        wake_pop_waiter(ctx, dst);
      }
      // The destination is now a sorted set, so a Hash or JSON document it
      // replaced must leave the search engine.
      if let Err(err) = sync_delete(ctx, dst).await {
        return index_err(sink, err);
      }
      integer_reply(sink, cnt)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Parses the shared `GEOSEARCH` option block after the key.
///
/// Returns the parsed configuration and whether `STOREDIST` was present. The
/// write form accepts `STOREDIST` at any option position, while the read form
/// rejects it with the other write-only tokens.
fn parse_geo_search(arg_li: &[Vec<u8>], reply_options: bool) -> Option<(GeoSearchCfg, bool)> {
  let mut idx = 0_usize;
  let from = match arg_li.get(idx)? {
    flag if flag.eq_ignore_ascii_case(b"FROMMEMBER") => {
      let member = arg_li.get(idx + 1)?.clone();
      idx += 2;
      GeoFrom::Member(member)
    }
    flag if flag.eq_ignore_ascii_case(b"FROMLONLAT") => {
      let lon = parse_f64(arg_li.get(idx + 1)?)?;
      let lat = parse_f64(arg_li.get(idx + 2)?)?;
      idx += 3;
      GeoFrom::LonLat { lon, lat }
    }
    _ => return None,
  };
  let (shape, unit) = match arg_li.get(idx)? {
    flag if flag.eq_ignore_ascii_case(b"BYRADIUS") => {
      let radius = parse_f64(arg_li.get(idx + 1)?)?;
      let unit = parse_geo_unit(arg_li.get(idx + 2)?)?;
      idx += 3;
      (GeoShape::Radius { radius }, unit)
    }
    flag if flag.eq_ignore_ascii_case(b"BYBOX") => {
      let width = parse_f64(arg_li.get(idx + 1)?)?;
      let height = parse_f64(arg_li.get(idx + 2)?)?;
      let unit = parse_geo_unit(arg_li.get(idx + 3)?)?;
      idx += 4;
      (GeoShape::Box { width, height }, unit)
    }
    _ => return None,
  };
  let mut cfg = GeoSearchCfg {
    from,
    shape,
    unit,
    sort: None,
    count: None,
    with_coord: false,
    with_dist: false,
    with_hash: false,
  };
  let mut store_dist = false;
  while let Some(token) = arg_li.get(idx) {
    if token.eq_ignore_ascii_case(b"ASC") {
      cfg.sort = Some(GeoSort::Asc);
      idx += 1;
    } else if token.eq_ignore_ascii_case(b"DESC") {
      cfg.sort = Some(GeoSort::Desc);
      idx += 1;
    } else if token.eq_ignore_ascii_case(b"COUNT") {
      let count = usize::try_from(parse_i64(arg_li.get(idx + 1)?)?).ok()?;
      let mut any = false;
      idx += 2;
      if let Some(flag) = arg_li.get(idx)
        && flag.eq_ignore_ascii_case(b"ANY")
      {
        any = true;
        idx += 1;
      }
      cfg.count = Some((count, any));
    } else if reply_options && token.eq_ignore_ascii_case(b"WITHCOORD") {
      cfg.with_coord = true;
      idx += 1;
    } else if reply_options && token.eq_ignore_ascii_case(b"WITHDIST") {
      cfg.with_dist = true;
      idx += 1;
    } else if reply_options && token.eq_ignore_ascii_case(b"WITHHASH") {
      cfg.with_hash = true;
      idx += 1;
    } else if !reply_options && token.eq_ignore_ascii_case(b"STOREDIST") {
      store_dist = true;
      idx += 1;
    } else {
      return None;
    }
  }
  Some((cfg, store_dist))
}

/// Parses one geo distance unit.
fn parse_geo_unit(raw: &[u8]) -> Option<GeoUnit> {
  if raw.eq_ignore_ascii_case(b"m") {
    Some(GeoUnit::Meter)
  } else if raw.eq_ignore_ascii_case(b"km") {
    Some(GeoUnit::Kilometer)
  } else if raw.eq_ignore_ascii_case(b"mi") {
    Some(GeoUnit::Mile)
  } else if raw.eq_ignore_ascii_case(b"ft") {
    Some(GeoUnit::Foot)
  } else {
    None
  }
}

/// Writes one longitude/latitude pair as two bulk strings.
fn put_coord(sink: &mut ReplySink<'_>, lon: f64, lat: f64) -> Result<()> {
  let lon = format_f64(lon);
  let lat = format_f64(lat);
  sink.bulk(Some(lon.as_bytes()))?;
  sink.bulk(Some(lat.as_bytes()))
}
