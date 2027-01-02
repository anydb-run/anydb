//! Valkey Geo commands backed directly by the dual-index sorted-set layout.

mod hash;
mod parse;

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use hash::{
  Coord, GEO_MAX_HASH, HashRange, Unit, box_ranges, decode_geohash, distance_meters,
  encode_geohash, encode_geohash_str, format_dist, in_box, in_polygon, in_radius, polygon_centroid,
  polygon_ranges, radius_ranges, score_to_hash,
};
use ihash::{HashMap, HashMapExt};
pub(super) use parse::GeoCmd;
use parse::{
  GeoOrigin, GeoQuery, GeoReplyOpts, GeoShape, GeoSort, GeoStore, MISSING_MEMBER, parse_geoadd,
  parse_geodist, parse_georadius, parse_geosearch,
};

use super::{
  Batch, Failure, Result, SYNTAX, TAG_ZSET, count_reply,
  inline_state::ZsetState,
  instance_subkey, instance_subkey_prefix, key,
  zset::{
    ZSET_MEMBER_TAG, ZSET_SCORE_TAG, batch_get_scores, decode_score_val, dedup_members,
    encode_ord_score, encode_score_val, parse_score_subkey, score_subkey,
  },
};
use crate::Access;

const SCAN_PAGE_LIMIT: usize = 1024;

struct GeoMatch {
  member: Vec<u8>,
  hash: u64,
  coord: Coord,
  dist_m: f64,
}

fn hash_to_score(hash: u64) -> Result<f64> {
  let hi = u32::try_from(hash >> 32).map_err(|_| Failure::Storage)?;
  let lo = u32::try_from(hash & u64::from(u32::MAX)).map_err(|_| Failure::Storage)?;
  Ok(f64::from(hi) * 4_294_967_296.0 + f64::from(lo))
}

fn score_bound_key(prefix: &[u8], bound_hash: u64) -> Result<Vec<u8>> {
  let ord = encode_ord_score(bound_hash as f64)?;
  let mut out = Vec::with_capacity(prefix.len() + ord.len());
  out.extend_from_slice(prefix);
  out.extend_from_slice(&ord);
  Ok(out)
}

fn filter_match(center: Coord, shape: &GeoShape, point: Coord) -> Option<f64> {
  match shape {
    GeoShape::Radius { radius_m } => in_radius(center, point, *radius_m),
    GeoShape::Box { width_m, height_m } => in_box(center, point, *width_m, *height_m),
    GeoShape::Polygon { vertices } => {
      in_polygon(point, vertices).then(|| distance_meters(center, point))
    }
  }
}

fn candidate_ranges(center: Coord, shape: &GeoShape) -> Vec<HashRange> {
  match shape {
    GeoShape::Radius { radius_m } => radius_ranges(center, *radius_m),
    GeoShape::Box { width_m, height_m } => box_ranges(center, *width_m, *height_m),
    GeoShape::Polygon { vertices } => polygon_ranges(vertices),
  }
}

async fn scan_geo_range<K: KvStore>(
  txn: &K::Txn,
  ctx: &ScanCtx<'_>,
  range: HashRange,
  matches: &mut Vec<GeoMatch>,
) -> Result<()> {
  let mut lo = score_bound_key(ctx.prefix, range.min)?;
  let hi = score_bound_key(ctx.prefix, range.max)?;
  let mut batch = KvBatch::new();
  loop {
    let scan = KeyRange::forward(lo.clone(), hi.clone(), SCAN_PAGE_LIMIT);
    let status = txn.scan_into(&scan, &mut batch, None).await?;
    for (full_key, _) in batch.iter() {
      let (score, member) = parse_score_subkey(ctx.prefix, full_key)?;
      if score < 0.0 || score >= GEO_MAX_HASH as f64 {
        continue;
      }
      let hash = score as u64;
      let coord = decode_geohash(hash);
      if let Some(dist_m) = filter_match(ctx.center, ctx.shape, coord) {
        matches.push(GeoMatch {
          member: member.to_vec(),
          hash,
          coord,
          dist_m,
        });
        if let Some(max_items) = ctx.early_limit
          && matches.len() >= max_items
        {
          return Ok(());
        }
      }
    }
    match status {
      ScanStatus::Exhausted => break,
      ScanStatus::More(_) => {
        let last = batch
          .iter()
          .last()
          .map(|(k, _)| k)
          .ok_or(Failure::Storage)?;
        // Advance strictly with `last || 0x00` so prefix-overlapping members are never skipped.
        let mut next = last.to_vec();
        next.push(0);
        if next >= hi {
          break;
        }
        lo = next;
      }
    }
  }
  Ok(())
}

struct ScanCtx<'a> {
  prefix: &'a [u8],
  center: Coord,
  shape: &'a GeoShape,
  early_limit: Option<usize>,
}

async fn collect_matches<K: KvStore>(txn: &K::Txn, ctx: &ScanCtx<'_>) -> Result<Vec<GeoMatch>> {
  let ranges = candidate_ranges(ctx.center, ctx.shape);
  let mut matches = Vec::new();
  for range in ranges {
    scan_geo_range::<K>(txn, ctx, range, &mut matches).await?;
    if let Some(limit) = ctx.early_limit
      && matches.len() >= limit
    {
      break;
    }
  }
  Ok(matches)
}

fn sort_and_truncate(matches: &mut Vec<GeoMatch>, sort: GeoSort, count: Option<usize>) {
  match sort {
    GeoSort::None => {}
    GeoSort::Asc => {
      matches.sort_by(|a, b| {
        a.dist_m
          .total_cmp(&b.dist_m)
          .then_with(|| a.member.cmp(&b.member))
      });
    }
    GeoSort::Desc => {
      matches.sort_by(|a, b| {
        b.dist_m
          .total_cmp(&a.dist_m)
          .then_with(|| b.member.cmp(&a.member))
      });
    }
  }
  if let Some(limit) = count
    && matches.len() > limit
  {
    matches.truncate(limit);
  }
}

fn build_reply(matches: Vec<GeoMatch>, opts: GeoReplyOpts, unit: Unit) -> Reply {
  if !opts.any_with() {
    return Reply::Array(matches.into_iter().map(|m| Reply::Bulk(m.member)).collect());
  }
  let mut rows = Vec::with_capacity(matches.len());
  for item in matches {
    let mut row = Vec::with_capacity(
      1 + usize::from(opts.with_dist) + usize::from(opts.with_hash) + usize::from(opts.with_coord),
    );
    row.push(Reply::Bulk(item.member));
    if opts.with_dist {
      row.push(Reply::Bulk(format_dist(unit.meters_to_unit(item.dist_m))));
    }
    if opts.with_hash {
      row.push(Reply::Integer(item.hash as i64));
    }
    if opts.with_coord {
      row.push(Reply::Array(vec![
        Reply::Double(item.coord.lon),
        Reply::Double(item.coord.lat),
      ]));
    }
    rows.push(Reply::Array(row));
  }
  Reply::Array(rows)
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn geo_cmd(
    &mut self,
    access: &Access,
    cmd: GeoCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    match cmd {
      GeoCmd::Add => self.geo_add(access, args).await,
      GeoCmd::Dist => self.geo_dist(access, args).await,
      GeoCmd::Hash => self.geo_hash(access, args).await,
      GeoCmd::Pos => self.geo_pos(access, args).await,
      GeoCmd::Radius => {
        self
          .geo_exec_query(access, parse_georadius(args, false, false)?)
          .await
      }
      GeoCmd::RadiusByMember => {
        self
          .geo_exec_query(access, parse_georadius(args, true, false)?)
          .await
      }
      GeoCmd::RadiusRo => {
        self
          .geo_exec_query(access, parse_georadius(args, false, true)?)
          .await
      }
      GeoCmd::RadiusByMemberRo => {
        self
          .geo_exec_query(access, parse_georadius(args, true, true)?)
          .await
      }
      GeoCmd::Search => {
        self
          .geo_exec_query(access, parse_geosearch(args, false)?)
          .await
      }
      GeoCmd::SearchStore => {
        self
          .geo_exec_query(access, parse_geosearch(args, true)?)
          .await
      }
    }
  }

  async fn geo_add(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let plan = parse_geoadd(args)?;
    access.check(plan.key, true)?;
    let k = key(self.head, plan.key);
    let state = self.load_zset_state(&k).await?;
    let initial = match &state {
      None => HashMap::new(),
      Some(ZsetState::Inline { items, .. }) => {
        let mut map = HashMap::with_capacity(plan.items.len());
        for &(_, member) in &plan.items {
          if !map.contains_key(member) {
            let found = items
              .iter()
              .find(|(m, _)| m.as_slice() == member)
              .map(|&(_, s)| s);
            map.insert(member, found);
          }
        }
        map
      }
      Some(ZsetState::Outline(head)) => {
        let members = dedup_members(plan.items.iter().map(|&(_, m)| m));
        batch_get_scores::<K>(&self.txn, &k, head.instance, &members).await?
      }
    };
    let mut working: HashMap<&[u8], f64> = HashMap::new();
    let mut order: Vec<&[u8]> = Vec::new();
    let mut added = 0_i64;
    let mut changed = 0_i64;
    for &(coord, member) in &plan.items {
      let score = hash_to_score(encode_geohash(coord))?;
      let old = working
        .get(member)
        .copied()
        .or_else(|| initial.get(member).copied().flatten());
      if (plan.nx && old.is_some()) || (plan.xx && old.is_none()) {
        continue;
      }
      if old.is_none() {
        if working.insert(member, score).is_none() {
          order.push(member);
        }
        added += 1;
        changed += 1;
      } else if old != Some(score) {
        if working.insert(member, score).is_none() {
          order.push(member);
        }
        changed += 1;
      }
    }
    match state {
      None => {
        if order.is_empty() {
          return Ok(Reply::Integer(0));
        }
        let mut items = Vec::with_capacity(order.len());
        for member in order {
          let next_score = *working.get(member).ok_or(Failure::Storage)?;
          items.push((member.to_vec(), next_score));
        }
        self.save_zset_items(k, 0, items)?;
      }
      Some(ZsetState::Inline { expiry, mut items }) => {
        if !order.is_empty() {
          for member in order {
            let next_score = *working.get(member).ok_or(Failure::Storage)?;
            if let Some(slot) = items.iter_mut().find(|(m, _)| m.as_slice() == member) {
              slot.1 = next_score;
            } else {
              items.push((member.to_vec(), next_score));
            }
          }
          self.save_zset_items(k, expiry, items)?;
        }
      }
      Some(ZsetState::Outline(mut head)) => {
        let mut len_added = 0_u64;
        for member in order {
          let next_score = *working.get(member).ok_or(Failure::Storage)?;
          let old_score = initial.get(member).copied().flatten();
          if old_score == Some(next_score) {
            continue;
          }
          if let Some(prev) = old_score {
            self.delete(score_subkey(&k, head.instance, prev, member)?)?;
          } else {
            head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
            len_added = len_added.checked_add(1).ok_or(Failure::Storage)?;
          }
          self.put(
            score_subkey(&k, head.instance, next_score, member)?,
            Vec::new(),
          )?;
          let mkey = instance_subkey(&k, ZSET_MEMBER_TAG, head.instance, member);
          self.put(mkey, encode_score_val(next_score).to_vec())?;
        }
        if len_added > 0 {
          self.put_instance_head(k, TAG_ZSET, &head)?;
        }
      }
    }
    Ok(Reply::Integer(if plan.ch { changed } else { added }))
  }

  async fn load_geo_scores<'b>(
    &self,
    k: &[u8],
    members: &[&'b [u8]],
  ) -> Result<Option<HashMap<&'b [u8], Option<f64>>>> {
    match self.load_zset_state(k).await? {
      None => Ok(None),
      Some(ZsetState::Inline { items, .. }) => {
        let mut map = HashMap::with_capacity(members.len());
        for &member in members {
          let found = items
            .iter()
            .find(|(m, _)| m.as_slice() == member)
            .map(|&(_, s)| s);
          map.insert(member, found);
        }
        Ok(Some(map))
      }
      Some(ZsetState::Outline(head)) => batch_get_scores::<K>(&self.txn, k, head.instance, members)
        .await
        .map(Some),
    }
  }

  async fn geo_dist(&self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let (raw_key, m1, m2, unit) = parse_geodist(args)?;
    access.check(raw_key, false)?;
    let k = key(self.head, raw_key);
    let Some(scores) = self.load_geo_scores(&k, &[m1, m2]).await? else {
      return Ok(Reply::Null);
    };
    let Some(s1) = scores.get(m1).copied().flatten() else {
      return Ok(Reply::Null);
    };
    let Some(s2) = scores.get(m2).copied().flatten() else {
      return Ok(Reply::Null);
    };
    let c1 = decode_geohash(score_to_hash(s1)?);
    let c2 = decode_geohash(score_to_hash(s2)?);
    let dist = unit.meters_to_unit(distance_meters(c1, c2));
    Ok(Reply::Bulk(format_dist(dist)))
  }

  async fn geo_hash(&self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let raw_key = args.first().ok_or(SYNTAX)?.as_bytes();
    access.check(raw_key, false)?;
    let members: Vec<&[u8]> = args[1..].iter().map(CmdArg::as_bytes).collect();
    let k = key(self.head, raw_key);
    let unique = dedup_members(members.iter().copied());
    let Some(scores) = self.load_geo_scores(&k, &unique).await? else {
      return Ok(Reply::Array(vec![Reply::Null; members.len()]));
    };
    let mut out = Vec::with_capacity(members.len());
    for member in members {
      let reply = match scores.get(member).copied().flatten() {
        Some(score) => {
          let coord = decode_geohash(score_to_hash(score)?);
          Reply::Bulk(encode_geohash_str(coord).to_vec())
        }
        None => Reply::Null,
      };
      out.push(reply);
    }
    Ok(Reply::Array(out))
  }

  async fn geo_pos(&self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let raw_key = args.first().ok_or(SYNTAX)?.as_bytes();
    access.check(raw_key, false)?;
    let members: Vec<&[u8]> = args[1..].iter().map(CmdArg::as_bytes).collect();
    let k = key(self.head, raw_key);
    let unique = dedup_members(members.iter().copied());
    let Some(scores) = self.load_geo_scores(&k, &unique).await? else {
      return Ok(Reply::Array(vec![Reply::Null; members.len()]));
    };
    let mut out = Vec::with_capacity(members.len());
    for member in members {
      let reply = match scores.get(member).copied().flatten() {
        Some(score) => {
          let coord = decode_geohash(score_to_hash(score)?);
          Reply::Array(vec![Reply::Double(coord.lon), Reply::Double(coord.lat)])
        }
        None => Reply::Null,
      };
      out.push(reply);
    }
    Ok(Reply::Array(out))
  }

  async fn resolve_origin(
    &self,
    state: Option<&ZsetState>,
    k: &[u8],
    query: &GeoQuery<'_>,
  ) -> Result<Coord> {
    match &query.origin {
      GeoOrigin::LonLat(coord) => Ok(*coord),
      GeoOrigin::Member(member) => {
        let Some(state) = state else {
          return Err(MISSING_MEMBER);
        };
        let score = match state {
          ZsetState::Inline { items, .. } => items
            .iter()
            .find(|(m, _)| m.as_slice() == *member)
            .map(|&(_, s)| s)
            .ok_or(MISSING_MEMBER)?,
          ZsetState::Outline(head) => {
            let subkey = instance_subkey(k, ZSET_MEMBER_TAG, head.instance, member);
            let Some(raw) = self.txn.get(&subkey, None).await? else {
              return Err(MISSING_MEMBER);
            };
            decode_score_val(&raw)?
          }
        };
        Ok(decode_geohash(score_to_hash(score)?))
      }
      GeoOrigin::None => match &query.shape {
        GeoShape::Polygon { vertices } => Ok(polygon_centroid(vertices)),
        _ => Err(SYNTAX),
      },
    }
  }

  async fn geo_store_matches(
    &mut self,
    store: &GeoStore<'_>,
    matches: &[GeoMatch],
    unit: Unit,
  ) -> Result<Reply> {
    let dest_k = key(self.head, store.dest);
    if matches.is_empty() {
      self.delete_existing_main_key(dest_k).await?;
      return Ok(Reply::Integer(0));
    }
    let count = matches.len();
    self.clear_existing_expire_index(&dest_k).await?;
    let mut items = Vec::with_capacity(count);
    for item in matches {
      let score = if store.store_dist {
        unit.meters_to_unit(item.dist_m)
      } else {
        hash_to_score(item.hash)?
      };
      items.push((item.member.clone(), score));
    }
    self.save_zset_items(dest_k, 0, items)?;
    count_reply(count)
  }

  async fn geo_exec_query(&mut self, access: &Access, query: GeoQuery<'_>) -> Result<Reply> {
    access.check(query.src, false)?;
    if let Some(store) = &query.store {
      access.check(store.dest, true)?;
    }
    let src_k = key(self.head, query.src);
    let Some(state) = self.load_zset_state(&src_k).await? else {
      if let Some(store) = &query.store {
        return self.geo_store_matches(store, &[], query.unit).await;
      }
      return Ok(Reply::Array(Vec::new()));
    };
    let center = self.resolve_origin(Some(&state), &src_k, &query).await?;
    let early_limit = if query.any { query.count } else { None };
    let mut matches = match state {
      ZsetState::Inline { items, .. } => {
        let mut found = Vec::new();
        for (member, score) in items {
          let Ok(hash) = score_to_hash(score) else {
            continue;
          };
          let coord = decode_geohash(hash);
          if let Some(dist_m) = filter_match(center, &query.shape, coord) {
            found.push(GeoMatch {
              member,
              hash,
              coord,
              dist_m,
            });
            if early_limit.is_some_and(|max_items| found.len() >= max_items) {
              break;
            }
          }
        }
        found
      }
      ZsetState::Outline(head) => {
        if head.len > 0 {
          let prefix = instance_subkey_prefix(&src_k, ZSET_SCORE_TAG, head.instance);
          let ctx = ScanCtx {
            prefix: &prefix,
            center,
            shape: &query.shape,
            early_limit,
          };
          collect_matches::<K>(&self.txn, &ctx).await?
        } else {
          Vec::new()
        }
      }
    };
    sort_and_truncate(&mut matches, query.sort, query.count);
    if let Some(store) = &query.store {
      return self.geo_store_matches(store, &matches, query.unit).await;
    }
    Ok(build_reply(matches, query.reply, query.unit))
  }
}
