use core::{convert::identity, iter::once, mem::take};

use anydb_index::index_key_order_preserving;
use anydb_plan::opt::stat::numeric_key;
use anydb_tuple::histogram_value;

/// Merge local responses. Keep all reported candidates until the final ranking.
pub fn merge_analyze_responses(
  plan: &AnalyzePlan,
  resp_li: Vec<AnalyzeResp>,
) -> Result<AnalyzeResp> {
  let mut iter = resp_li.into_iter();
  let mut acc = iter.next().ok_or(Error::Analyze("empty partition list"))?;
  if acc.table_id != plan.table_id
    || acc.column_li.len() != plan.column_id_li.len()
    || acc
      .column_li
      .iter()
      .zip(&plan.column_id_li)
      .any(|(a, b)| a.column_id != i64::from(b.get()))
  {
    return Err(Error::Analyze("statistics do not match plan"));
  }
  if iter.len() == 0 {
    for col in &mut acc.column_li {
      retain_frequent_bounded(&mut col.mcv_li, MCV_CNT);
    }
    return Ok(acc);
  }
  // Only reconstruct a small partition when a peer has a distribution to merge.
  let mut shape = vec![None; acc.column_li.len()];
  for resp in once(&acc).chain(iter.as_slice()) {
    for (target, col) in shape.iter_mut().zip(&resp.column_li) {
      match col.distribution {
        Distribution::None => {}
        Distribution::Numeric(_) => *target = Some(true),
        Distribution::Ordered { .. } => *target = Some(false),
      }
    }
  }
  let mut freq_li: Vec<HashMap<Vec<u8>, u64>> = Vec::with_capacity(acc.column_li.len());
  for (col, &numeric) in acc.column_li.iter_mut().zip(&shape) {
    complete_partition(col, numeric)?;
    let mut map = HashMap::with_capacity(col.mcv_li.len());
    for (key, n) in col.mcv_li.drain(..) {
      if n > 0 {
        *map.entry(key).or_default() += n;
      }
    }
    freq_li.push(map);
  }
  for resp in iter {
    if acc.table_id != resp.table_id || acc.column_li.len() != resp.column_li.len() {
      return Err(Error::Analyze("inconsistent partition schema"));
    }
    acc.row_cnt = acc
      .row_cnt
      .checked_add(resp.row_cnt)
      .ok_or(Error::Analyze("row count overflow"))?;
    for (((left, mut right), freq), &numeric) in acc
      .column_li
      .iter_mut()
      .zip(resp.column_li)
      .zip(&mut freq_li)
      .zip(&shape)
    {
      if left.column_id != right.column_id {
        return Err(Error::Analyze("inconsistent partition column"));
      }
      complete_partition(&mut right, numeric)?;
      let non_null = left.row_cnt - left.null_cnt;
      if non_null == 0 {
        left.distribution = right.distribution;
      } else if right.row_cnt != right.null_cnt {
        match (&mut left.distribution, right.distribution) {
          (Distribution::Numeric(a), Distribution::Numeric(b)) => a.merge(&b),
          (
            Distribution::Ordered { counts, error },
            Distribution::Ordered {
              counts: more,
              error: bound,
            },
          ) => {
            counts.extend(more);
            *error += bound;
          }
          // Never apply partial weights to the full table.
          _ => left.distribution = Distribution::None,
        }
      }
      left.row_cnt += right.row_cnt;
      left.null_cnt += right.null_cnt;
      if let Some(hist) = right.histogram {
        left.histogram = Some(match &left.histogram {
          Some(prev) => prev
            .merge(&hist, plan.bucket_cnt)
            .map_err(|_| Error::Analyze("histogram count overflow"))?,
          None => hist,
        });
      }
      match (&mut left.sketch, right.sketch) {
        (Some(a), Some(b)) => {
          a.merge(&b)
            .map_err(|_| Error::Analyze("inconsistent partition sketch"))?;
          left.ndv = a.ndv();
        }
        _ => return Err(Error::Analyze("inconsistent partition sketch")),
      }
      for (key, n) in right.mcv_li {
        if n > 0 {
          *freq.entry(key).or_default() += n;
        }
      }
    }
  }
  for (col, freq) in acc.column_li.iter_mut().zip(freq_li) {
    // A candidate absent from another partition's truncated list is only a
    // lower bound. Prefer full merged weights over partial top counts.
    let mut use_freq = matches!(col.distribution, Distribution::None);
    if let Distribution::Ordered { counts, error } = &mut col.distribution {
      counts.sort_unstable_by(|a, b| a.0.cmp(&b.0));
      counts.dedup_by(|next, prev| {
        if next.0 != prev.0 {
          return false;
        }
        prev.1 += next.1;
        true
      });
      if *error == 0 {
        col.mcv_li = top_keys(counts);
      } else {
        use_freq = true;
      }
      col.distribution = ordered(take(counts), plan.bucket_cnt, *error, identity);
    }
    if use_freq {
      col.mcv_li = freq.into_iter().collect();
    }
    retain_frequent_bounded(&mut col.mcv_li, MCV_CNT);
  }
  Ok(acc)
}

fn complete_partition(col: &mut AnalyzeColumnResp, numeric: Option<bool>) -> Result<()> {
  let Some(numeric) = numeric else {
    return Ok(());
  };
  if !matches!(col.distribution, Distribution::None)
    || col.mcv_li.is_empty()
    || col.mcv_li.iter().map(|(_, n)| n).sum::<u64>() != col.row_cnt - col.null_cnt
  {
    return Ok(());
  }
  if numeric {
    // The complete small side is already weighted. Decode each key once.
    let mut sketch = freq_sketch::Sketch::default();
    for (key, n) in &col.mcv_li {
      let mut raw = key.as_slice();
      let datum = decode_key(&mut raw).map_err(|_| Error::Analyze("invalid mcv key datum"))?;
      let Some(value) = key_datum_f64(datum) else {
        return Ok(());
      };
      sketch.add(&numeric_key(value), *n);
    }
    col.distribution = Distribution::Numeric(sketch);
  } else {
    col.distribution = Distribution::Ordered {
      counts: col.mcv_li.clone(),
      error: 0,
    };
  }
  Ok(())
}

fn top_keys<K: AsRef<[u8]>>(counts: &[(K, u64)]) -> Vec<(Vec<u8>, u64)> {
  let mut top: Vec<_> = counts.iter().map(|(k, n)| (k.as_ref(), *n)).collect();
  retain_frequent_bounded(&mut top, MCV_CNT);
  top.into_iter().map(|(k, n)| (k.to_vec(), n)).collect()
}

// Reserve a bounded amount of space per column even for very long keys.
const RANGE_BYTES: usize = 32 * 1024;
// Estimated encoded bytes of one key together with its count.
const KEY_COUNT_BYTES: usize = 12;
// Maximum per-partition candidates retained before cross-partition MCV merge.
const MCV_CANDIDATE_CNT: usize = 256;

fn retain_frequent_bounded<K: AsRef<[u8]> + Ord>(freq_li: &mut Vec<(K, u64)>, cap: usize) {
  freq_li.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
  let mut bytes = 0usize;
  let mut keep = 0usize;
  freq_li.retain(|(key, _)| {
    if keep >= cap {
      return false;
    }
    let entry_bytes = KEY_COUNT_BYTES.saturating_add(key.as_ref().len());
    if bytes.saturating_add(entry_bytes) > RANGE_BYTES {
      return false;
    }
    bytes += entry_bytes;
    keep += 1;
    true
  });
}

fn ordered<K: AsRef<[u8]> + Ord>(
  mut counts: Vec<(K, u64)>,
  buckets: NonZeroUsize,
  error: u64,
  into_key: impl Fn(K) -> Vec<u8>,
) -> Distribution {
  let max_len = counts
    .iter()
    .map(|(key, _)| key.as_ref().len())
    .max()
    .unwrap_or(0);
  let limit = buckets.get().min(RANGE_BYTES / (KEY_COUNT_BYTES + max_len));
  if limit < 2 {
    return Distribution::None;
  }
  let Some(bucket_limit) = NonZeroUsize::new(limit) else {
    return Distribution::None;
  };
  let Some(delta) = compact_counts(&mut counts, bucket_limit) else {
    return Distribution::None;
  };
  let total = counts.iter().map(|(_, n)| n).sum::<u64>();
  Distribution::Ordered {
    counts: counts.into_iter().map(|(k, n)| (into_key(k), n)).collect(),
    error: error.saturating_add(delta).min(total),
  }
}

/// Local per-column accumulator for `ANALYZE` sampling.
struct ColStatAcc<K> {
  null_cnt: u64,
  sketch: NdvSketch,
  freq_map: HashMap<K, u64>,
  num_li: Vec<f64>,
}

impl<K: AsRef<[u8]> + Hash + Ord> ColStatAcc<K> {
  fn new() -> Self {
    Self {
      null_cnt: 0,
      sketch: NdvSketch::default(),
      freq_map: HashMap::new(),
      num_li: Vec::new(),
    }
  }

  fn push(&mut self, key: Option<K>, number: Option<f64>) {
    let Some(key) = key else {
      self.null_cnt += 1;
      return;
    };
    let count = self.freq_map.entry(key).or_insert_with_key(|key| {
      self.sketch.insert(hash64(key.as_ref()));
      0
    });
    *count += 1;
    if let Some(val) = number.filter(|n| n.is_finite()) {
      self.num_li.push(val);
    }
  }

  fn finish(
    mut self,
    column_id: i64,
    kind: SqlType,
    row_cnt: u64,
    bucket_cnt: NonZeroUsize,
    into_key: impl Fn(K) -> Vec<u8>,
  ) -> AnalyzeColumnResp {
    let mut freq_li: Vec<_> = self.freq_map.into_iter().collect();
    let non_null = row_cnt - self.null_cnt;
    let histogram = (!self.num_li.is_empty()).then(|| {
      self.num_li.sort_unstable_by(f64::total_cmp);
      Histogram::from_sorted(&self.num_li, bucket_cnt)
    });
    // Wide integers, timestamps and decimals can alias after projection to f64.
    let numeric = matches!(
      kind,
      SqlType::Int1
        | SqlType::Int2
        | SqlType::Int4
        | SqlType::Uint1
        | SqlType::Uint2
        | SqlType::Uint4
        | SqlType::Float4
        | SqlType::Float8
    ) && self.num_li.len() as u64 == non_null;
    let (distribution, mcv_li) =
      if freq_li.len() > MCV_CNT && !numeric && index_key_order_preserving(kind) {
        // Select the exact heavy hitters before compacting the ordered sample.
        freq_li.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let top = top_keys(&freq_li);
        (ordered(freq_li, bucket_cnt, 0, into_key), top)
      } else {
        let distribution =
          if freq_li.len() > MCV_CNT && numeric && freq_li.len() < self.num_li.len() {
            Distribution::Numeric(numeric_frequencies(&self.num_li).1)
          } else {
            Distribution::None
          };
        // Retain bounded candidates only when no distribution sketch exists so
        // cross-partition merge ranks global heavy hitters before applying the
        // final MCV_CNT cutoff.
        if matches!(distribution, Distribution::None) {
          retain_frequent_bounded(&mut freq_li, MCV_CANDIDATE_CNT);
        } else {
          retain_frequent_bounded(&mut freq_li, MCV_CNT);
        }
        (
          distribution,
          freq_li
            .into_iter()
            .map(|(key, n)| (into_key(key), n))
            .collect(),
        )
      };
    let ndv = self.sketch.ndv();
    AnalyzeColumnResp {
      column_id,
      row_cnt,
      null_cnt: self.null_cnt,
      ndv,
      histogram,
      sketch: Some(self.sketch),
      distribution,
      mcv_li,
    }
  }
}

/// Minimum scanned rows before switching an unfinished table/index scan to jump sampling.
const ANALYZE_FULL_SCAN_MIN: u64 = 16_384;

/// Number of bounded intervals sampled across the remaining key space once full scan caps out.
const ANALYZE_JUMP_WINDOW_CNT: usize = 64;

/// Deterministic SplitMix64 PRNG for unbiased Algorithm R reservoir sampling.
struct SampleRng(u64);

impl SampleRng {
  fn new(table_id: i64, index_id: Option<i64>) -> Self {
    let mut seed =
      (table_id as u64) ^ (index_id.unwrap_or(-1) as u64).rotate_left(17) ^ SPLITMIX_GAMMA;
    if seed == 0 {
      seed = 0x517c_c1b7_2722_0a95;
    }
    Self(seed)
  }

  fn next_u64(&mut self) -> u64 {
    let state = self.0;
    self.0 = state.wrapping_add(SPLITMIX_GAMMA);
    splitmix64(state)
  }

  fn next_below(&mut self, bound: u64) -> usize {
    if bound <= 1 {
      return 0;
    }
    let limit = u64::MAX - (u64::MAX % bound);
    loop {
      let raw = self.next_u64();
      if raw < limit {
        return (raw % bound) as usize;
      }
    }
  }
}

/// Picks the reservoir slot of one row representing `weight` population rows.
fn reservoir_slot_weighted(
  len: usize,
  cap: usize,
  weight: u64,
  seen: &mut u64,
  rng: &mut SampleRng,
) -> Option<usize> {
  let weight = weight.max(1);
  if len < cap {
    *seen = seen.saturating_add(weight);
    return Some(len);
  }
  let next_seen = seen.saturating_add(weight);
  let draw = rng.next_below(next_seen);
  *seen = next_seen;
  if weight == 1 {
    return (draw < cap).then_some(draw);
  }
  let accept = u128::from(draw as u64) < (cap as u128).saturating_mul(u128::from(weight));
  accept.then(|| rng.next_below(cap as u64))
}

/// Shrinks `reservoir` and `sample_cap` dynamically so wide values stay inside `budget_byte`.
fn shrink_reservoir<T>(
  reservoir: &mut Vec<T>,
  sample_byte: &mut usize,
  sample_cap: &mut usize,
  budget_byte: usize,
  item_bytes: impl Fn(&T) -> usize,
) -> Result<()> {
  while *sample_byte > budget_byte && reservoir.len() > 1 {
    if let Some(evicted) = reservoir.pop() {
      *sample_byte = sample_byte.saturating_sub(item_bytes(&evicted));
    }
    *sample_cap = (*sample_cap).min(reservoir.len());
  }
  if *sample_byte > budget_byte {
    return Err(Error::WorkMemExceeded);
  }
  Ok(())
}

fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
  a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

fn key_prefix_u64(key: &[u8], prefix: usize) -> u64 {
  let mut buf = [0_u8; 8];
  let tail = key.get(prefix..).unwrap_or(&[]);
  let copy_len = tail.len().min(8);
  buf[..copy_len].copy_from_slice(&tail[..copy_len]);
  u64::from_be_bytes(buf)
}

fn key_span_f64(prefix: usize, lo: &[u8], hi: &[u8]) -> f64 {
  key_prefix_u64(hi, prefix).saturating_sub(key_prefix_u64(lo, prefix)) as f64
}

fn interpolate_key(lo: &[u8], hi: &[u8], num: usize, den: usize) -> Vec<u8> {
  if num == 0 {
    return lo.to_vec();
  }
  if num >= den {
    return hi.to_vec();
  }
  let prefix = common_prefix_len(lo, hi);
  let lo_u = u128::from(key_prefix_u64(lo, prefix));
  let hi_u = u128::from(key_prefix_u64(hi, prefix));
  if hi_u <= lo_u {
    return lo.to_vec();
  }
  let val = (lo_u + ((hi_u - lo_u) * (num as u128)) / (den as u128)) as u64;
  let mut out = Vec::with_capacity(prefix.saturating_add(8));
  out.extend_from_slice(&lo[..prefix]);
  out.extend_from_slice(&val.to_be_bytes());
  out
}

fn build_jump_windows(
  rem_begin: &[u8],
  last_key: &[u8],
  scan_end: &[u8],
  cnt: usize,
) -> Vec<(Vec<u8>, Vec<u8>)> {
  if cnt == 0 || rem_begin > last_key {
    return Vec::new();
  }
  let tail_end = next_key(last_key);
  let bounded_end = if !scan_end.is_empty() && scan_end < tail_end.as_slice() {
    scan_end.to_vec()
  } else {
    tail_end
  };
  let mut windows = Vec::with_capacity(cnt);
  for w in 0..cnt {
    let s = if w == 0 {
      rem_begin.to_vec()
    } else {
      interpolate_key(rem_begin, last_key, w, cnt)
    };
    let e = if w + 1 == cnt {
      bounded_end.clone()
    } else {
      interpolate_key(rem_begin, last_key, w + 1, cnt)
    };
    if s < e && s < bounded_end {
      windows.push((s, e));
    }
  }
  windows
}

/// Numeric projection of one decoded comparable key datum.
fn key_datum_f64(value: KeyDatum<'_>) -> Option<f64> {
  Some(match value {
    KeyDatum::Null => return None,
    KeyDatum::Int(value) => value as f64,
    KeyDatum::Uint(value) => value as f64,
    KeyDatum::Float(value) => value,
    // Binary keys also carry wide integers, decimals and network addresses.
    KeyDatum::Bytea(_) | KeyDatum::Vector(_) => {
      return None;
    }
  })
}

fn stats_meta_delta(key: &[u8], old: Option<&[u8]>, value: &[u8]) -> MetaUsageDelta {
  let byte_delta = match old {
    Some(raw) => value.len() as i64 - raw.len() as i64,
    None => (key.len() + value.len()) as i64,
  };
  MetaUsageDelta::new(byte_delta, 0, 0, 0)
}

impl<B: KvStore> ExecutorMeta for AnalyzeExec<B> {
  fn name(&self) -> &'static str {
    "Analyze"
  }
  fn out_ty(&self) -> &[SqlType] {
    &[]
  }
}

/// Builds the `SYS_STATS` key of one table or column.
///
/// The layout mirrors every other catalog row: `b't' || table_id || b"_r"`
/// followed by big-endian org, database, table and column
/// identifiers. [`TABLE_STAT_COL`] encodes the table-level summary as
/// `u64::MAX` because column identifiers never reach that value.
pub fn stats_table_prefix(org_id: OrgId, db_id: DatabaseId, table_id: i64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_STATS, 4 * size_of::<u64>());
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out.extend_from_slice(&table_id.to_be_bytes());
  out
}

pub fn stats_key(org_id: OrgId, db_id: DatabaseId, table_id: i64, column_id: i64) -> Vec<u8> {
  let mut out = stats_table_prefix(org_id, db_id, table_id);
  out.extend_from_slice(&column_id.to_be_bytes());
  out
}

/// Deletes every `SYS_STATS` row whose key starts with one physical table's prefix.
pub async fn delete_stats_table<B: KvStore>(
  catalog: &anydb_catalog::Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: i64,
  budget: TimeoutBudget,
) -> Result<()> {
  let now = now_instant();
  budget.check(now).map_err(Error::from)?;
  let begin = stats_table_prefix(org_id, db_id, table_id);
  let Some(end) = prefix_end(&begin) else {
    return Err(Error::Analyze("SYS_STATS table prefix has no successor"));
  };
  let fence = catalog.backend().shard_fence(&begin)?;
  let deadline = budget.effective_deadline_ms(now)?;
  catalog
    .backend()
    .delete_range(&[fence], &begin, &end, deadline)
    .await?;
  Ok(())
}
