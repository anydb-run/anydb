use itoa::Buffer as ItoaBuffer;
use prost::Message;
use zmij::Buffer as ZmijBuffer;

/// Decodes one statistics payload.
pub fn decode_analyze_resp(data: &[u8]) -> Result<AnalyzeResp> {
  let mut reader = Reader { data, pos: 0 };
  if reader.take(4)? != RESP_MAGIC {
    return Err(Error::Analyze("bad magic"));
  }
  let version = reader.u8()?;
  if version != RESP_VERSION {
    return Err(Error::Analyze("unsupported version"));
  }
  let table_id = reader.i64()?;
  let row_cnt = reader.u64()?;
  let column_cnt = reader.u32()? as usize;
  if column_cnt > reader.remaining() / 38 {
    return Err(Error::Analyze("column count exceeds payload"));
  }
  let mut column_li = Vec::with_capacity(column_cnt);
  for _ in 0..column_cnt {
    let column_id = reader.i64()?;
    let col_row_cnt = reader.u64()?;
    let null_cnt = reader.u64()?;
    let ndv = reader.u64()?;
    let histogram = if reader.u8()? == 1 {
      let total = reader.u64()?;
      let bound_cnt = reader.u32()? as usize;
      if bound_cnt > reader.remaining() / 16 {
        return Err(Error::Analyze("histogram bucket count exceeds payload"));
      }
      let mut bound_li = Vec::with_capacity(bound_cnt);
      let mut count_li = Vec::with_capacity(bound_cnt);
      for _ in 0..bound_cnt {
        bound_li.push(reader.f64()?);
        count_li.push(reader.u64()?);
      }
      // The response payload carries bucket upper bounds only, so the sampled
      // minimum stays unknown here.
      Some(Histogram {
        bound_li,
        count_li,
        lower: None,
        total,
      })
    } else {
      None
    };
    let sketch = if reader.u8()? == 1 {
      let mask = reader.u64()?;
      let hash_cnt = reader.u32()? as usize;
      if hash_cnt > reader.remaining() / 8 {
        return Err(Error::Analyze("sketch hash count exceeds payload"));
      }
      let mut hashset_li = Vec::with_capacity(hash_cnt);
      for _ in 0..hash_cnt {
        hashset_li.push(reader.u64()?);
      }
      Some(FmSketch::from_proto(mask, &hashset_li))
    } else {
      None
    };
    let mcv_cnt = reader.u32()? as usize;
    if mcv_cnt > reader.remaining() / 12 {
      return Err(Error::Analyze("MCV count exceeds payload"));
    }
    let mut mcv_li = Vec::with_capacity(mcv_cnt);
    for _ in 0..mcv_cnt {
      let len = reader.u32()? as usize;
      let raw = reader.take(len)?;
      let count = reader.u64()?;
      mcv_li.push((String::from_utf8_lossy(raw).into_owned(), count));
    }
    column_li.push(AnalyzeColumnResp {
      column_id,
      row_cnt: col_row_cnt,
      null_cnt,
      ndv,
      histogram,
      sketch,
      mcv_li,
    });
  }
  Ok(AnalyzeResp {
    table_id,
    row_cnt,
    column_li,
  })
}

/// Decodes and merges the native `REQ_TYPE_ANALYZE` responses of every region.
///
/// Every region contributes its own histogram, heavy hitters and sketch; a
/// single-region result is the degenerate case of the same merge.
pub fn decode_native_analyze_response(
  plan: &AnalyzePlan,
  raw_li: &[Vec<u8>],
) -> Result<AnalyzeResp> {
  decode_native_analyze(plan, raw_li)
}

fn decode_native_analyze(plan: &AnalyzePlan, raw_li: &[Vec<u8>]) -> Result<AnalyzeResp> {
  if raw_li.is_empty() {
    return Err(Error::Analyze("analyze returned no region response"));
  }
  let mut acc: Option<AnalyzeResp> = None;
  for raw in raw_li {
    let resp = if plan.is_index() {
      let decoded = Message::decode(raw.as_slice())
        .map_err(|_| Error::Analyze("malformed analyze index response"))?;
      native_index_resp(plan, &decoded)?
    } else {
      let decoded = Message::decode(raw.as_slice())
        .map_err(|_| Error::Analyze("malformed analyze column response"))?;
      native_column_resp(plan, &decoded)?
    };
    merge_analyze_resp(&mut acc, resp, plan.bucket_cnt as usize);
  }
  acc.ok_or(Error::Analyze("analyze response is empty"))
}

/// Flajolet-Martin sketch of one sample collector.
fn collector_sketch(collector: Option<&tipb::SampleCollector>) -> Option<FmSketch> {
  collector
    .and_then(|collector| collector.fm_sketch.as_ref())
    .map(|sketch| FmSketch::from_proto(sketch.mask, &sketch.hashset_li))
}

/// Heavy hitters reported by the count-min sketch of one collector.
fn collector_mcv(collector: Option<&tipb::SampleCollector>) -> Vec<(String, u64)> {
  collector
    .and_then(|collector| collector.cm_sketch.as_ref())
    .map(|sketch| {
      sketch
        .top_n_li
        .iter()
        .map(|item| (tipb_datum_text(&item.data), item.count))
        .collect()
    })
    .unwrap_or_default()
}

fn native_column_resp(plan: &AnalyzePlan, resp: &tipb::AnalyzeColumnsResp) -> Result<AnalyzeResp> {
  let row_cnt = resp.row_collector.as_ref().map_or_else(
    || {
      resp
        .collector_li
        .iter()
        .map(|collector| u64::try_from(collector.count.max(0)).unwrap_or(0))
        .max()
        .unwrap_or(0)
    },
    |collector| u64::try_from(collector.count.max(0)).unwrap_or(0),
  );
  let pk_hist = resp.pk_hist.as_deref().and_then(tipb_histogram_to_local);
  let row_cnt = row_cnt.max(pk_hist.as_ref().map_or(0, |hist| hist.total));
  // TiKV skips the primary handle column when it creates one collector per
  // sampled column, so a request that lists the handle first returns one
  // fewer collector than requested columns.
  let handle_skip = usize::from(
    resp.collector_li.len().saturating_add(1) == plan.column_id_li.len()
      && plan.column_id_li.first() == Some(&plan.primary_col_id),
  );
  if resp.collector_li.len().saturating_add(handle_skip) != plan.column_id_li.len() {
    return Err(Error::Analyze(
      "analyze response collector count does not match the requested columns",
    ));
  }
  let mut column_li = Vec::with_capacity(plan.column_id_li.len());
  for (position, col) in plan.column_id_li.iter().enumerate() {
    if handle_skip == 1 && position == 0 {
      column_li.push(AnalyzeColumnResp {
        column_id: i64::from(col.get()),
        row_cnt,
        null_cnt: 0,
        ndv: row_cnt,
        histogram: pk_hist.clone(),
        sketch: None,
        mcv_li: Vec::new(),
      });
      continue;
    }
    let collector = resp
      .collector_li
      .get(position - handle_skip)
      .ok_or(Error::Analyze("analyze response is missing a column collector"))?;
    let sketch = collector_sketch(Some(collector));
    let histogram = (plan.primary_col_id.get() == col.get())
      .then(|| pk_hist.clone())
      .flatten();
    column_li.push(AnalyzeColumnResp {
      column_id: i64::from(col.get()),
      row_cnt: u64::try_from(collector.count.max(0)).unwrap_or(0),
      null_cnt: u64::try_from(collector.null_count.max(0)).unwrap_or(0),
      ndv: sketch.as_ref().map_or(0, FmSketch::ndv),
      histogram,
      sketch,
      mcv_li: collector_mcv(Some(collector)),
    });
  }
  Ok(AnalyzeResp {
    table_id: plan.table_id,
    row_cnt,
    column_li,
  })
}

fn native_index_resp(plan: &AnalyzePlan, resp: &tipb::AnalyzeIndexResp) -> Result<AnalyzeResp> {
  let collector = resp
    .collector
    .as_deref()
    .ok_or(Error::Analyze("analyze index response is missing its collector"))?;
  let row_cnt = u64::try_from(collector.count.max(0)).unwrap_or(0);
  let null_cnt = u64::try_from(collector.null_count.max(0)).unwrap_or(0);
  let sketch = collector_sketch(Some(collector));
  let ndv = sketch.as_ref().map_or(0, FmSketch::ndv);
  let histogram = resp.hist.as_deref().and_then(tipb_histogram_to_local);
  let mcv_li = collector_mcv(Some(collector));
  let column_li = plan
    .column_id_li
    .iter()
    .enumerate()
    .map(|(position, col)| AnalyzeColumnResp {
      column_id: i64::from(col.get()),
      row_cnt,
      null_cnt,
      ndv,
      histogram: (position == 0).then(|| histogram.clone()).flatten(),
      sketch: sketch.clone(),
      mcv_li: if position == 0 {
        mcv_li.clone()
      } else {
        Vec::new()
      },
    })
    .collect();
  Ok(AnalyzeResp {
    table_id: plan.table_id,
    row_cnt,
    column_li,
  })
}

fn merge_analyze_resp(acc: &mut Option<AnalyzeResp>, resp: AnalyzeResp, bucket_cnt: usize) {
  let Some(current) = acc else {
    *acc = Some(resp);
    return;
  };
  current.row_cnt = current.row_cnt.saturating_add(resp.row_cnt);
  for (left, right) in current.column_li.iter_mut().zip(resp.column_li) {
    left.row_cnt = left.row_cnt.saturating_add(right.row_cnt);
    left.null_cnt = left.null_cnt.saturating_add(right.null_cnt);
    // Every region contributes its own buckets and heavy hitters; keeping only
    // the first region would describe a fraction of the table.
    match (&mut left.histogram, right.histogram) {
      (Some(left_hist), Some(right_hist)) => {
        merge_histogram(left_hist, right_hist, bucket_cnt);
      }
      (slot @ None, Some(right_hist)) => *slot = Some(right_hist),
      _ => {}
    }
    match (&mut left.sketch, right.sketch) {
      (Some(left_sketch), Some(right_sketch)) => left_sketch.merge(right_sketch),
      (slot @ None, Some(right_sketch)) => *slot = Some(right_sketch),
      _ => {}
    }
    left.ndv = left.sketch.as_ref().map_or_else(
      || left.ndv.saturating_add(right.ndv).min(left.row_cnt),
      FmSketch::ndv,
    );
    if !right.mcv_li.is_empty() {
      merge_mcv(&mut left.mcv_li, right.mcv_li);
    }
  }
}

/// One half-open histogram slice `(low, high]` with its row count.
///
/// Bucket zero starts at the sampled minimum; a histogram without one keeps a
/// zero-width slice so its first bucket survives as a point mass.
struct HistSlice {
  low: f64,
  high: f64,
  count: u64,
}

/// Splits one histogram into its half-open bucket slices.
fn histogram_slice_li(hist: &Histogram) -> Vec<HistSlice> {
  let mut slice_li = Vec::with_capacity(hist.bound_li.len());
  let mut low = hist.lower;
  for (high, count) in hist.bound_li.iter().zip(&hist.count_li) {
    slice_li.push(HistSlice {
      low: low.unwrap_or(*high),
      high: *high,
      count: *count,
    });
    low = Some(*high);
  }
  slice_li
}

/// Smaller of two effective sampled minima; a missing side keeps the other.
/// Callers fall back to the first bucket bound when a side never learned its
/// sampled minimum.
fn extreme_low(left: Option<f64>, right: Option<f64>) -> Option<f64> {
  match (left, right) {
    (Some(left_low), Some(right_low)) => Some(left_low.min(right_low)),
    (left_low, None) => left_low,
    (None, right_low) => right_low,
  }
}

/// Merges two equi-height histograms of adjacent regions.
///
/// Both region step functions are rebuilt on the shared grid of every region
/// bucket bound, a grid interval inside a wider bucket takes its share of the
/// bucket rows by width, and the summed intervals are re-bucketed into at
/// most `bucket_cnt` equi-height buckets. Bounds stay ascending, the merged
/// counts sum to both region totals and the lower extreme never exceeds
/// bucket zero's bound.
fn merge_histogram(left: &mut Histogram, right: Histogram, bucket_cnt: usize) {
  let left_slice_li = histogram_slice_li(left);
  let right_slice_li = histogram_slice_li(&right);
  let total = left.total.saturating_add(right.total);
  // A side without a sampled minimum contributes its first bucket bound, the
  // same fallback the slice builder applies, so the merged lower never
  // exceeds bucket zero's bound (`lower <= bound_li[0]`).
  let lower = extreme_low(
    left.lower.or(left.bound_li.first().copied()),
    right.lower.or(right.bound_li.first().copied()),
  );
  // Region bucket bounds are the grid cuts; consecutive cuts form the
  // intervals both step functions are summed over. Duplicates stay so a
  // repeated bound keeps its own point-mass interval.
  let mut cut_li: Vec<f64> = Vec::with_capacity(2 * (left_slice_li.len() + right_slice_li.len()));
  for slice in left_slice_li.iter().chain(&right_slice_li) {
    cut_li.push(slice.low);
    cut_li.push(slice.high);
  }
  cut_li.sort_unstable_by(f64::total_cmp);
  let mut interval_count_li = vec![0_u64; cut_li.len().saturating_sub(1)];
  for slice in left_slice_li.iter().chain(&right_slice_li) {
    add_slice_counts(slice, &cut_li, &mut interval_count_li);
  }
  *left = rebucket_histogram(&cut_li, &interval_count_li, bucket_cnt, lower, total);
}

/// Adds one bucket slice's rows to the grid intervals it covers.
///
/// A zero-width slice is a point mass and lands in the interval ending at its
/// bound. A proper slice shares its rows over the intervals it covers by
/// width; whatever the rounding leaves is added to the interval ending at the
/// slice bound, so the slice count is conserved exactly.
fn add_slice_counts(slice: &HistSlice, cut_li: &[f64], interval_count_li: &mut [u64]) {
  if interval_count_li.is_empty() {
    return;
  }
  if slice.low == slice.high {
    let after = cut_li.partition_point(|cut| *cut <= slice.high);
    let index = after.saturating_sub(2);
    interval_count_li[index] = interval_count_li[index].saturating_add(slice.count);
    return;
  }
  let first = cut_li.partition_point(|cut| *cut < slice.low);
  let stop = cut_li.partition_point(|cut| *cut <= slice.high);
  let width = slice.high - slice.low;
  let mut remaining = slice.count;
  for t in first..stop.saturating_sub(1) {
    if cut_li[t] < cut_li[t + 1] {
      let piece = cut_li[t + 1] - cut_li[t];
      let take = ((slice.count as f64 * piece / width).round() as u64).min(remaining);
      remaining -= take;
      interval_count_li[t] = interval_count_li[t].saturating_add(take);
    }
  }
  let last = stop.saturating_sub(2);
  interval_count_li[last] = interval_count_li[last].saturating_add(remaining);
}

/// Re-buckets the merged grid intervals into equi-height buckets.
///
/// Intervals accumulate until a bucket reaches the equi-height target, so the
/// merged bounds stay ascending and every bucket holds a similar row count.
/// A repeated bound folds into the previous bucket instead of breaking the
/// ascending order.
fn rebucket_histogram(
  cut_li: &[f64],
  interval_count_li: &[u64],
  bucket_cnt: usize,
  lower: Option<f64>,
  total: u64,
) -> Histogram {
  // Ceil division: a floor target of 1 lets totals in the `bucket_cnt <=
  // total < 2 * bucket_cnt` range close more than `bucket_cnt` buckets, so
  // the bucket count cap would not hold. `.max(1)` stops an all-zero total
  // from closing empty buckets.
  let n = (bucket_cnt as u64).max(1);
  let target = (total.saturating_add(n - 1) / n).max(1);
  let mut bound_li = Vec::with_capacity(interval_count_li.len());
  let mut count_li = Vec::with_capacity(interval_count_li.len());
  if interval_count_li.is_empty() {
    // Every slice collapsed onto one point: the total is that point mass.
    if total > 0
      && let Some(bound) = cut_li.first().copied()
    {
      push_bucket(&mut bound_li, &mut count_li, bound, total);
    }
    return Histogram {
      bound_li,
      count_li,
      lower,
      total,
    };
  }
  let mut acc = 0_u64;
  for (t, count) in interval_count_li.iter().enumerate() {
    acc = acc.saturating_add(*count);
    if acc >= target
      && let Some(bound) = cut_li.get(t + 1)
    {
      push_bucket(&mut bound_li, &mut count_li, *bound, acc);
      acc = 0;
    }
  }
  if acc > 0
    && let Some(bound) = cut_li.last().copied()
  {
    push_bucket(&mut bound_li, &mut count_li, bound, acc);
  }
  Histogram {
    bound_li,
    count_li,
    lower,
    total,
  }
}

/// Closes one bucket at `bound`, folding a repeated bound into the last one.
fn push_bucket(bound_li: &mut Vec<f64>, count_li: &mut Vec<u64>, bound: f64, count: u64) {
  if bound_li.last() == Some(&bound)
    && let Some(slot) = count_li.last_mut()
  {
    *slot = slot.saturating_add(count);
    return;
  }
  bound_li.push(bound);
  count_li.push(count);
}

/// Merges two most-common-value lists, summing counts and keeping the top list.
fn merge_mcv(left: &mut Vec<(String, u64)>, right: Vec<(String, u64)>) {
  let mut count_map: HashMap<String, u64> = HashMap::with_capacity(left.len() + right.len());
  for (text, count) in left.drain(..).chain(right) {
    let slot = count_map.entry(text).or_default();
    *slot = slot.saturating_add(count);
  }
  let mut merged: Vec<(String, u64)> = count_map.into_iter().collect();
  merged.sort_unstable_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
  merged.truncate(MCV_CNT);
  *left = merged;
}

fn tipb_histogram_to_local(hist: &tipb::Histogram) -> Option<Histogram> {
  let mut bound_li = Vec::with_capacity(hist.bucket_li.len());
  let mut count_li = Vec::with_capacity(hist.bucket_li.len());
  let mut total = 0_u64;
  for bucket in &hist.bucket_li {
    // A bucket whose bounds carry no numeric projection has no place on the
    // axis; dropping it beats collapsing it onto 0, which would corrupt the
    // ascending bounds and the extremes of the histogram.
    let Some(bound) =
      tipb_datum_f64(&bucket.upper_bound).or_else(|| tipb_datum_f64(&bucket.lower_bound))
    else {
      continue;
    };
    let count = u64::try_from(bucket.count.max(0)).unwrap_or(0);
    bound_li.push(bound);
    count_li.push(count);
    total = total.saturating_add(count);
  }
  if bound_li.is_empty() {
    return None;
  }
  // The leading bucket's TiPB lower bound is the true lower end of the
  // histogram.
  let lower = hist
    .bucket_li
    .first()
    .and_then(|bucket| tipb_datum_f64(&bucket.lower_bound));
  Some(Histogram {
    bound_li,
    count_li,
    lower,
    total,
  })
}

/// One decoded `tipb::Datum` cell.
enum TipbDatum<'a> {
  /// Signed integer.
  Int(i64),
  /// Unsigned integer.
  Uint(u64),
  /// Raw raw_slice.
  Bytes(&'a [u8]),
  /// Floating point.
  Float(f64),
}

/// Decodes the protobuf body of one `tipb::Datum`.
fn tipb_datum(raw: &[u8]) -> Option<TipbDatum<'_>> {
  let mut pos = 0_usize;
  let mut value = None;
  while pos < raw.len() {
    let (key, next) = read_varint(raw, pos)?;
    pos = next;
    let field = key >> 3;
    match key & 7 {
      0 => {
        let (number, next) = read_varint(raw, pos)?;
        pos = next;
        if field == 2 {
          value = Some(TipbDatum::Int(number as i64));
        } else if field == 3 {
          value = Some(TipbDatum::Uint(number));
        }
      }
      1 => {
        let raw_slice = raw.get(pos..pos.checked_add(8)?)?;
        pos += 8;
        if field == 5 {
          value = Some(TipbDatum::Float(f64::from_le_bytes(raw_slice.try_into().ok()?)));
        }
      }
      2 => {
        let (len, next) = read_varint(raw, pos)?;
        pos = next;
        let end = pos.checked_add(usize::try_from(len).ok()?)?;
        let raw_slice = raw.get(pos..end)?;
        pos = end;
        if field == 4 {
          value = Some(TipbDatum::Bytes(raw_slice));
        }
      }
      5 => {
        let raw_slice = raw.get(pos..pos.checked_add(4)?)?;
        pos += 4;
        if field == 5 {
          value = Some(TipbDatum::Float(f64::from(f32::from_le_bytes(
            raw_slice.try_into().ok()?,
          ))));
        }
      }
      _ => return None,
    }
  }
  value
}

/// Numeric projection of one protobuf `tipb.Datum` bound.
///
/// A byte bound carries the memcomparable key encoding of the column, so it is
/// decoded through the same datum decoder as the index keys before being
/// projected onto the histogram axis. Plain text is accepted as a fallback.
fn tipb_datum_f64(raw: &[u8]) -> Option<f64> {
  match tipb_datum(raw)? {
    TipbDatum::Int(value) => Some(value as f64),
    TipbDatum::Uint(value) => Some(value as f64),
    TipbDatum::Float(value) => Some(value),
    TipbDatum::Bytes(raw_slice) => {
      let mut rest = raw_slice;
      if let Ok(datum) = decode_key_datum(&mut rest)
        && rest.is_empty()
        && let Some(value) = key_datum_f64(datum)
      {
        return Some(value);
      }
      from_utf8(raw_slice)
        .ok()
        .and_then(|text| text.trim_ascii().parse::<f64>().ok())
    }
  }
}

/// Textual rendering of one protobuf `tipb.Datum` heavy hitter.
fn tipb_datum_text(raw: &[u8]) -> String {
  match tipb_datum(raw) {
    Some(TipbDatum::Int(value)) => ItoaBuffer::new().format(value).to_owned(),
    Some(TipbDatum::Uint(value)) => ItoaBuffer::new().format(value).to_owned(),
    Some(TipbDatum::Float(value)) => ZmijBuffer::new().format(value).to_owned(),
    Some(TipbDatum::Bytes(raw_slice)) => String::from_utf8_lossy(raw_slice).into_owned(),
    None => String::new(),
  }
}

/// Numeric projection of one decoded comparable key datum.
fn key_datum_f64(value: KeyDatum<'_>) -> Option<f64> {
  Some(match value {
    KeyDatum::Null | KeyDatum::Min | KeyDatum::Max => return None,
    KeyDatum::Int(value) => value as f64,
    KeyDatum::Uint(value) => value as f64,
    KeyDatum::Float(value) => value,
    KeyDatum::Duration(value) => value as f64,
    KeyDatum::Bytea(raw_slice) => {
      return from_utf8(&raw_slice)
        .ok()
        .and_then(|text| text.trim_ascii().parse::<f64>().ok());
    }
    KeyDatum::Decimal(_) | KeyDatum::Json(_) | KeyDatum::Vector(_) => return None,
  })
}

/// Reads one TiKV LEB128 unsigned varint through the shared tuple codec.
fn read_varint(raw: &[u8], mut pos: usize) -> Option<(u64, usize)> {
  let (value, used) = anydb_tuple::decode_var_u64(raw.get(pos..)?).ok()?;
  pos = pos.checked_add(used)?;
  Some((value, pos))
}

/// Bounds-checked payload reader.
struct Reader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  fn remaining(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::Analyze("length overflow"))?;
    let slice = self
      .data
      .get(self.pos..end)
      .ok_or(Error::Analyze("truncated payload"))?;
    self.pos = end;
    Ok(slice)
  }

  fn u8(&mut self) -> Result<u8> {
    Ok(self.take(1)?[0])
  }

  fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(u32::from_le_bytes(buf))
  }

  fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(u64::from_le_bytes(buf))
  }

  fn i64(&mut self) -> Result<i64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(i64::from_le_bytes(buf))
  }

  fn f64(&mut self) -> Result<f64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(f64::from_le_bytes(buf))
  }
}
