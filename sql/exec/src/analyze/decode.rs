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
  if column_cnt > reader.remaining() / 32 + 1 {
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
      Some(Histogram {
        bound_li,
        count_li,
        total,
      })
    } else {
      None
    };
    let sketch = if reader.u8()? == 1 {
      let row_cnt = reader.u32()? as usize;
      if row_cnt > reader.remaining() / 4 {
        return Err(Error::Analyze("sketch row count exceeds payload"));
      }
      let mut rank_li = Vec::with_capacity(row_cnt);
      for _ in 0..row_cnt {
        rank_li.push(reader.u32()?);
      }
      Some(FmSketch { rank_li })
    } else {
      None
    };
    let mcv_cnt = reader.u32()? as usize;
    if mcv_cnt > reader.remaining() / 12 + 1 {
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

/// Inserts one row into a bounded deterministic reservoir.
fn reservoir_insert<T>(sample: &mut Vec<T>, target: usize, seen: u64, key: &[u8], row: T) {
  if target == 0 {
    return;
  }
  if sample.len() < target {
    sample.push(row);
    return;
  }
  if seen == 0 {
    return;
  }
  let slot = usize::try_from(ihash::hash64(key) % seen).unwrap_or(usize::MAX);
  if slot < sample.len() {
    sample[slot] = row;
  }
}

/// Decodes and merges the native `REQ_TYPE_ANALYZE` responses of every region.
///
/// Every region contributes its own histogram, heavy hitters and sketch; a
/// single-region result is the degenerate case of the same merge.
pub fn decode_native_analyze_response(
  plan: &AnalyzePlan,
  raw_li: &[Vec<u8>],
) -> Option<AnalyzeResp> {
  decode_native_analyze(plan, raw_li)
}

fn decode_native_analyze(plan: &AnalyzePlan, raw_li: &[Vec<u8>]) -> Option<AnalyzeResp> {
  let mut acc: Option<AnalyzeResp> = None;
  for raw in raw_li {
    let resp = if plan.is_index() {
      match Message::decode(raw.as_slice()) {
        Ok(decoded) => native_index_resp(plan, &decoded),
        Err(_) => continue,
      }
    } else {
      match Message::decode(raw.as_slice()) {
        Ok(decoded) => native_column_resp(plan, &decoded),
        Err(_) => continue,
      }
    };
    merge_analyze_resp(&mut acc, resp);
  }
  acc
}

/// Flajolet-Martin sketch of one sample collector.
fn collector_sketch(collector: Option<&tipb::SampleCollector>) -> Option<FmSketch> {
  collector
    .and_then(|collector| collector.fm_sketch.as_ref())
    .map(|sketch| FmSketch::from_mask(sketch.mask))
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

fn native_column_resp(plan: &AnalyzePlan, resp: &tipb::AnalyzeColumnsResp) -> AnalyzeResp {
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
  let column_li = plan
    .column_id_li
    .iter()
    .enumerate()
    .map(|(position, col)| {
      let collector = resp.collector_li.get(position);
      let sketch = collector_sketch(collector);
      let histogram = (plan.primary_col_id.get() == col.get())
        .then(|| pk_hist.clone())
        .flatten();
      AnalyzeColumnResp {
        column_id: i64::from(col.get()),
        row_cnt: collector.map_or(row_cnt, |collector| {
          u64::try_from(collector.count.max(0)).unwrap_or(0)
        }),
        null_cnt: collector.map_or(0, |collector| {
          u64::try_from(collector.null_count.max(0)).unwrap_or(0)
        }),
        ndv: sketch.as_ref().map_or(0, FmSketch::ndv),
        histogram,
        sketch,
        mcv_li: collector_mcv(collector),
      }
    })
    .collect();
  AnalyzeResp {
    table_id: plan.table_id,
    row_cnt,
    column_li,
  }
}

fn native_index_resp(plan: &AnalyzePlan, resp: &tipb::AnalyzeIndexResp) -> AnalyzeResp {
  let collector = resp.collector.as_deref();
  let row_cnt = collector.map_or(0, |collector| {
    u64::try_from(collector.count.max(0)).unwrap_or(0)
  });
  let null_cnt = collector.map_or(0, |collector| {
    u64::try_from(collector.null_count.max(0)).unwrap_or(0)
  });
  let sketch = collector_sketch(collector);
  let ndv = sketch.as_ref().map_or(0, FmSketch::ndv);
  let histogram = resp.hist.as_deref().and_then(tipb_histogram_to_local);
  let mcv_li = collector_mcv(collector);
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
  AnalyzeResp {
    table_id: plan.table_id,
    row_cnt,
    column_li,
  }
}

fn merge_analyze_resp(acc: &mut Option<AnalyzeResp>, resp: AnalyzeResp) {
  let Some(current) = acc else {
    *acc = Some(resp);
    return;
  };
  current.row_cnt = current.row_cnt.saturating_add(resp.row_cnt);
  for (left, right) in current.column_li.iter_mut().zip(resp.column_li) {
    left.row_cnt = left.row_cnt.saturating_add(right.row_cnt);
    left.null_cnt = left.null_cnt.saturating_add(right.null_cnt);
    left.ndv = left.ndv.max(right.ndv);
    // Every region contributes its own buckets and heavy hitters; keeping only
    // the first region would describe a fraction of the table.
    match (&mut left.histogram, right.histogram) {
      (Some(left_hist), Some(right_hist)) => merge_histogram(left_hist, right_hist),
      (slot @ None, Some(right_hist)) => *slot = Some(right_hist),
      _ => {}
    }
    match (&mut left.sketch, right.sketch) {
      (Some(left_sketch), Some(right_sketch)) => left_sketch.merge(right_sketch),
      (slot @ None, Some(right_sketch)) => *slot = Some(right_sketch),
      _ => {}
    }
    if !right.mcv_li.is_empty() {
      merge_mcv(&mut left.mcv_li, right.mcv_li);
    }
  }
}

/// Merges two equi-height histograms of adjacent regions.
///
/// Buckets from every region are retained and re-sorted by bound so a wide
/// table is described by all of its ranges instead of the first region alone.
fn merge_histogram(left: &mut Histogram, right: Histogram) {
  left.total = left.total.saturating_add(right.total);
  let mut pair_li: Vec<(f64, u64)> = left
    .bound_li
    .drain(..)
    .zip(left.count_li.drain(..))
    .chain(right.bound_li.into_iter().zip(right.count_li))
    .collect();
  pair_li.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
  left.bound_li.reserve(pair_li.len());
  left.count_li.reserve(pair_li.len());
  for (bound, count) in pair_li {
    left.bound_li.push(bound);
    left.count_li.push(count);
  }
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
    let bound = tipb_datum_f64(&bucket.upper_bound)
      .or_else(|| tipb_datum_f64(&bucket.lower_bound))
      .unwrap_or(0.0);
    let count = u64::try_from(bucket.count.max(0)).unwrap_or(0);
    bound_li.push(bound);
    count_li.push(count);
    total = total.saturating_add(count);
  }
  if bound_li.is_empty() {
    return None;
  }
  Some(Histogram {
    bound_li,
    count_li,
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
        .or_else(|| Some(be_u64_f64(raw_slice)))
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
    KeyDatum::Bytea(raw_slice) => from_utf8(&raw_slice)
      .ok()
      .and_then(|text| text.trim_ascii().parse::<f64>().ok())
      .unwrap_or_else(|| be_u64_f64(&raw_slice)),
    KeyDatum::Decimal(_) | KeyDatum::Json(_) | KeyDatum::Vector(_) => return None,
  })
}

/// Projects the leading eight raw_slice of a bound onto the numeric axis.
fn be_u64_f64(raw_slice: &[u8]) -> f64 {
  let mut head = [0_u8; 8];
  let take = raw_slice.len().min(head.len());
  head[..take].copy_from_slice(&raw_slice[..take]);
  u64::from_be_bytes(head) as f64
}

fn read_varint(raw: &[u8], mut pos: usize) -> Option<(u64, usize)> {
  let mut value = 0_u64;
  let mut shift = 0_u32;
  loop {
    let byte = *raw.get(pos)?;
    pos += 1;
    value |= u64::from(byte & 0x7f) << shift;
    if byte & 0x80 == 0 {
      return Some((value, pos));
    }
    shift = shift.checked_add(7)?;
    if shift >= 64 {
      return None;
    }
  }
}

/// Converts one decoded index key value into the datum type of its column.
fn scalar_owned(value: &ScalarValue, ty: SqlType) -> OwnedDatum {
  match value {
    ScalarValue::Null => OwnedDatum::Null,
    ScalarValue::Int(value) => OwnedDatum::Int8(*value),
    ScalarValue::Uint(value) => OwnedDatum::Uint8(*value),
    ScalarValue::Float(value) => OwnedDatum::Float8(*value),
    ScalarValue::Raw(value) => match ty {
      SqlType::Text => OwnedDatum::Text(String::from_utf8_lossy(value).into_owned().into()),
      _ => OwnedDatum::Bytea(value.clone().into()),
    },
    ScalarValue::Vector(_) => OwnedDatum::Null,
  }
}

/// Numeric projection of one datum for the histogram.
fn datum_f64(value: &OwnedDatum) -> f64 {
  match value {
    OwnedDatum::Bool(value) => f64::from(u8::from(*value)),
    OwnedDatum::Int1(value) => f64::from(*value),
    OwnedDatum::Int2(value) => f64::from(*value),
    OwnedDatum::Int4(value) => f64::from(*value),
    OwnedDatum::Int8(value) => *value as f64,
    OwnedDatum::Uint1(value) => f64::from(*value),
    OwnedDatum::Uint2(value) => f64::from(*value),
    OwnedDatum::Uint4(value) => f64::from(*value),
    OwnedDatum::Uint8(value) => *value as f64,
    OwnedDatum::Float4(value) => f64::from(*value),
    OwnedDatum::Float8(value) => *value,
    OwnedDatum::Date(value) => f64::from(*value),
    OwnedDatum::Time(value) => *value as f64,
    OwnedDatum::Timestamp(value) => value.as_microsecond() as f64,
    OwnedDatum::Oid(value) => f64::from(*value),
    OwnedDatum::Numeric(value) => value
      .to_f64_lossy()
      .filter(|f| f.is_finite())
      .unwrap_or(0.0),
    _ => canonical_encode(value, SqlType::Unknown).map_or(0.0, |raw| {
      let mut head = [0_u8; 8];
      let take = raw.len().min(head.len());
      head[..take].copy_from_slice(&raw[..take]);
      u64::from_be_bytes(head) as f64
    }),
  }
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
