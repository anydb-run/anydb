use prost::Message;

/// Decodes one statistics payload.
pub fn decode_analyze_resp(data: &[u8]) -> Result<AnalyzeResp> {
  let mut reader = Reader { data, pos: 0 };
  if reader.take(4)? != RESP_MAGIC {
    return Err(Error::Analyze("bad magic"));
  }
  let version = reader.u8()?;
  if version != 1 && version != RESP_VERSION {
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
    let mut mcv_li = Vec::new();
    if version >= 2 {
      let mcv_cnt = reader.u32()? as usize;
      if mcv_cnt > reader.remaining() / 12 + 1 {
        return Err(Error::Analyze("MCV count exceeds payload"));
      }
      mcv_li.reserve(mcv_cnt);
      for _ in 0..mcv_cnt {
        let len = reader.u32()? as usize;
        let raw = reader.take(len)?;
        let count = reader.u64()?;
        mcv_li.push((String::from_utf8_lossy(raw).into_owned(), count));
      }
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
  let column_li = plan
    .column_id_li
    .iter()
    .enumerate()
    .map(|(position, col)| {
      let collector = resp.collector_li.get(position);
      AnalyzeColumnResp {
        column_id: i64::from(col.get()),
        row_cnt: collector.map_or(row_cnt, |collector| {
          u64::try_from(collector.count.max(0)).unwrap_or(0)
        }),
        null_cnt: collector.map_or(0, |collector| {
          u64::try_from(collector.null_count.max(0)).unwrap_or(0)
        }),
        ndv: collector
          .and_then(|collector| collector.fm_sketch.as_ref())
          .map_or(0, |sketch| u64::from(sketch.mask.count_ones())),
        histogram: None,
        sketch: collector
          .and_then(|collector| collector.fm_sketch.as_ref())
          .map(|sketch| FmSketch {
            rank_li: vec![sketch.mask.count_ones(); FM_ROW_CNT],
          }),
        mcv_li: Vec::new(),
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
  let ndv = collector
    .and_then(|collector| collector.fm_sketch.as_ref())
    .map_or(0, |sketch| u64::from(sketch.mask.count_ones()));
  let histogram = resp.hist.as_deref().and_then(tipb_histogram_to_local);
  let column_li = plan
    .column_id_li
    .iter()
    .enumerate()
    .map(|(position, col)| AnalyzeColumnResp {
      column_id: i64::from(col.get()),
      row_cnt,
      null_cnt,
      ndv,
      histogram: if position == 0 {
        histogram.clone()
      } else {
        None
      },
      sketch: None,
      mcv_li: Vec::new(),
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
    if left.histogram.is_none() {
      left.histogram = right.histogram;
    }
    if left.sketch.is_none() {
      left.sketch = right.sketch;
    }
    if left.mcv_li.is_empty() {
      left.mcv_li = right.mcv_li;
    }
  }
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

/// Decodes the numeric projection of one protobuf `tipb.Datum` bound.
fn tipb_datum_f64(raw: &[u8]) -> Option<f64> {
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
        if field == 2 || field == 3 {
          value = Some(number as f64);
        }
      }
      1 => {
        let bytes = raw.get(pos..pos.checked_add(8)?)?;
        pos += 8;
        if field == 5 {
          value = Some(f64::from_le_bytes(bytes.try_into().ok()?));
        }
      }
      2 => {
        let (len, next) = read_varint(raw, pos)?;
        pos = next;
        let end = pos.checked_add(usize::try_from(len).ok()?)?;
        let bytes = raw.get(pos..end)?;
        pos = end;
        if field == 4 {
          value = from_utf8(bytes)
            .ok()
            .and_then(|text| text.trim_ascii().parse::<f64>().ok())
            .or_else(|| {
              let mut head = [0_u8; 8];
              let take = bytes.len().min(8);
              head[8 - take..].copy_from_slice(&bytes[..take]);
              Some(u64::from_be_bytes(head) as f64)
            });
        }
      }
      5 => {
        let bytes = raw.get(pos..pos.checked_add(4)?)?;
        pos += 4;
        if field == 5 {
          value = Some(f64::from(f32::from_le_bytes(bytes.try_into().ok()?)));
        }
      }
      _ => return None,
    }
  }
  value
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
