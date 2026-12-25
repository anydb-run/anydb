/// Streams every word-positional trigram of `text` along with its word-boundary flags.
///
/// Words are maximal runs of alphanumeric characters; each word is lower-cased
/// and padded with two leading and one trailing space, exactly as PostgreSQL
/// does before extracting trigrams.
fn for_each_word_trgm(text: &str, mut visit: impl FnMut(Trgm, u8)) {
  for word in text.split(|c: char| !c.is_alphanumeric()) {
    if word.is_empty() {
      continue;
    }
    let mut prev = ' ';
    let mut cur = ' ';
    let mut is_first = true;
    for lc in word.chars().flat_map(char::to_lowercase) {
      let flag = if is_first {
        is_first = false;
        TRGM_BOUND_LEFT
      } else {
        0
      };
      visit([prev, cur, lc], flag);
      prev = cur;
      cur = lc;
    }
    if !is_first {
      visit([prev, cur, ' '], TRGM_BOUND_RIGHT);
    }
  }
}

/// Emits every word-positional trigram of `text` into `out`.
fn push_trgm_li(text: &str, out: &mut Vec<Trgm>, bound_li: Option<&mut Vec<u8>>) {
  let mut bound_li = bound_li;
  for_each_word_trgm(text, |trgm, flag| {
    out.push(trgm);
    if let Some(bound_li) = bound_li.as_deref_mut() {
      bound_li.push(flag);
    }
  });
}

/// Sorted, de-duplicated trigrams of `text` (PostgreSQL `generate_trgm`).
fn unique_trgm_li(text: &str) -> Vec<Trgm> {
  let cap = (text.len() / 2).saturating_add(4).min(4096);
  let mut out = Vec::with_capacity(cap);
  push_trgm_li(text, &mut out, None);
  out.sort_unstable();
  out.dedup();
  out
}

/// Counts common elements of two sorted trigram arrays without hashing.
fn intersection_cnt(left: &[Trgm], right: &[Trgm]) -> usize {
  let (mut i, mut j, mut cnt) = (0, 0, 0);
  while i < left.len() && j < right.len() {
    match left[i].cmp(&right[j]) {
      Ordering::Less => i += 1,
      Ordering::Greater => j += 1,
      Ordering::Equal => {
        cnt += 1;
        i += 1;
        j += 1;
      }
    }
  }
  cnt
}

/// Computes PostgreSQL trigram similarity `|A ∩ B| / |A ∪ B|`.
fn trigram_similarity(left: &str, right: &str) -> f32 {
  let left = unique_trgm_li(left);
  if left.is_empty() {
    return 0.0;
  }
  let right = unique_trgm_li(right);
  if right.is_empty() {
    return 0.0;
  }
  let count = intersection_cnt(&left, &right);
  let union = left.len() + right.len() - count;
  if union == 0 {
    0.0
  } else {
    count as f32 / union as f32
  }
}

/// PostgreSQL `CALCSML` with `DIVUNION`: `count / (len1 + len2 - count)`.
fn calc_sml(count: i32, len1: i32, len2: i32) -> f32 {
  let union = len1 + len2 - count;
  if union == 0 {
    0.0
  } else {
    count as f32 / union as f32
  }
}

/// Computes `word_similarity(query, document)` with PostgreSQL semantics.
///
/// Streams document trigrams directly into dense ids and tracks only active
/// last-occurrence positions in a sorted intrusive doubly-linked list, plus
/// non-hit upper-bound pruning so repeated-word or long mismatching documents
/// avoid `O(N^2)` prefix rescans while producing identical `CALCSML` scores.
fn trigram_word_similarity(
  query: &str,
  document: &str,
  strict: bool,
  threshold: Option<f32>,
) -> f32 {
  let query_trgm_li = unique_trgm_li(query);
  let query_cnt = query_trgm_li.len();
  if query_cnt == 0 {
    return 0.0;
  }

  let doc_cap = (document.len() / 2).saturating_add(4).min(4096);
  let mut id_map: HashMap<Trgm, u32> = HashMap::with_capacity(query_cnt.saturating_add(doc_cap / 2));
  for (id, &trgm) in query_trgm_li.iter().enumerate() {
    id_map.insert(trgm, id as u32);
  }
  let mut next_id = query_cnt as u32;
  let mut doc_id_li = Vec::with_capacity(doc_cap);
  let mut bound_li = if strict {
    Vec::with_capacity(doc_cap)
  } else {
    Vec::new()
  };
  for_each_word_trgm(document, |trgm, flag| {
    let id = match id_map.get(&trgm) {
      Some(&id) => id,
      None => {
        let id = next_id;
        next_id = next_id.saturating_add(1);
        id_map.insert(trgm, id);
        id
      }
    };
    doc_id_li.push(id);
    if strict {
      bound_li.push(flag);
    }
  });
  drop(id_map);

  if doc_id_li.is_empty() {
    return 0.0;
  }

  let doc_len = doc_id_li.len();
  let query_cnt_i32 = query_cnt as i32;
  let prev_left_bound = if strict {
    let mut prev_left = vec![-1_i32; doc_len];
    let mut last_left = -1_i32;
    for (idx, &flag) in bound_li.iter().enumerate() {
      if flag & TRGM_BOUND_LEFT != 0 {
        last_left = idx as i32;
      }
      prev_left[idx] = last_left;
    }
    prev_left
  } else {
    Vec::new()
  };

  let mut last_pos_li = vec![-1_i32; next_id as usize];
  let mut prev_active = vec![-1_i32; doc_len];
  let mut next_active = vec![-1_i32; doc_len];
  let mut active_head = -1_i32;
  let mut active_tail = -1_i32;
  let mut window_cnt = 0_i32;
  let mut hit_cnt = 0_i32;
  let mut lower = if strict { 0_i32 } else { -1_i32 };
  let mut best = 0.0_f32;

  for (pos_usize, &id_u32) in doc_id_li.iter().enumerate() {
    let pos = pos_usize as i32;
    let id = id_u32 as usize;
    let is_query = id < query_cnt;

    if lower >= 0 || is_query {
      let old = last_pos_li[id];
      if lower >= 0 && old >= lower {
        // Unlink the superseded occurrence `old` from the active list in O(1).
        let p = prev_active[old as usize];
        let n = next_active[old as usize];
        if p >= 0 {
          next_active[p as usize] = n;
        } else {
          active_head = n;
        }
        if n >= 0 {
          prev_active[n as usize] = p;
        } else {
          active_tail = p;
        }
        prev_active[old as usize] = -1;
        next_active[old as usize] = -1;
      } else {
        window_cnt += 1;
        if is_query {
          hit_cnt += 1;
        }
      }
      last_pos_li[id] = pos;
      prev_active[pos_usize] = active_tail;
      next_active[pos_usize] = -1;
      if active_tail >= 0 {
        next_active[active_tail as usize] = pos;
      } else {
        active_head = pos;
      }
      active_tail = pos;
    }

    let trigger = if strict {
      bound_li[pos_usize] & TRGM_BOUND_RIGHT != 0
    } else {
      is_query
    };
    if !trigger {
      continue;
    }

    if lower == -1 {
      lower = pos;
    }
    if !strict && active_head > lower {
      lower = active_head;
    }

    let mut cur = calc_sml(hit_cnt, query_cnt_i32, window_cnt);
    let mut tmp_hit = hit_cnt;
    let mut tmp_window = window_cnt;
    let mut seg_start = lower;
    let mut node = active_head;
    while node >= 0 {
      let valid_start = if strict {
        let candidate = prev_left_bound[node as usize];
        if candidate >= seg_start {
          Some(candidate)
        } else {
          None
        }
      } else {
        Some(seg_start)
      };
      if let Some(start_pos) = valid_start {
        let score = calc_sml(tmp_hit, query_cnt_i32, tmp_window);
        if score > cur {
          cur = score;
          window_cnt = tmp_window;
          hit_cnt = tmp_hit;
          lower = start_pos;
        }
        if let Some(threshold) = threshold
          && cur >= threshold
        {
          return cur;
        }
      }

      // Upper-bound prune: if even matching every query trigram cannot exceed
      // `best` because of the non-query trigrams already inside `[seg_start..=pos]`,
      // advancing past `node` is strictly lossless for all future extensions.
      let non_hit = tmp_window - tmp_hit;
      let ub = if best > 0.0 {
        query_cnt_i32 as f32 / (query_cnt_i32 + non_hit) as f32
      } else {
        1.0
      };
      let drop_id = doc_id_li[node as usize] as usize;
      let next_node = next_active[node as usize];
      tmp_window -= 1;
      if drop_id < query_cnt {
        tmp_hit -= 1;
      }
      if best > 0.0 && ub <= best && next_node > lower {
        window_cnt = tmp_window;
        hit_cnt = tmp_hit;
        lower = next_node;
      }
      seg_start = node + 1;
      node = next_node;
    }

    if cur > best {
      best = cur;
    }
    if let Some(threshold) = threshold
      && best >= threshold
    {
      return best;
    }
    // Discard active nodes strictly before `lower`.
    while active_head >= 0 && active_head < lower {
      let old = active_head as usize;
      let n = next_active[old];
      prev_active[old] = -1;
      next_active[old] = -1;
      active_head = n;
      if n >= 0 {
        prev_active[n as usize] = -1;
      } else {
        active_tail = -1;
      }
    }
  }
  best
}

fn fn_show_trgm(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let value = text_one(arg_li, "show_trgm")?;
  let trgm_li = unique_trgm_li(value);
  let mut builder =
    SqlArrayBuilder::with_capacity(SqlType::Text, trgm_li.len(), false, trgm_li.len() * 3)
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "trigram array length"))?;
  let mut buf = [0_u8; 12];
  for trgm in &trgm_li {
    let mut len = 0;
    for ch in trgm {
      let encoded = ch.encode_utf8(&mut buf[len..]);
      len += encoded.len();
    }
    builder
      .push_varlen_bytes(&buf[..len])
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "trigram array element"))?;
  }
  let array = builder
    .finish()
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "trigram array"))?;
  Ok(OwnedDatum::Array(array))
}

fn fn_show_limit(_arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  eval_show_limit_thresh(&[], read_thresh(host, GUC_SIM_THRESH, DEFAULT_SIM_THRESH)?)
}

fn fn_set_limit(arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("set_limit", arg_li.len()));
  };
  let mut val = match value {
    Datum::Float4(value) => *value,
    Datum::Float8(value) => *value as f32,
    Datum::Int2(value) => f32::from(*value),
    Datum::Int4(value) => *value as f32,
    Datum::Int8(value) => *value as f32,
    Datum::Numeric(value) => decimal_to_f64_lossy(value.as_bytes()).ok_or_else(|| {
      plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "set_limit expects a real value in [0, 1]",
      )
    })? as f32,
    _ => {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "set_limit expects a real value in [0, 1]",
      ));
    }
  };
  if val == 0.0 {
    val = 0.0;
  }
  if !(0.0..=1.0).contains(&val) {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "similarity threshold must be between 0 and 1",
    ));
  }
  let mut buffer = ZmijBuffer::new();
  host.set_guc(GUC_SIM_THRESH, buffer.format_finite(val));
  Ok(OwnedDatum::Float4(val))
}

fn decimal_to_f64_lossy(raw: &[u8]) -> Option<f64> {
  let tag = *raw.first()?;
  match tag {
    // NUMERIC_SMALL: i128 BE coef + i16 BE scale.
    3 if raw.len() >= 19 => {
      let coef = i128::from_be_bytes(raw[1..17].try_into().ok()?);
      let scale = i16::from_be_bytes([raw[17], raw[18]]);
      Some((coef as f64) * 10_f64.powi(-i32::from(scale)))
    }
    // NUMERIC_BIG: u8 sign + i64 BE scale + u32 BE len + BE mag bytes.
    4 if raw.len() >= 14 => {
      let sign = raw[1];
      let scale = i64::from_be_bytes(raw[2..10].try_into().ok()?);
      let mag_len = usize::try_from(u32::from_be_bytes(raw[10..14].try_into().ok()?)).ok()?;
      let mag = raw.get(14..14 + mag_len)?;
      let mut acc = 0.0_f64;
      for &byte in mag {
        acc = acc * 256.0 + f64::from(byte);
      }
      let scaled = if let Ok(exp) = i32::try_from(scale) {
        acc * 10_f64.powi(-exp)
      } else {
        return None;
      };
      Some(if sign == 1 { -scaled } else { scaled })
    }
    _ => None,
  }
}
