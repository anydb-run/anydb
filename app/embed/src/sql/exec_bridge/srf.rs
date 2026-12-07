//! Set-returning function evaluation.

use super::*;

pub(super) const SERIES_LIMIT: usize = 1_000_000;

pub(crate) fn generate_series(arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>, ExecError> {
  let start = arg_li.first().map_or(0, datum_i64);
  let stop = arg_li.get(1).map_or(0, datum_i64);
  let step = arg_li.get(2).map_or(1, datum_i64);
  if step == 0 {
    return Err(ExecError::Invalid("step size cannot equal zero"));
  }
  let mut out = Vec::new();
  let mut value = start;
  while ((step > 0 && value <= stop) || (step < 0 && value >= stop)) && out.len() < SERIES_LIMIT {
    out.push(OwnedDatum::Int8(value));
    value = value.saturating_add(step);
  }
  Ok(out)
}

pub(super) fn datum_i64(value: &OwnedDatum) -> i64 {
  match value {
    OwnedDatum::Int1(value) => i64::from(*value),
    OwnedDatum::Int2(value) => i64::from(*value),
    OwnedDatum::Int4(value) => i64::from(*value),
    OwnedDatum::Int8(value) => *value,
    OwnedDatum::Uint1(value) => i64::from(*value),
    OwnedDatum::Uint2(value) => i64::from(*value),
    OwnedDatum::Uint4(value) => i64::from(*value),
    OwnedDatum::Uint8(value) => i64::try_from(*value).unwrap_or(i64::MAX),
    _ => 0,
  }
}

pub(crate) fn datum_element_li(value: &OwnedDatum) -> Vec<OwnedDatum> {
  if let OwnedDatum::Array(arr) = value {
    let aref = arr.as_ref();
    return (0..aref.len())
      .map(|idx| aref.get_owned(idx).unwrap_or(OwnedDatum::Null))
      .collect();
  }
  let OwnedDatum::Text(text) = value else {
    return if value.is_null() {
      Vec::new()
    } else {
      vec![value.clone()]
    };
  };
  let raw = text.as_str();
  let Some(inner) = raw
    .strip_prefix('{')
    .and_then(|tail| tail.strip_suffix('}'))
  else {
    return vec![value.clone()];
  };
  super::util::split_top_level(inner, ',')
    .into_iter()
    .map(|part| {
      let trimmed = part.trim();
      if trimmed.eq_ignore_ascii_case("null") {
        OwnedDatum::Null
      } else {
        OwnedDatum::Text(LocalHipStr::from(super::util::unquote(trimmed)))
      }
    })
    .collect()
}

pub(super) fn jsonb_doc(value: Option<OwnedDatum>) -> Result<Option<JsonbDoc>, ExecError> {
  match value {
    None | Some(OwnedDatum::Null) => Ok(None),
    Some(OwnedDatum::Jsonb(raw)) => {
      if JsonbRef::from_bytes(raw.as_slice()).is_some() {
        return JsonbDoc::from_raw_bytes(raw)
          .map(Some)
          .ok_or(ExecError::Invalid("corrupt jsonb value"));
      }
      JsonbDoc::from_json_bytes(raw.as_slice())
        .map(Some)
        .map_err(|_| ExecError::Invalid("malformed jsonb value"))
    }
    Some(OwnedDatum::Text(text)) => JsonbDoc::from_json_str(text.as_str())
      .map(Some)
      .map_err(|_| ExecError::Invalid("malformed jsonb text value")),
    Some(_) => Err(ExecError::Invalid(
      "jsonb set-returning function expects a jsonb argument",
    )),
  }
}

pub(crate) fn jsonb_each_col_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<Vec<OwnedDatum>>, ExecError> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(vec![Vec::new(), Vec::new()]);
  };
  let reader = doc.as_ref();
  let count = reader
    .object_len()
    .ok_or(ExecError::Invalid("jsonb_each expects a jsonb object"))?;
  let mut key_li = Vec::with_capacity(count);
  let mut value_li = Vec::with_capacity(count);
  for index in 0..count {
    let (key, val) = reader
      .object_pair(index)
      .ok_or(ExecError::Invalid("corrupt jsonb object"))?;
    key_li.push(OwnedDatum::Text(key.into()));
    value_li.push(if func == TableFunc::JsonbEachText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)
    });
  }
  Ok(vec![key_li, value_li])
}

pub(crate) fn jsonb_array_element_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<OwnedDatum>, ExecError> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader.array_len().ok_or(ExecError::Invalid(
    "jsonb_array_elements expects a jsonb array",
  ))?;
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    let val = reader
      .get_index_usize(index)
      .ok_or(ExecError::Invalid("corrupt jsonb array"))?;
    out.push(if func == TableFunc::JsonbArrayElementsText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)
    });
  }
  Ok(out)
}

pub(crate) fn jsonb_object_key_li(value: Option<OwnedDatum>) -> Result<Vec<OwnedDatum>, ExecError> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader.object_len().ok_or(ExecError::Invalid(
    "jsonb_object_keys expects a jsonb object",
  ))?;
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    let (key, _) = reader
      .object_pair(index)
      .ok_or(ExecError::Invalid("corrupt jsonb object"))?;
    out.push(OwnedDatum::Text(key.into()));
  }
  Ok(out)
}

pub(super) fn jsonb_val_owned(value: JsonbValRef<'_>) -> OwnedDatum {
  let mut raw = Vec::new();
  value.write_root_bin(&mut raw);
  OwnedDatum::Jsonb(raw.into())
}

pub(super) fn jsonb_val_text(value: JsonbValRef<'_>) -> OwnedDatum {
  let mut raw = Vec::new();
  if value.write_text(&mut raw) {
    OwnedDatum::Text(String::from_utf8_lossy(&raw).into_owned().into())
  } else {
    OwnedDatum::Null
  }
}
