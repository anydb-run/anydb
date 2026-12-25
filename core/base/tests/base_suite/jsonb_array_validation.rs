//! Entry validation of `jsonb[]` elements in packed PostgreSQL arrays.

use core::cmp::Ordering;

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlArrayRef, SqlType};

/// Builds a one-dimensional varlen `jsonb[]` buffer from element bytes.
fn packed_jsonb_array(item_li: &[Option<&[u8]>]) -> Vec<u8> {
  let len = item_li.len();
  let has_null = item_li.iter().any(Option::is_none);
  let mut raw = Vec::new();
  raw.push(u8::from(has_null));
  raw.push(1);
  raw.extend_from_slice(&0_u16.to_le_bytes());
  raw.extend_from_slice(&SqlType::Jsonb.type_id().to_le_bytes());
  raw.extend_from_slice(&(len as u32).to_le_bytes());
  if has_null {
    let mut bitmap = vec![0_u8; len.div_ceil(8)];
    for (idx, item) in item_li.iter().enumerate() {
      if item.is_none() {
        continue;
      }
      bitmap[idx / 8] |= 1 << (idx % 8);
    }
    raw.extend_from_slice(&bitmap);
  }
  let mut end = 0_u32;
  raw.extend_from_slice(&end.to_le_bytes());
  for item in item_li {
    if let Some(bytes) = item {
      end += bytes.len() as u32;
    }
    raw.extend_from_slice(&end.to_le_bytes());
  }
  for elem in item_li.iter().flatten() {
    raw.extend_from_slice(elem);
  }
  raw
}

#[test]
fn valid_jsonb_element_passes_entry_validation() {
  let left = JsonbDoc::from_json_str(r#"{"a":1}"#).expect("left");
  let right = JsonbDoc::from_json_str("[1,2]").expect("right");
  let raw = packed_jsonb_array(&[Some(left.as_bytes()), Some(right.as_bytes())]);
  let array = SqlArrayRef::from_bytes(&raw).expect("valid jsonb array");
  assert_eq!(array.len(), 2);
  assert!(matches!(array.get_datum(0), Some(Datum::Jsonb(_))));
  assert_eq!(array.get_owned(1), Some(OwnedDatum::Jsonb(right)));
  assert_eq!(array.cmp(&array), Ordering::Equal);
}

#[test]
fn null_jsonb_element_is_not_validated() {
  let doc = JsonbDoc::from_json_str("7").expect("doc");
  let raw = packed_jsonb_array(&[None, Some(doc.as_bytes())]);
  let array = SqlArrayRef::from_bytes(&raw).expect("null element array");
  assert!(array.is_null(0));
  assert_eq!(
    array.get_datum(1).and_then(|item| match item {
      Datum::Jsonb(view) => view.as_value().as_i64(),
      _ => None,
    }),
    Some(7)
  );
}

#[test]
fn malformed_jsonb_element_is_rejected_at_entry() {
  // Magic byte only: the container block is missing.
  let short = packed_jsonb_array(&[Some(&[0x01])]);
  assert!(SqlArrayRef::from_bytes(&short).is_none());

  // Valid UTF-8 JSON text without the binary magic is not an element payload.
  let text = packed_jsonb_array(&[Some(b"{\"a\":1}")]);
  assert!(SqlArrayRef::from_bytes(&text).is_none());

  // Array header claims one entry but the jentry table is truncated.
  let truncated = packed_jsonb_array(&[Some(&[0x01, 0x01, 0x00, 0x00, 0x00])]);
  assert!(SqlArrayRef::from_bytes(&truncated).is_none());
}

#[test]
fn one_bad_jsonb_element_rejects_the_whole_array() {
  let good = JsonbDoc::from_json_str("1").expect("good");
  let raw = packed_jsonb_array(&[Some(good.as_bytes()), Some(&[0x01, 0x02])]);
  assert!(SqlArrayRef::from_bytes(&raw).is_none());
}
