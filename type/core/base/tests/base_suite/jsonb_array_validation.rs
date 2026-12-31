//! Entry validation of `jsonb[]` elements in packed PostgreSQL arrays.

use core::cmp::Ordering;

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlArray, SqlArrayBuilder, SqlArrayRef};
use anydb_spi_type::SqlType;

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
  // Valid binary jsonb element decodes back to the original document.
  let valid_doc = JsonbDoc::from_json_str(r#"{"a":1}"#).expect("valid doc");
  let valid_raw = packed_jsonb_array(&[Some(valid_doc.as_bytes())]);
  let valid_arr = SqlArrayRef::from_bytes(&valid_raw).expect("valid jsonb element array");
  assert_eq!(valid_arr.len(), 1);
  assert_eq!(valid_arr.get_owned(0), Some(OwnedDatum::Jsonb(valid_doc)));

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
  let valid_raw = packed_jsonb_array(&[Some(good.as_bytes())]);
  let valid_arr = SqlArrayRef::from_bytes(&valid_raw).expect("single good jsonb array");
  assert_eq!(valid_arr.len(), 1);
  assert_eq!(
    valid_arr.get_owned(0),
    Some(OwnedDatum::Jsonb(good.clone()))
  );

  let raw = packed_jsonb_array(&[Some(good.as_bytes()), Some(&[0x01, 0x02])]);
  assert!(SqlArrayRef::from_bytes(&raw).is_none());
}

/// Builds a `jsonb[]` buffer through the raw varlen builder so malformed
/// element payloads reach the element decoders without entry validation.
fn raw_jsonb_array(item_li: &[&[u8]]) -> SqlArray {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Jsonb, item_li.len(), false, 0)
    .expect("jsonb array builder");
  for bytes in item_li {
    builder
      .push_varlen_bytes(bytes)
      .expect("push raw jsonb element");
  }
  builder.finish().expect("finish raw jsonb array")
}

#[test]
fn malformed_jsonb_element_decode_and_compare_reject_empty_fallback() {
  let corrupt = raw_jsonb_array(&[&[0x01, 0x02]]);
  let corrupt_view = corrupt.as_ref();
  assert!(
    corrupt_view.get_datum(0).is_none(),
    "malformed jsonb must not decode as an empty array"
  );
  assert!(
    corrupt_view.get_owned(0).is_none(),
    "malformed jsonb must not decode into an owned empty array"
  );

  let empty_doc = JsonbDoc::from_json_str("[]").expect("empty jsonb array");
  let empty = raw_jsonb_array(&[empty_doc.as_bytes()]);
  let empty_view = empty.as_ref();
  assert_ne!(
    corrupt_view.cmp(&empty_view),
    Ordering::Equal,
    "malformed jsonb must not compare equal to an empty array"
  );
  assert_ne!(
    empty_view.cmp(&corrupt_view),
    Ordering::Equal,
    "comparison must reject malformed jsonb symmetry violations"
  );

  let corrupt_other = raw_jsonb_array(&[&[0x01, 0x03]]);
  assert_ne!(
    corrupt_view.cmp(&corrupt_other.as_ref()),
    Ordering::Equal,
    "distinct malformed payloads keep raw byte ordering"
  );
}

#[test]
fn jsonb_order_is_transitive_across_valid_and_corrupt_payloads() {
  let null_doc = JsonbDoc::from_json_str("null").expect("json null");
  let empty_string_doc = JsonbDoc::from_json_str(r#""""#).expect("empty string");
  let arrays = [
    raw_jsonb_array(&[null_doc.as_bytes()]),
    raw_jsonb_array(&[empty_string_doc.as_bytes()]),
    raw_jsonb_array(&[&[0x01, 0x02]]),
  ];
  let views: Vec<_> = arrays.iter().map(SqlArray::as_ref).collect();

  // Valid payloads compare by jsonb value; malformed payloads sort before them.
  assert_eq!(views[0].cmp(&views[1]), Ordering::Less);
  assert_eq!(views[1].cmp(&views[0]), Ordering::Greater);
  assert_eq!(views[0].cmp(&views[2]), Ordering::Greater);
  assert_eq!(views[2].cmp(&views[0]), Ordering::Less);
  assert_eq!(views[1].cmp(&views[2]), Ordering::Greater);
  assert_eq!(views[2].cmp(&views[1]), Ordering::Less);

  // The induced order must stay antisymmetric and transitive for any triple.
  for left in &views {
    for middle in &views {
      assert_eq!(left.cmp(middle), middle.cmp(left).reverse());
      for right in &views {
        if left.cmp(middle) != Ordering::Greater && middle.cmp(right) != Ordering::Greater {
          assert_ne!(
            left.cmp(right),
            Ordering::Greater,
            "mixed jsonb ordering must remain transitive"
          );
        }
      }
    }
  }
}
