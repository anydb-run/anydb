use icode::{Buffer, Error, decode, decode_with_limit, encode};

fn assert_limit(raw: &[u8], limit: usize, want: &[&str]) {
  assert_eq!(decode_with_limit::<Vec<&str>>(raw, limit).unwrap(), want);
  assert_eq!(
    decode_with_limit::<Vec<&str>>(raw, limit - 1),
    Err(Error::Len)
  );
}

#[test]
fn first_occurrence_order() {
  // All four-row streams over three entries and one out-of-range index.
  let mut buf = Buffer::new();
  for bits in 0..=u8::MAX {
    let id = [bits & 3, (bits >> 2) & 3, (bits >> 4) & 3, bits >> 6];
    let raw = [4, 1, 2, 0, 1, 1, b'a', b'b', id[0], id[1], id[2], id[3], 0];
    let got = buf.decode::<Vec<&str>>(&raw);
    match id {
      [0, 0, 1, 2] | [0, 1, 0..=1, 2] | [0, 1, 2, 0..=2] => {
        assert_eq!(got.unwrap(), id.map(|i| ["", "a", "b"][usize::from(i)]));
      }
      _ => assert_eq!(got, Err(Error::Packing), "{id:?}"),
    }
  }
}

#[test]
fn distinct_entry_bytes() {
  assert_eq!(
    decode::<Vec<&str>>(&[2, 1, 1, 0, 0, 0, 1, 0]),
    Err(Error::Packing)
  );
  // Both entries hash the same head, middle and tail. Only the interior differs.
  let mut raw = vec![2, 1, 1, 64, 64];
  raw.extend([b'a'; 128]);
  raw.extend([0, 1, 0]);
  assert_eq!(decode::<Vec<&str>>(&raw), Err(Error::Packing));
  raw[5 + 64 + 16] = b'b';
  let got = decode::<Vec<&str>>(&raw).unwrap();
  assert_ne!(got[0], got[1]);
  // The concatenation is valid UTF-8, but both entries must stand alone.
  assert_eq!(
    decode::<Vec<&str>>(&[2, 1, 1, 1, 1, 0xC3, 0xA9, 0, 1, 0]),
    Err(Error::Utf8)
  );
  // A duplicate must not mask an invalid UTF-8 boundary later in the dictionary.
  let split = [4, 1, 3, 1, 1, 1, 1, b'a', b'a', 0xc3, 0xa9, 0, 1, 2, 3, 0];
  assert_eq!(decode::<Vec<&str>>(&split), Err(Error::Utf8));
}

#[test]
fn full_dictionary() {
  let mut raw = vec![255];
  raw.extend(256u64.to_le_bytes());
  // 256 unique two-byte entries, followed by a raw index column.
  raw.extend([1, 255, 1, 2]);
  let want: Vec<_> = (0..=u8::MAX).map(|id| format!("{id:02x}")).collect();
  for s in &want {
    raw.extend(s.as_bytes());
  }
  raw.push(0);
  raw.extend(0..=u8::MAX);
  raw.push(0);
  assert_eq!(decode::<Vec<&str>>(&raw).unwrap(), want);
}

#[test]
fn expanded_byte_limit() {
  let single = [2, 1, 0, 2, 0xC3, 0xA9, 0];
  assert_limit(&single, 4, &["é", "é"]);
  // The longest entry occurs once. An upper bound alone cannot reject this column.
  let raw = [3, 1, 1, 1, 2, b'a', 0xC3, 0xA9, 0, 1, 0, 0];
  assert_limit(&raw, 4, &["a", "é", "a"]);

  // A proven index bound must not bypass the byte limit after both IDs appear.
  let packed = [8, 1, 1, 0, 4, b'a', b'b', b'c', b'd', 2, 0, 0xaa, 0];
  assert_limit(
    &packed,
    16,
    &["", "abcd", "", "abcd", "", "abcd", "", "abcd"],
  );

  for li in [vec!["水"; 16], ["水", "a"].repeat(8)] {
    let enc = encode(&li);
    let len = li.iter().map(|s| s.len()).sum();
    assert_limit(&enc, len, &li);
  }
}

#[test]
fn charge_only_consumed_entry_bytes() {
  let mut raw = [3, 1, 1, 1, 4, b'a', b'b', b'b', b'b', b'b', 0, 0, 0, 0];
  for id in [0, 2] {
    raw[12] = id;
    assert_eq!(decode_with_limit::<Vec<&str>>(&raw, 5), Err(Error::Packing));
  }
  raw[12] = 1;
  assert_eq!(decode_with_limit::<Vec<&str>>(&raw, 5), Err(Error::Len));
  assert_eq!(
    decode_with_limit::<Vec<&str>>(&raw, 6).unwrap(),
    ["a", "a", "bbbb"]
  );

  // n == k does not preclude repeats before the final coverage check.
  let repeated = [2, 1, 1, 4, 1, b'b', b'b', b'b', b'b', b'a', 0, 0, 0];
  assert_eq!(
    decode_with_limit::<Vec<&str>>(&repeated, 5),
    Err(Error::Len)
  );
}

#[test]
fn length_escape_before_total_limit() {
  let mut raw = vec![3, 1, 2, 1, 255, 255, 0];
  raw.extend(u64::MAX.to_le_bytes());
  raw.extend(0u64.to_le_bytes());
  raw.push(0);
  assert_eq!(decode::<Vec<&str>>(&raw), Err(Error::Packing));
  raw[15] = 255;
  assert_eq!(decode::<Vec<&str>>(&raw), Err(Error::Len));
  // A value below 255 must use the inline length byte.
  assert_eq!(
    decode::<Vec<u8>>(&[255, 1, 0, 0, 0, 0, 0, 0, 0, 7, 0]),
    Err(Error::Packing)
  );
}

#[test]
fn gv7_57_dict8_to_dict16_promotion_with_over_64_distinct_entries_does_not_hang() {
  for distinct_short in [63_usize, 64, 100, 200] {
    // Path 1: 64 identical <=8B strings enter `Const`, then `const_to_dict` skips `idx.len() == 63`.
    let mut rows = vec![String::from("const"); 64];
    for i in 0..distinct_short {
      rows.push(format!("s{i:04}"));
    }
    rows.push(String::from("promote-to-16b!"));
    let encoded = encode(&rows);
    let decoded = decode::<Vec<String>>(&encoded).unwrap();
    assert_eq!(
      decoded, rows,
      "const_count=64 distinct_short={distinct_short}"
    );
  }

  // Path 2: Duplicate inside the first 64 rows pushes `idx.len()` past 63 without tripping the guard.
  let mut rows_dup = vec![String::from("dup"), String::from("dup")];
  for i in 0..80_usize {
    rows_dup.push(format!("k{i:04}"));
  }
  rows_dup.push(String::from("0123456789abcd"));
  let encoded_dup = encode(&rows_dup);
  assert_eq!(decode::<Vec<String>>(&encoded_dup).unwrap(), rows_dup);
}
