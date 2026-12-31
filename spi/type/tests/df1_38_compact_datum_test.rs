//! DF1_38 Wave 1 Lane 1B tests for bit, tsvector, tsquery, datum, and row contracts.

use core::{cmp::Ordering, mem::size_of};

use anydb_spi_type::{
  BitRef, ColId, Datum, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, RowScratch, SqlType,
  TsQueryRef, TsVectorRef, TypeErr, bit_cmp, encode_bit_wire,
};

macro_rules! assert_err {
  ($expr:expr, $pat:pat) => {
    assert!(matches!($expr, $pat));
  };
}

fn parse_bit(raw: &[u8]) -> Result<BitRef<'_>, TypeErr> {
  BitRef::from_wire(raw)
}

fn parse_vector(raw: &[u8]) -> Result<TsVectorRef<'_>, TypeErr> {
  TsVectorRef::from_wire(raw)
}

fn parse_query(raw: &[u8]) -> Result<TsQueryRef<'_>, TypeErr> {
  TsQueryRef::from_wire(raw)
}

fn push_var_u64(out: &mut Vec<u8>, mut value: u64) {
  while value > 0x7f {
    out.push(((value as u8) & 0x7f) | 0x80);
    value >>= 7;
  }
  out.push(value as u8);
}

fn pack_bits(bits: &[bool]) -> Vec<u8> {
  let byte_cnt = bits.len().div_ceil(8);
  let mut packed = vec![0_u8; byte_cnt];
  for (idx, &bit) in bits.iter().enumerate() {
    if bit {
      packed[idx / 8] |= 1_u8 << (7 - (idx % 8));
    }
  }
  packed
}

fn oracle_bit_cmp(left: &[bool], right: &[bool]) -> Ordering {
  let common = left.len().min(right.len());
  for idx in 0..common {
    if left[idx] != right[idx] {
      return if left[idx] {
        Ordering::Greater
      } else {
        Ordering::Less
      };
    }
  }
  left.len().cmp(&right.len())
}

struct TestLexeme<'a> {
  text: &'a str,
  weight: u8,
  positions: Vec<(u16, u8)>,
}

fn weighted<'a>(text: &'a str, weight: u8) -> TestLexeme<'a> {
  TestLexeme {
    text,
    weight,
    positions: Vec::new(),
  }
}

fn positioned<'a>(text: &'a str, positions: &[(u16, u8)]) -> TestLexeme<'a> {
  TestLexeme {
    text,
    weight: b'D',
    positions: positions.to_vec(),
  }
}

fn build_tsvector(items: &[TestLexeme<'_>]) -> Vec<u8> {
  let mut out = Vec::new();
  push_var_u64(&mut out, items.len() as u64);
  let mut prev: &[u8] = &[];
  for item in items {
    let bytes = item.text.as_bytes();
    let shared = prev
      .iter()
      .zip(bytes)
      .take_while(|(left, right)| left == right)
      .count();
    let suffix = &bytes[shared..];
    let shared_nibble = if shared <= 14 { shared as u8 } else { 15 };
    let suffix_nibble = if suffix.len() <= 14 {
      suffix.len() as u8
    } else {
      15
    };
    out.push((shared_nibble << 4) | suffix_nibble);
    if shared_nibble == 15 {
      push_var_u64(&mut out, (shared - 15) as u64);
    }
    if suffix_nibble == 15 {
      push_var_u64(&mut out, (suffix.len() - 15) as u64);
    }
    out.extend_from_slice(suffix);
    push_var_u64(&mut out, item.positions.len() as u64);
    if item.positions.is_empty() {
      out.push(item.weight);
    } else {
      for &(delta, tag) in &item.positions {
        push_var_u64(&mut out, (u64::from(delta) << 2) | u64::from(tag));
      }
    }
    prev = bytes;
  }
  out
}

fn q_lexeme(tag: u8, text: &str) -> Vec<u8> {
  let mut out = vec![tag];
  push_var_u64(&mut out, text.len() as u64);
  out.extend_from_slice(text.as_bytes());
  out
}

fn q_union(tag: u8, children: &[Vec<u8>]) -> Vec<u8> {
  let mut out = vec![tag];
  push_var_u64(&mut out, children.len() as u64);
  for child in children {
    out.extend_from_slice(child);
  }
  out
}

fn q_phrase(items: &[(Vec<u8>, u64)]) -> Vec<u8> {
  let mut out = vec![0x07_u8];
  push_var_u64(&mut out, items.len() as u64);
  if !items.is_empty() {
    push_var_u64(&mut out, 0);
    for (idx, (child, gap_after)) in items.iter().enumerate() {
      out.extend_from_slice(child);
      if idx + 1 < items.len() {
        push_var_u64(&mut out, *gap_after);
      }
    }
  }
  out
}

fn q_phrase_range(ordered: bool, max_dist: u64, left: &[u8], right: &[u8]) -> Vec<u8> {
  let mut out = vec![0x08_u8, u8::from(ordered)];
  push_var_u64(&mut out, max_dist);
  out.extend_from_slice(left);
  out.extend_from_slice(right);
  out
}

fn assert_valid_query<'a>(raw: &'a [u8]) -> TsQueryRef<'a> {
  let view = parse_query(raw).expect("valid tsquery");
  assert_eq!(view.as_bytes(), raw);
  assert_eq!(view.len(), raw.len());
  assert!(!view.is_empty());
  assert_eq!(TsQueryRef::try_from(raw).expect("try_from"), view);
  view
}

#[test]
fn bit_ref_valid_shapes() {
  let zero_wire = encode_bit_wire(0, &[]).expect("zero-bit wire");
  assert_eq!(zero_wire, vec![0_u8]);
  let zero = parse_bit(&zero_wire).expect("zero-bit view");
  assert_eq!(zero.as_bytes(), zero_wire.as_slice());
  assert_eq!(zero.len(), 1);
  assert!(!zero.is_empty());
  assert_eq!(zero.bit_len(), 0);
  assert!(zero.payload().is_empty());
  assert_eq!(zero.bit_at(0), None);
  assert_eq!(
    BitRef::try_from(zero_wire.as_slice()).expect("try_from"),
    zero
  );

  let partial_wire = encode_bit_wire(5, &[0b1010_1000]).expect("5-bit wire");
  let partial = parse_bit(&partial_wire).expect("5-bit view");
  assert_eq!(partial.bit_len(), 5);
  assert_eq!(partial.payload(), &[0b1010_1000_u8][..]);
  for (idx, expect) in [true, false, true, false, true].into_iter().enumerate() {
    assert_eq!(partial.bit_at(idx as u64), Some(expect));
  }
  assert_eq!(partial.bit_at(5), None);
  assert_eq!(partial.bit_at(64), None);

  let multi_wire = encode_bit_wire(10, &[0b1010_1010, 0b1100_0000]).expect("10-bit wire");
  let multi = parse_bit(&multi_wire).expect("10-bit view");
  let expect_bits = [
    true, false, true, false, true, false, true, false, true, true,
  ];
  assert_eq!(multi.bit_len(), 10);
  for (idx, expect) in expect_bits.into_iter().enumerate() {
    assert_eq!(multi.bit_at(idx as u64), Some(expect));
  }
  assert_eq!(multi.bit_at(10), None);

  let bit_cnt = 100_001_u64;
  let byte_cnt = bit_cnt.div_ceil(8) as usize;
  let mut packed = vec![0_u8; byte_cnt];
  packed[byte_cnt - 1] = 0b1000_0000;
  let large_wire = encode_bit_wire(bit_cnt, &packed).expect("large bit wire");
  assert_eq!(large_wire.len(), byte_cnt + 3);
  let large = parse_bit(&large_wire).expect("large bit view");
  assert_eq!(large.bit_len(), bit_cnt);
  assert_eq!(large.payload(), packed.as_slice());
  assert_eq!(large.bit_at(0), Some(false));
  assert_eq!(large.bit_at(bit_cnt - 1), Some(true));
  assert_eq!(large.bit_at(bit_cnt), None);
}

#[test]
fn bit_ref_rejects_malformed_wires() {
  assert_err!(parse_bit(&[]), Err(TypeErr::Truncated));
  assert_err!(parse_bit(&[0x80]), Err(TypeErr::Truncated));
  assert_err!(parse_bit(&[0x80, 0x00]), Err(TypeErr::InvalidValue(_)));
  assert_err!(parse_bit(&[0x81, 0x00]), Err(TypeErr::InvalidValue(_)));
  assert_err!(parse_bit(&[0x80; 10]), Err(TypeErr::Overflow));
  assert_err!(parse_bit(&[0x09, 0x80]), Err(TypeErr::Truncated));
  assert_err!(parse_bit(&[0x08, 0x00, 0x00]), Err(TypeErr::InvalidLen(3)));
  assert_err!(
    parse_bit(&[0x05, 0b1010_1001]),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    parse_bit(&[0x05, 0b0000_0001]),
    Err(TypeErr::InvalidValue(_))
  );
  let mut max_header = Vec::new();
  push_var_u64(&mut max_header, u64::MAX);
  assert!(parse_bit(&max_header).is_err());
}

#[test]
fn encode_bit_wire_rejects_bad_payloads() {
  assert_err!(
    encode_bit_wire(5, &[0b1010_1001]),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    encode_bit_wire(5, &[0b0000_0001]),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(encode_bit_wire(9, &[0xff]), Err(TypeErr::InvalidLen(1)));
  assert_err!(
    encode_bit_wire(9, &[0xff, 0x00, 0x00]),
    Err(TypeErr::InvalidLen(3))
  );
  assert_err!(encode_bit_wire(0, &[0x00]), Err(TypeErr::InvalidLen(1)));
}

#[test]
fn bit_ordering_matches_bit_by_bit_oracle() {
  type BitCase = (Vec<bool>, Vec<u8>);

  let mut cases: Vec<BitCase> = Vec::new();
  for len in 0..=5_usize {
    for pattern in 0..(1_usize << len) {
      let bits: Vec<bool> = (0..len)
        .map(|idx| (pattern >> (len - 1 - idx)) & 1 == 1)
        .collect();
      let packed = pack_bits(&bits);
      let wire = encode_bit_wire(len as u64, &packed).expect("encode exhaustive case");
      cases.push((bits, wire));
    }
  }
  let extras: [&[bool]; 6] = [
    &[true, false, true, false, true, false, true, false],
    &[true, false, true, false, true, false, true],
    &[true, false, true, false, true, false, true, true],
    &[false, false, false, false, false, false, false, true],
    &[true],
    &[],
  ];
  for bits in extras {
    let bits = bits.to_vec();
    let packed = pack_bits(&bits);
    let wire = encode_bit_wire(bits.len() as u64, &packed).expect("encode extra case");
    cases.push((bits, wire));
  }

  for (bits_a, wire_a) in &cases {
    let view_a = parse_bit(wire_a).expect("view a");
    let owned_a = OwnedBit::from_wire(wire_a.clone().into_boxed_slice()).expect("owned a");
    for (bits_b, wire_b) in &cases {
      let view_b = parse_bit(wire_b).expect("view b");
      let owned_b = OwnedBit::try_from(wire_b.clone()).expect("owned b");
      let expected = oracle_bit_cmp(bits_a, bits_b);
      assert_eq!(bit_cmp(view_a, view_b), expected);
      assert_eq!(view_a.cmp(&view_b), expected);
      assert_eq!(view_a.partial_cmp(&view_b), Some(expected));
      assert_eq!(view_a.cmp_pg(view_b), expected);
      assert_eq!(owned_a.cmp(&owned_b), expected);
      assert_eq!(owned_a.partial_cmp(&owned_b), Some(expected));
    }
  }
}

#[test]
fn owned_bit_round_trips_and_validates() {
  let wire = encode_bit_wire(10, &[0b1010_1010, 0b1100_0000]).expect("encode");
  let view = parse_bit(&wire).expect("view");
  let owned = view.to_owned_buf();
  assert_eq!(owned.as_bytes(), wire.as_slice());
  assert_eq!(owned.as_view(), view);
  assert_eq!(owned.bit_len(), 10);
  assert_eq!(owned.payload(), &[0b1010_1010, 0b1100_0000_u8][..]);
  assert_eq!(owned.len(), wire.len());
  assert!(!owned.is_empty());

  let from_bits = OwnedBit::from_bits(10, &[0b1010_1010, 0b1100_0000]).expect("from_bits");
  assert_eq!(from_bits, owned);
  let boxed = OwnedBit::try_from(wire.clone().into_boxed_slice()).expect("box try_from");
  assert_eq!(boxed, owned);
  let vec_owned = OwnedBit::try_from(wire.clone()).expect("vec try_from");
  assert_eq!(vec_owned, owned);
  let wire_owned = OwnedBit::from_wire(wire.into_boxed_slice()).expect("from_wire");
  assert_eq!(wire_owned, owned);

  assert_err!(
    OwnedBit::from_bits(5, &[0x01]),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    OwnedBit::from_wire(vec![0x05, 0x01].into_boxed_slice()),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    OwnedBit::try_from(vec![0x80, 0x00]),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    OwnedBit::from_wire(Vec::<u8>::new().into_boxed_slice()),
    Err(TypeErr::Truncated)
  );
}

#[test]
fn tsvector_accepts_valid_shapes() {
  let empty = build_tsvector(&[]);
  assert_eq!(empty, vec![0_u8]);
  let view = parse_vector(&empty).expect("empty tsvector");
  assert_eq!(view.lexeme_cnt().expect("count"), 0);
  assert_eq!(view.as_bytes(), empty.as_slice());
  assert_eq!(view.len(), 1);
  assert!(!view.is_empty());
  assert_eq!(
    TsVectorRef::try_from(empty.as_slice()).expect("try_from"),
    view
  );
  let owned = view.to_owned_buf();
  assert_eq!(owned.as_view(), view);
  assert_eq!(owned.as_bytes(), empty.as_slice());
  assert_eq!(owned.lexeme_cnt().expect("count"), 0);
  assert_eq!(owned.to_owned_buf(), owned);
  assert_eq!(
    OwnedTsVector::from_wire(empty.clone().into_boxed_slice()).expect("owned from_wire"),
    owned
  );
  assert_eq!(
    OwnedTsVector::try_from(empty.clone()).expect("owned try_from vec"),
    owned
  );
  assert_eq!(owned.len(), 1);
  assert!(!owned.is_empty());

  let single = build_tsvector(&[weighted("alpha", b'A')]);
  let single_view = parse_vector(&single).expect("single lexeme");
  assert_eq!(single_view.lexeme_cnt().expect("count"), 1);

  let shared = build_tsvector(&[
    weighted("alpha", b'D'),
    weighted("alpine", b'C'),
    weighted("alps", b'B'),
  ]);
  let shared_view = parse_vector(&shared).expect("shared prefix lexemes");
  assert_eq!(shared_view.lexeme_cnt().expect("count"), 3);

  let escaped = build_tsvector(&[
    weighted("abcdefghijklmnop", b'A'),
    weighted("abcdefghijklmnopqrst", b'B'),
    weighted("abcdefghijklmnopqrstuv", b'C'),
    weighted("zzzzzzzzzzzzzzzz", b'D'),
  ]);
  let escaped_view = parse_vector(&escaped).expect("escaped nibbles");
  assert_eq!(escaped_view.lexeme_cnt().expect("count"), 4);

  let weights = build_tsvector(&[
    weighted("aa", b'A'),
    weighted("bb", b'B'),
    weighted("cc", b'C'),
    weighted("dd", b'D'),
  ]);
  parse_vector(&weights).expect("zero-position weights");

  let positions = build_tsvector(&[
    positioned("alpha", &[(1, 0), (2, 1), (5, 3)]),
    positioned("beta", &[(3, 2), (7, 0)]),
  ]);
  let positions_view = parse_vector(&positions).expect("multi-position deltas");
  assert_eq!(positions_view.lexeme_cnt().expect("count"), 2);

  let max_pos = build_tsvector(&[positioned("z", &[(1, 0), (16_382, 0)])]);
  parse_vector(&max_pos).expect("maximum position");
}

#[test]
fn tsvector_rejects_malformed_wires() {
  assert_err!(parse_vector(&[]), Err(TypeErr::Truncated));
  assert_err!(parse_vector(&[0x01]), Err(TypeErr::Truncated));
  assert_err!(parse_vector(&[0x01, 0x01]), Err(TypeErr::Truncated));
  assert_err!(
    parse_vector(&[0x01, 0x01, 0xff, 0x00, b'A']),
    Err(TypeErr::InvalidUtf8)
  );
  assert_err!(
    parse_vector(&[0x01, 0x11, b'x', 0x00, b'A']),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    parse_vector(&[0x01, 0x00, 0x00, b'A']),
    Err(TypeErr::InvalidValue(_))
  );

  let unsorted = build_tsvector(&[weighted("b", b'A'), weighted("a", b'A')]);
  assert_err!(parse_vector(&unsorted), Err(TypeErr::InvalidValue(_)));
  let duplicate = build_tsvector(&[weighted("a", b'A'), weighted("a", b'A')]);
  assert_err!(parse_vector(&duplicate), Err(TypeErr::InvalidValue(_)));
  let bad_weight = build_tsvector(&[weighted("a", b'E')]);
  assert_err!(parse_vector(&bad_weight), Err(TypeErr::InvalidValue(_)));
  let zero_delta = build_tsvector(&[positioned("a", &[(0, 0)])]);
  assert_err!(parse_vector(&zero_delta), Err(TypeErr::InvalidValue(_)));
  let high_pos = build_tsvector(&[positioned("a", &[(16_384, 0)])]);
  assert_err!(parse_vector(&high_pos), Err(TypeErr::InvalidValue(_)));
  let cumulative = build_tsvector(&[positioned("a", &[(10_000, 0), (10_000, 0)])]);
  assert_err!(parse_vector(&cumulative), Err(TypeErr::InvalidValue(_)));
  let mut trailing = build_tsvector(&[weighted("a", b'A')]);
  trailing.push(0x00);
  assert_err!(parse_vector(&trailing), Err(TypeErr::InvalidValue(_)));
  assert_err!(parse_vector(&[0x80, 0x00]), Err(TypeErr::InvalidValue(_)));
  let too_many_positions = {
    let mut raw = vec![0x01_u8, 0x01, b'a'];
    push_var_u64(&mut raw, 5);
    raw.push(0x00);
    raw
  };
  assert_err!(
    parse_vector(&too_many_positions),
    Err(TypeErr::InvalidValue(_))
  );
  let position_count_overflow = {
    let mut raw = vec![0x01_u8, 0x01, b'a'];
    push_var_u64(&mut raw, 16_384);
    raw
  };
  assert_err!(
    parse_vector(&position_count_overflow),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    parse_vector(&[0xff, 0xff, 0xff, 0xff, 0x0f]),
    Err(TypeErr::Truncated)
  );
}

#[test]
fn tsquery_accepts_valid_shapes() {
  let lexeme = q_lexeme(0x01, "alpha");
  let lexeme_view = assert_valid_query(&lexeme);
  assert_eq!(lexeme_view.len(), lexeme.len());
  let owned = lexeme_view.to_owned_buf();
  assert_eq!(owned.as_view(), lexeme_view);
  assert_eq!(owned.as_bytes(), lexeme.as_slice());
  assert_eq!(owned.to_owned_buf(), owned);
  assert_eq!(
    OwnedTsQuery::from_wire(lexeme.clone().into_boxed_slice()).expect("owned from_wire"),
    owned
  );
  assert_eq!(
    OwnedTsQuery::try_from(lexeme.clone()).expect("owned try_from vec"),
    owned
  );
  assert!(!owned.is_empty());

  let prefix = q_lexeme(0x02, "alp");
  assert_valid_query(&prefix);

  let mut weighted_query = vec![0x03_u8, 0b1010];
  weighted_query.extend_from_slice(&q_lexeme(0x01, "alpha"));
  assert_valid_query(&weighted_query);
  let mut weighted_empty_mask = vec![0x03_u8, 0x00];
  weighted_empty_mask.extend_from_slice(&q_lexeme(0x01, "alpha"));
  assert_valid_query(&weighted_empty_mask);

  let and = q_union(0x04, &[q_lexeme(0x01, "a"), q_lexeme(0x01, "b")]);
  assert_valid_query(&and);
  let or = q_union(0x05, &[q_lexeme(0x01, "c"), q_lexeme(0x02, "d")]);
  assert_valid_query(&or);
  assert_valid_query(&[0x04, 0x00]);
  assert_valid_query(&[0x05, 0x00]);
  assert_valid_query(&[0x07, 0x00]);

  let mut not = vec![0x06_u8];
  not.extend_from_slice(&q_lexeme(0x01, "a"));
  assert_valid_query(&not);

  let phrase = q_phrase(&[
    (q_lexeme(0x01, "a"), 1),
    (q_lexeme(0x01, "b"), 2),
    (q_lexeme(0x01, "c"), 0),
  ]);
  assert_valid_query(&phrase);
  let single_phrase = q_phrase(&[(q_lexeme(0x01, "solo"), 0)]);
  assert_valid_query(&single_phrase);

  let ordered = q_phrase_range(true, 5, &q_lexeme(0x01, "a"), &q_lexeme(0x01, "b"));
  assert_valid_query(&ordered);
  let unordered = q_phrase_range(false, 0, &q_lexeme(0x02, "a"), &q_lexeme(0x01, "b"));
  assert_valid_query(&unordered);
  let max_range = q_phrase_range(
    true,
    u64::from(u16::MAX),
    &q_lexeme(0x01, "a"),
    &q_lexeme(0x01, "b"),
  );
  assert_valid_query(&max_range);

  let mut deep = vec![0x06_u8; 255];
  deep.extend_from_slice(&q_lexeme(0x01, "deep"));
  assert_valid_query(&deep);

  let mut max_nodes = vec![0x04_u8];
  push_var_u64(&mut max_nodes, 2_047);
  for _ in 0..2_047 {
    max_nodes.extend_from_slice(&[0x01, 0x00]);
  }
  assert_valid_query(&max_nodes);
}

#[test]
fn tsquery_rejects_malformed_wires() {
  assert_err!(parse_query(&[]), Err(TypeErr::Truncated));
  assert_err!(parse_query(&[0x09]), Err(TypeErr::InvalidTag(0x09)));
  assert_err!(parse_query(&[0x00]), Err(TypeErr::InvalidTag(0x00)));
  assert_err!(parse_query(&[0x03, 0x10]), Err(TypeErr::InvalidValue(_)));
  let mut bad_initial_gap = vec![0x07_u8, 0x01, 0x01];
  bad_initial_gap.extend_from_slice(&q_lexeme(0x01, "a"));
  assert_err!(parse_query(&bad_initial_gap), Err(TypeErr::InvalidValue(_)));
  assert_err!(
    parse_query(&[0x08, 0x02, 0x00]),
    Err(TypeErr::InvalidValue(_))
  );
  let mut bad_dist = vec![0x08_u8, 0x01];
  push_var_u64(&mut bad_dist, u64::from(u16::MAX) + 1);
  bad_dist.extend_from_slice(&q_lexeme(0x01, "a"));
  bad_dist.extend_from_slice(&q_lexeme(0x01, "b"));
  assert_err!(parse_query(&bad_dist), Err(TypeErr::InvalidValue(_)));
  let mut bad_gap = vec![0x07_u8];
  push_var_u64(&mut bad_gap, 2);
  push_var_u64(&mut bad_gap, 0);
  bad_gap.extend_from_slice(&q_lexeme(0x01, "a"));
  push_var_u64(&mut bad_gap, u64::from(u16::MAX) + 1);
  bad_gap.extend_from_slice(&q_lexeme(0x01, "b"));
  assert_err!(parse_query(&bad_gap), Err(TypeErr::InvalidValue(_)));

  let mut too_deep = vec![0x06_u8; 256];
  too_deep.extend_from_slice(&q_lexeme(0x01, "deep"));
  assert_err!(parse_query(&too_deep), Err(TypeErr::InvalidValue(_)));
  let mut too_many = vec![0x04_u8];
  push_var_u64(&mut too_many, 2_048);
  too_many.extend_from_slice(&vec![0x01_u8; 4_096]);
  assert_err!(parse_query(&too_many), Err(TypeErr::InvalidValue(_)));
  assert_err!(parse_query(&[0x01, 0x01, 0xff]), Err(TypeErr::InvalidUtf8));
  assert_err!(parse_query(&[0x01, 0x05, b'a']), Err(TypeErr::Truncated));
  assert_err!(parse_query(&[0x04, 0x01, 0x01]), Err(TypeErr::Truncated));
  assert_err!(parse_query(&[0x06]), Err(TypeErr::Truncated));
  assert_err!(parse_query(&[0x08, 0x00]), Err(TypeErr::Truncated));
  assert_err!(parse_query(&[0x01, 0x80]), Err(TypeErr::Truncated));
  assert_err!(
    parse_query(&[0x01, 0x80, 0x00]),
    Err(TypeErr::InvalidValue(_))
  );
  let mut trailing = q_lexeme(0x01, "a");
  trailing.push(0x00);
  assert_err!(parse_query(&trailing), Err(TypeErr::InvalidValue(_)));
  assert_err!(
    parse_query(&[0x04, 0x00, 0x00]),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    parse_query(&[0x04, 0x05, 0x01]),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    parse_query(&[0x07, 0x05, 0x00]),
    Err(TypeErr::InvalidValue(_))
  );
}

#[test]
fn compact_datum_layout_and_new_variants() {
  fn assert_copy<T: Copy>() {}
  assert_copy::<Datum<'_>>();
  assert!(size_of::<Datum<'_>>() <= 24);
  assert!(size_of::<OwnedDatum>() <= 24);

  let mac = Datum::MacAddr([0x02, 0, 0, 0, 0, 1]);
  assert_eq!(mac.sql_type(), Some(SqlType::MacAddr));
  let mac_owned = mac.to_owned();
  assert_eq!(mac_owned, OwnedDatum::MacAddr([0x02, 0, 0, 0, 0, 1]));
  assert_eq!(mac_owned.as_datum(), mac);
  assert_eq!(mac_owned.sql_type(), Some(SqlType::MacAddr));

  let mac8 = Datum::MacAddr8([0x02, 0, 0, 0, 0, 1, 0, 2]);
  assert_eq!(mac8.sql_type(), Some(SqlType::MacAddr8));
  let mac8_owned = mac8.to_owned();
  assert_eq!(mac8_owned.as_datum(), mac8);
  assert_eq!(mac8_owned.sql_type(), Some(SqlType::MacAddr8));

  let bit_wire = encode_bit_wire(10, &[0b1010_1010, 0b1100_0000]).expect("bit wire");
  let bit_view = parse_bit(&bit_wire).expect("bit view");
  let bit_datum = Datum::Bit(bit_view);
  assert_eq!(bit_datum.sql_type(), Some(SqlType::VarBit));
  let bit_owned = bit_datum.to_owned();
  assert_eq!(bit_owned, OwnedDatum::Bit(bit_view.to_owned_buf()));
  assert_eq!(bit_owned.as_datum(), bit_datum);
  assert_eq!(bit_owned.sql_type(), Some(SqlType::VarBit));

  let vector_wire = build_tsvector(&[weighted("alpha", b'A'), positioned("beta", &[(1, 0)])]);
  let vector_view = parse_vector(&vector_wire).expect("vector view");
  let vector_datum = Datum::TsVector(vector_view);
  assert_eq!(vector_datum.sql_type(), Some(SqlType::TsVector));
  let vector_owned = vector_datum.to_owned();
  assert_eq!(
    vector_owned,
    OwnedDatum::TsVector(vector_view.to_owned_buf())
  );
  assert_eq!(vector_owned.as_datum(), vector_datum);
  assert_eq!(vector_owned.sql_type(), Some(SqlType::TsVector));

  let query_wire = q_lexeme(0x01, "alpha");
  let query_view = parse_query(&query_wire).expect("query view");
  let query_datum = Datum::TsQuery(query_view);
  assert_eq!(query_datum.sql_type(), Some(SqlType::TsQuery));
  let query_owned = query_datum.to_owned();
  assert_eq!(query_owned, OwnedDatum::TsQuery(query_view.to_owned_buf()));
  assert_eq!(query_owned.as_datum(), query_datum);
  assert_eq!(query_owned.sql_type(), Some(SqlType::TsQuery));
}

#[test]
fn row_scratch_handles_new_variants() {
  let bit_wire = encode_bit_wire(5, &[0b1010_1000]).expect("bit wire");
  let tsvector_wire = build_tsvector(&[
    weighted("alpha", b'A'),
    positioned("beta", &[(1, 0), (4, 2)]),
  ]);
  let tsquery_wire = q_union(0x04, &[q_lexeme(0x01, "alpha"), q_lexeme(0x02, "be")]);
  let mut src = Vec::new();
  let bit_off = src.len() as u32;
  src.extend_from_slice(&bit_wire);
  let vector_off = src.len() as u32;
  src.extend_from_slice(&tsvector_wire);
  let query_off = src.len() as u32;
  src.extend_from_slice(&tsquery_wire);

  let mac_id = ColId::new(1);
  let mac8_id = ColId::new(2);
  let bit_id = ColId::new(3);
  let vector_id = ColId::new(4);
  let query_id = ColId::new(5);
  let mut scratch = RowScratch::new();
  scratch
    .push_scalar(mac_id, Datum::MacAddr([1, 2, 3, 4, 5, 6]))
    .expect("mac");
  scratch
    .push_scalar(mac8_id, Datum::MacAddr8([1, 2, 3, 4, 5, 6, 7, 8]))
    .expect("mac8");
  scratch
    .push_bit_span(bit_id, bit_off, bit_wire.len() as u32, &src)
    .expect("bit span");
  scratch
    .push_tsvector_span(vector_id, vector_off, tsvector_wire.len() as u32, &src)
    .expect("tsvector span");
  scratch
    .push_tsquery_span(query_id, query_off, tsquery_wire.len() as u32, &src)
    .expect("tsquery span");
  assert_eq!(scratch.len(), 5);

  let decoded = scratch.view(&src);
  assert_eq!(
    decoded.get(mac_id),
    Some(Datum::MacAddr([1, 2, 3, 4, 5, 6]))
  );
  assert_eq!(
    decoded.get(mac8_id),
    Some(Datum::MacAddr8([1, 2, 3, 4, 5, 6, 7, 8]))
  );
  let Some(Datum::Bit(bit)) = decoded.get(bit_id) else {
    panic!("expected bit datum");
  };
  assert_eq!(bit.bit_len(), 5);
  assert_eq!(bit.bit_at(0), Some(true));
  assert_eq!(bit.as_bytes(), bit_wire.as_slice());
  let Some(Datum::TsVector(vector)) = decoded.get(vector_id) else {
    panic!("expected tsvector datum");
  };
  assert_eq!(vector.lexeme_cnt().expect("count"), 2);
  assert_eq!(vector.as_bytes(), tsvector_wire.as_slice());
  let Some(Datum::TsQuery(query)) = decoded.get(query_id) else {
    panic!("expected tsquery datum");
  };
  assert_eq!(query.as_bytes(), tsquery_wire.as_slice());

  let before = scratch.len();
  let bit_view = parse_bit(&bit_wire).expect("bit view");
  assert_err!(
    scratch.push_scalar(ColId::new(6), Datum::Bit(bit_view)),
    Err(TypeErr::InvalidValue(_))
  );
  let vector_view = parse_vector(&tsvector_wire).expect("vector view");
  assert_err!(
    scratch.push_scalar(ColId::new(6), Datum::TsVector(vector_view)),
    Err(TypeErr::InvalidValue(_))
  );
  let query_view = parse_query(&tsquery_wire).expect("query view");
  assert_err!(
    scratch.push_scalar(ColId::new(6), Datum::TsQuery(query_view)),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    scratch.push_bit_span(ColId::new(6), 0, 2, &[0x05, 0x01]),
    Err(TypeErr::InvalidValue(_))
  );
  assert_err!(
    scratch.push_tsvector_span(ColId::new(6), 0, 0, &[]),
    Err(TypeErr::Truncated)
  );
  assert_err!(
    scratch.push_tsquery_span(ColId::new(6), 0, 1, &[0x09]),
    Err(TypeErr::InvalidTag(0x09))
  );
  assert_eq!(scratch.len(), before);
}
