//! Binary codec roundtrip, budget, and malformed-wire tests for `TsQuery`.

use fts_kernel::{TsError, TsQuery, TsVector, WeightMask};

/// Appends `value` as a canonical unsigned LEB128 varint.
fn push_varint(out: &mut Vec<u8>, mut value: u64) {
  while value > 0x7f {
    out.push(((value as u8) & 0x7f) | 0x80);
    value >>= 7;
  }
  out.push(value as u8);
}

#[test]
fn all_variants_and_empty_forms_round_trip() -> Result<(), TsError> {
  let complex =
    TsQuery::parse("('alpha':AB & !'pref':*) | ('中文' <-> '检索' <3> '引擎') | 'café'")?;
  let cases = [
    TsQuery::lexeme(""),
    TsQuery::prefix(""),
    TsQuery::lexeme("café"),
    TsQuery::prefix("中文"),
    TsQuery::And(Vec::new()),
    TsQuery::Or(Vec::new()),
    TsQuery::Phrase(Vec::new()),
    TsQuery::Weighted {
      query: Box::new(TsQuery::lexeme("solo")),
      weight_mask: WeightMask::default(),
    },
    TsQuery::Weighted {
      query: Box::new(TsQuery::prefix("all")),
      weight_mask: WeightMask::A,
    },
    TsQuery::Phrase(vec![
      (TsQuery::lexeme("a"), 0),
      (TsQuery::lexeme("b"), 1),
      (TsQuery::lexeme("c"), u16::MAX),
    ]),
    TsQuery::phrase_range(TsQuery::lexeme("left"), TsQuery::lexeme("right"), 0, false),
    TsQuery::phrase_range(
      TsQuery::And(vec![TsQuery::lexeme("x"), TsQuery::prefix("y")]),
      TsQuery::Not(Box::new(TsQuery::lexeme("z"))),
      u16::MAX,
      true,
    ),
    complex,
  ];

  for query in cases {
    let encoded = query.encode();
    let decoded = TsQuery::decode(&encoded)?;
    assert_eq!(decoded, query);
    assert_eq!(decoded.to_string(), query.to_string());
  }

  let doc = TsVector::parse("'alpha':1A '引擎':5 '检索':2 '中文':1")?;
  let parsed = TsQuery::parse("('alpha':A & !'missing':*) | ('中文' <-> '检索' <3> '引擎')")?;
  let decoded = TsQuery::decode(&parsed.encode())?;
  assert_eq!(decoded.matches(&doc), parsed.matches(&doc));
  assert!(decoded.matches(&doc));
  Ok(())
}

#[test]
fn decode_rejects_every_truncated_prefix_and_trailing_bytes() -> Result<(), TsError> {
  let rich = TsQuery::Or(vec![
    TsQuery::And(vec![
      TsQuery::Weighted {
        query: Box::new(TsQuery::lexeme("alpha")),
        weight_mask: WeightMask::A,
      },
      TsQuery::Not(Box::new(TsQuery::prefix("pre"))),
    ]),
    TsQuery::Phrase(vec![
      (TsQuery::lexeme("one"), 0),
      (TsQuery::lexeme("two"), 4),
    ]),
    TsQuery::phrase_range(TsQuery::lexeme("l"), TsQuery::lexeme("r"), 5, true),
  ]);
  let encoded = rich.encode();
  for len in 0..encoded.len() {
    assert!(
      matches!(TsQuery::decode(&encoded[..len]), Err(TsError::Corrupt(_))),
      "prefix length {len} unexpectedly decoded"
    );
  }
  let mut trailing = encoded;
  trailing.push(0x00);
  assert_eq!(
    TsQuery::decode(&trailing),
    Err(TsError::Corrupt("trailing tsquery bytes"))
  );
  Ok(())
}

#[test]
fn decode_rejects_malformed_opcodes_varints_utf8_and_fields() {
  assert_eq!(TsQuery::decode(&[]), Err(TsError::Corrupt("empty tsquery")));

  for bad_op in [0x00_u8, 0x09, 0xFF] {
    assert_eq!(
      TsQuery::decode(&[bad_op]),
      Err(TsError::Corrupt("unknown tsquery opcode"))
    );
  }

  // Non-canonical varints and invalid UTF-8 in lexeme / prefix.
  for raw in [
    &[0x01_u8, 0x80, 0x00][..],
    &[
      0x02_u8, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02,
    ][..],
    &[0x01_u8, 0x02, 0xFF, 0xFE][..],
    &[0x02_u8, 0x01, 0x80][..],
  ] {
    assert!(
      matches!(TsQuery::decode(raw), Err(TsError::Corrupt(_))),
      "payload {raw:02x?} unexpectedly decoded"
    );
  }

  // Reserved high bits set in weight_mask.
  let bad_weight = [0x03_u8, 0x10, 0x01, 0x01, b'a'];
  assert_eq!(
    TsQuery::decode(&bad_weight),
    Err(TsError::Corrupt("tsquery weight mask"))
  );

  // Phrase initial gap must be zero.
  let bad_init_gap = [0x07_u8, 0x01, 0x01, 0x01, 0x01, b'a'];
  assert_eq!(
    TsQuery::decode(&bad_init_gap),
    Err(TsError::Corrupt("tsquery phrase initial gap"))
  );

  // Subsequent phrase gap above u16::MAX.
  let mut over_phrase_gap = vec![0x07_u8, 0x02, 0x00, 0x01, 0x01, b'a'];
  push_varint(&mut over_phrase_gap, u64::from(u16::MAX) + 1);
  over_phrase_gap.extend_from_slice(&[0x01, 0x01, b'b']);
  assert_eq!(
    TsQuery::decode(&over_phrase_gap),
    Err(TsError::Corrupt("tsquery phrase gap out of range"))
  );

  // PhraseRange flags > 1 and max_dist > u16::MAX.
  let bad_range_flag = [0x08_u8, 0x02, 0x01, 0x01, 0x01, b'a', 0x01, 0x01, b'b'];
  assert_eq!(
    TsQuery::decode(&bad_range_flag),
    Err(TsError::Corrupt("tsquery phrase range flags"))
  );
  let mut over_range_dist = vec![0x08_u8, 0x01];
  push_varint(&mut over_range_dist, u64::from(u16::MAX) + 1);
  over_range_dist.extend_from_slice(&[0x01, 0x01, b'a', 0x01, 0x01, b'b']);
  assert_eq!(
    TsQuery::decode(&over_range_dist),
    Err(TsError::Corrupt("tsquery phrase range distance"))
  );

  // Oversized child counts must reject before allocating.
  let huge_and = [0x04_u8, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F];
  assert_eq!(
    TsQuery::decode(&huge_and),
    Err(TsError::Corrupt("tsquery child count"))
  );
  let huge_phrase = [0x07_u8, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F];
  assert_eq!(
    TsQuery::decode(&huge_phrase),
    Err(TsError::Corrupt("tsquery phrase count"))
  );
}

#[test]
fn decode_enforces_depth_and_node_budgets_iteratively() -> Result<(), TsError> {
  // Depth 256 (`255` Not wrappers + `1` Lexeme) is accepted; depth 257 is rejected.
  let mut ok_deep = TsQuery::lexeme("leaf");
  for _ in 0..255 {
    ok_deep = TsQuery::Not(Box::new(ok_deep));
  }
  ok_deep.check_budget()?;
  let ok_bytes = ok_deep.encode();
  assert_eq!(TsQuery::decode(&ok_bytes)?, ok_deep);

  let too_deep = TsQuery::Not(Box::new(ok_deep));
  assert!(too_deep.check_budget().is_err());
  assert!(matches!(
    TsQuery::decode(&too_deep.encode()),
    Err(TsError::Corrupt("tsquery nesting too deep"))
  ));

  // Depth 257 ending in an empty And(vec![]) must also be rejected.
  let mut empty_deep = vec![0x06_u8; 256];
  empty_deep.extend_from_slice(&[0x04, 0x00]);
  assert_eq!(
    TsQuery::decode(&empty_deep),
    Err(TsError::Corrupt("tsquery nesting too deep"))
  );

  // Node budget boundary: 1 And + 2047 leaves == 2048 passes; 2049 fails.
  let ok_wide = TsQuery::And(vec![TsQuery::lexeme("x"); 2_047]);
  ok_wide.check_budget()?;
  assert_eq!(TsQuery::decode(&ok_wide.encode())?, ok_wide);

  let too_wide = TsQuery::And(vec![TsQuery::lexeme("x"); 2_048]);
  assert!(too_wide.check_budget().is_err());
  assert_eq!(
    TsQuery::decode(&too_wide.encode()),
    Err(TsError::Corrupt("tsquery exceeds maximum node count"))
  );

  // Cumulative promised nodes across nested containers: 1 + 2 + 2047 == 2050 > 2048.
  let mut nested_over = vec![0x04_u8, 0x02, 0x04];
  push_varint(&mut nested_over, 2_047);
  nested_over.extend(vec![0x01_u8, 0x00].into_iter().cycle().take(2_047 * 2));
  assert_eq!(
    TsQuery::decode(&nested_over),
    Err(TsError::Corrupt("tsquery exceeds maximum node count"))
  );
  Ok(())
}
