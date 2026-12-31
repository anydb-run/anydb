//! Regression tests for the tsvector/tsquery hardening: bounded phrase
//! evaluation, parser depth, weighted round-trips and rank semantics.

use core::iter::repeat_n;

use fts_kernel::{
  TsConfig, TsError, TsQuery, TsVector, WeightMask, eval_tsvector_match, parse_or_tokenize_vector,
  phraseto_tsquery, plainto_tsquery, to_tsquery, to_tsvector, ts_rank, ts_rank_cd,
  websearch_to_tsquery,
};

/// Mirror of the crate-internal PostgreSQL maximum position for boundary tests.
const POSITION_MAX: u16 = 16_383;

#[test]
fn parser_rejects_deep_operator_nesting() {
  let depth = 5_000;
  let nested = format!("{}'cat'{}", "(".repeat(depth), ")".repeat(depth));
  assert!(matches!(
    to_tsquery(&nested, TsConfig::Simple),
    Err(TsError::Syntax(_))
  ));
  let negated = format!("{}'cat'", "!".repeat(depth));
  assert!(matches!(
    to_tsquery(&negated, TsConfig::Simple),
    Err(TsError::Syntax(_))
  ));
}

#[test]
fn parser_rejects_node_count_bomb() {
  let bomb = repeat_n("'cat'", 5_000).collect::<Vec<_>>().join(" & ");
  assert!(matches!(
    to_tsquery(&bomb, TsConfig::Simple),
    Err(TsError::Syntax(_))
  ));
}

#[test]
fn long_phrase_evaluation_stays_linear() -> Result<(), TsError> {
  let word_li: Vec<String> = (0..40).map(|idx| format!("w{idx}")).collect();
  let document = word_li.join(" ");
  let vector = to_tsvector(&document, TsConfig::Simple);
  let query_text = word_li
    .iter()
    .map(|word| format!("'{word}'"))
    .collect::<Vec<_>>()
    .join(" <-> ");
  let query = to_tsquery(&query_text, TsConfig::Simple)?;
  assert!(query.matches(&vector));
  Ok(())
}

#[test]
fn weighted_expansion_round_trips_through_parse() -> Result<(), TsError> {
  let query = to_tsquery("cutting:A", TsConfig::English)?;
  let text = query.to_string();
  assert!(!text.contains("):"), "{text}");
  assert!(text.contains(":A"), "{text}");
  let reparsed = TsQuery::parse(&text)?;
  assert_eq!(reparsed, query);

  let vector = to_tsvector("cutting", TsConfig::English).setweight(b'A')?;
  assert!(reparsed.matches(&vector));

  // A zero mask must not emit a trailing colon.
  let zero = TsQuery::Weighted {
    query: Box::new(TsQuery::Lexeme("x".into())),
    weight_mask: WeightMask::default(),
  };
  assert_eq!(zero.to_string(), "'x'");
  Ok(())
}

#[test]
fn stopword_gap_distance_survives_phrase_parsing() -> Result<(), TsError> {
  let query = to_tsquery("quick <-> the <-> fox", TsConfig::English)?;
  let text = query.to_string();
  assert!(text.contains("<2>"), "{text}");
  assert!(query.matches(&to_tsvector("quick the fox", TsConfig::English)));
  Ok(())
}

#[test]
fn phrase_distance_zero_and_invalid_modifier() -> Result<(), TsError> {
  let query = to_tsquery("'a' <0> 'b'", TsConfig::Simple)?;
  assert_eq!(query.to_string(), "'a' <0> 'b'");

  for input in ["cat:Z", "cat:", "cat:AE"] {
    assert!(
      matches!(to_tsquery(input, TsConfig::Simple), Err(TsError::Syntax(_))),
      "accepted {input}"
    );
  }
  // A bare operand is not an implicit AND in PostgreSQL tsquery syntax.
  assert_eq!(
    to_tsquery("cat dog", TsConfig::Simple),
    Err(TsError::Syntax("trailing tsquery input"))
  );
  // Whitespace-only input is the canonical empty query.
  assert_eq!(
    to_tsquery("   ", TsConfig::Simple)?,
    TsQuery::And(Vec::new())
  );
  Ok(())
}

#[test]
fn websearch_handles_case_insensitive_or_and_negated_stopword() -> Result<(), TsError> {
  let query = websearch_to_tsquery("cat or dog", TsConfig::English)?;
  let text = query.to_string();
  assert!(text.contains(" | "), "{text}");
  assert!(query.matches(&to_tsvector("cat", TsConfig::English)));
  assert!(query.matches(&to_tsvector("dog", TsConfig::English)));

  assert_eq!(
    websearch_to_tsquery("-the", TsConfig::English)?,
    TsQuery::And(Vec::new())
  );
  assert_eq!(
    websearch_to_tsquery("", TsConfig::English)?,
    TsQuery::And(Vec::new())
  );
  assert!(
    !plainto_tsquery("the", TsConfig::English)?.matches(&to_tsvector("the", TsConfig::English))
  );
  Ok(())
}

#[test]
fn stripped_tsvector_is_not_re_tokenized() {
  let vector = parse_or_tokenize_vector("'cutting' 'tools'", TsConfig::Auto);
  assert!(vector.contains("cutting"));
  assert!(vector.contains("tools"));
  assert!(
    vector
      .lexeme_li()
      .iter()
      .all(|lexeme| lexeme.position_cnt() == 0)
  );
}

#[test]
fn quoted_prose_is_not_parsed_as_serialized_vector() {
  let vector = parse_or_tokenize_vector("'hello world'", TsConfig::Simple);
  assert!(vector.contains("hello"));
  assert!(vector.contains("world"));
}

#[test]
fn contraction_stopword_does_not_leak_subword() {
  let vector = to_tsvector("don't", TsConfig::English);
  assert!(!vector.contains("don"));
  assert!(!vector.contains("t"));
}

#[test]
fn position_saturates_instead_of_truncating_long_document() {
  let document = "x ".repeat(usize::from(POSITION_MAX) + 16);
  let vector = to_tsvector(&document, TsConfig::Simple);
  let position_li: Vec<u16> = vector.position_li("x").collect();
  assert_eq!(position_li.last(), Some(&POSITION_MAX));
  assert_eq!(position_li.len(), usize::from(POSITION_MAX));
}

#[test]
fn lexeme_merge_derives_weight_from_position() -> Result<(), TsError> {
  let stripped = to_tsvector("cat", TsConfig::Simple)
    .strip()
    .setweight(b'A')?;
  let positioned = TsVector::parse("'cat':1D")?;
  let vector = stripped.concat(positioned);
  let lexeme = vector
    .find("cat")
    .ok_or(TsError::Internal("missing cat lexeme"))?;
  assert_eq!(lexeme.weight(), b'D');
  assert_eq!(vector.position_li("cat").collect::<Vec<_>>(), [1]);
  Ok(())
}

#[test]
fn concat_deduplicates_position_after_clamping() -> Result<(), TsError> {
  let first = TsVector::parse("'a':16382D,16383D")?;
  let second = TsVector::parse("'a':1D,2D")?;
  let merged = first.concat(second);
  // Both appended positions clamp onto `POSITION_MAX` and deduplicate, while
  // the first operand keeps its own earlier position.
  assert_eq!(
    merged.position_li("a").collect::<Vec<_>>(),
    [POSITION_MAX - 1, POSITION_MAX]
  );
  Ok(())
}

#[test]
fn vector_parse_rejects_stray_byte_after_a_position() -> Result<(), TsError> {
  assert_eq!(
    TsVector::parse("'cat':1Z"),
    Err(TsError::Syntax("unexpected byte after tsvector position"))
  );
  assert_eq!(
    TsVector::parse("'cat':1AB"),
    Err(TsError::Syntax("unexpected byte after tsvector position"))
  );
  let parsed = TsVector::parse("'cat':1 'dog':2")?;
  assert_eq!(parsed.to_string(), "'cat':1 'dog':2");
  Ok(())
}

#[test]
fn vector_parse_unescapes_bare_lexeme() -> Result<(), TsError> {
  let vector = TsVector::parse(r"ca\t:1")?;
  assert_eq!(vector.position_li("cat").collect::<Vec<_>>(), [1]);
  Ok(())
}

#[test]
fn vector_parse_rejects_dangling_escape() -> Result<(), TsError> {
  for input in [r"cat\", r"\", r"cat dog\", r"cat:1 'dog'\"] {
    assert!(
      matches!(TsVector::parse(input), Err(TsError::Syntax(_))),
      "accepted dangling escape {input:?}"
    );
  }
  for (input, expected_lexeme) in [(r"cat\a", "cata"), (r"cat\\", r"cat\")] {
    let parsed = TsVector::parse(input)?;
    assert!(
      parsed.contains(expected_lexeme),
      "missing unescaped lexeme {expected_lexeme:?} for {input:?}"
    );
  }
  Ok(())
}

#[test]
fn quoted_lexeme_escape_form_is_equivalent() -> Result<(), TsError> {
  // Backslash and doubled-quote escapes must decode identically in the vector
  // and query parsers that share the quoted-lexeme reader.
  let escaped_vec = TsVector::parse(r"'don\'t':1")?;
  let doubled_vec = TsVector::parse("'don''t':1")?;
  assert_eq!(escaped_vec, doubled_vec);

  let escaped_query = to_tsquery(r"'don\'t'", TsConfig::Simple)?;
  let doubled_query = to_tsquery("'don''t'", TsConfig::Simple)?;
  assert_eq!(escaped_query, doubled_query);

  assert!(matches!(TsVector::parse("'cat:1"), Err(TsError::Syntax(_))));
  assert!(matches!(
    to_tsquery("'cat", TsConfig::Simple),
    Err(TsError::Syntax(_))
  ));
  Ok(())
}

#[test]
fn binary_codec_rejects_invalid_position() {
  // One lexeme `c` with a single position whose delta is zero.
  let raw = [1_u8, 0x01, b'c', 1, 0];
  assert_eq!(
    TsVector::decode(&raw),
    Err(TsError::Corrupt("tsvector position out of range"))
  );
}

#[test]
fn binary_codec_rejects_non_ascending_position() {
  // One lexeme `c` with a delta of 2 followed by a zero delta.
  let raw = [1_u8, 0x01, b'c', 2, 2 << 2, 0];
  assert!(matches!(TsVector::decode(&raw), Err(TsError::Corrupt(_))));
}

#[test]
fn binary_codec_rejects_empty_lexeme_and_invalid_weight() {
  let empty_lexeme = [1_u8, 0x00, 0, b'D'];
  assert_eq!(
    TsVector::decode(&empty_lexeme),
    Err(TsError::Corrupt("empty tsvector lexeme"))
  );

  let bad_weight = [1_u8, 0x01, b'c', 0, b'Z'];
  assert_eq!(
    TsVector::decode(&bad_weight),
    Err(TsError::Corrupt("invalid tsvector weight"))
  );
}

#[test]
fn negated_phrase_uses_position_level_complement() {
  let negate_left = TsQuery::Phrase(vec![
    (TsQuery::Not(Box::new(TsQuery::lexeme("a"))), 0),
    (TsQuery::lexeme("b"), 1),
  ]);
  assert!(!negate_left.matches(&to_tsvector("a b", TsConfig::Simple)));
  assert!(negate_left.matches(&to_tsvector("c b", TsConfig::Simple)));

  let negate_right = TsQuery::Phrase(vec![
    (TsQuery::lexeme("a"), 0),
    (TsQuery::Not(Box::new(TsQuery::lexeme("b"))), 1),
  ]);
  assert!(negate_right.matches(&to_tsvector("a c", TsConfig::Simple)));
  assert!(!negate_right.matches(&to_tsvector("a b", TsConfig::Simple)));
}

#[test]
fn mixed_width_phrase_right_aligns_narrow_operand() {
  let vector = to_tsvector("a b c d", TsConfig::Simple);
  let narrow = TsQuery::lexeme("a");
  let wide = TsQuery::lexeme("b").followed_by(TsQuery::lexeme("c"), 1);
  let left = narrow | wide;
  let query = left.followed_by(TsQuery::lexeme("d"), 2);
  assert!(query.matches(&vector));
}

#[test]
fn cjk_bare_query_segments_into_adjacent_phrase() -> Result<(), TsError> {
  let vector = to_tsvector("数据库查询优化", TsConfig::Auto);
  let query = to_tsquery("数据库查询", TsConfig::Auto)?;
  assert!(query.matches(&vector));
  Ok(())
}

#[test]
fn rank_ignores_non_matching_and_negated_operand() -> Result<(), TsError> {
  let cat = to_tsvector("cat", TsConfig::Simple);
  assert_eq!(
    ts_rank(&to_tsquery("cat & zebra", TsConfig::Simple)?, &cat),
    0.0
  );
  let negated = to_tsquery("cat & !cat", TsConfig::Simple)?;
  assert_eq!(ts_rank(&negated, &cat), 0.0);

  let doubled = to_tsvector("cat cat", TsConfig::Simple);
  let not_cat = to_tsquery("!cat", TsConfig::Simple)?;
  assert_eq!(ts_rank_cd(&not_cat, &doubled), 0.0);

  let left = to_tsquery("cat", TsConfig::Simple)? | to_tsquery("dog", TsConfig::Simple)?;
  let right = to_tsquery("dog", TsConfig::Simple)? | to_tsquery("cat", TsConfig::Simple)?;
  let document = to_tsvector("cat dog", TsConfig::Simple);
  assert_eq!(ts_rank(&left, &document), ts_rank(&right, &document));
  Ok(())
}

#[test]
fn rank_cd_ignores_failed_disjunct_cover() -> Result<(), TsError> {
  let document = to_tsvector("cat dog", TsConfig::Simple);
  let failed = to_tsquery("cat & zebra | dog", TsConfig::Simple)?;
  let dog = to_tsquery("dog", TsConfig::Simple)?;
  assert!(failed.matches(&document));
  assert_eq!(ts_rank_cd(&failed, &document), ts_rank_cd(&dog, &document));
  Ok(())
}

#[test]
fn rank_cd_ignores_failed_phrase_cover() -> Result<(), TsError> {
  let document = to_tsvector("cat dog", TsConfig::Simple);
  let polluted = to_tsquery("cat <-> zebra | dog", TsConfig::Simple)?;
  let baseline = to_tsquery("dog <-> zebra | dog", TsConfig::Simple)?;
  assert!(polluted.matches(&document));
  assert_eq!(
    ts_rank_cd(&polluted, &document),
    ts_rank_cd(&baseline, &document)
  );
  Ok(())
}

#[test]
fn rank_phrase_discards_failed_conjunct_position() -> Result<(), TsError> {
  let document = to_tsvector("a c", TsConfig::Simple);
  for text in ["('a' & 'b') | 'd'", "('a' & 'missing') | 'b'"] {
    let query = to_tsquery(&format!("({text}) <-> 'c'"), TsConfig::Simple)?;
    assert!(!query.matches(&document), "{query} must not match");
    assert_eq!(ts_rank(&query, &document), 0.0, "{query}");
    assert_eq!(ts_rank_cd(&query, &document), 0.0, "{query}");
  }
  Ok(())
}

#[test]
fn rank_phrase_scores_surviving_disjunct_only() -> Result<(), TsError> {
  let document = to_tsvector("a d c", TsConfig::Simple);
  let query = to_tsquery("(('a' & 'b') | 'd') <-> 'c'", TsConfig::Simple)?;
  let baseline = to_tsquery("'d' <-> 'c'", TsConfig::Simple)?;
  assert!(query.matches(&document));
  assert_eq!(ts_rank(&query, &document), ts_rank(&baseline, &document));
  assert_eq!(
    ts_rank_cd(&query, &document),
    ts_rank_cd(&baseline, &document)
  );
  Ok(())
}

#[test]
fn rank_phrase_keeps_negated_conjunct_position() -> Result<(), TsError> {
  let document = to_tsvector("a b c", TsConfig::Simple);
  let query = to_tsquery("((!'a') & 'b') <-> 'c'", TsConfig::Simple)?;
  let baseline = to_tsquery("'b' <-> 'c'", TsConfig::Simple)?;
  assert!(query.matches(&document));
  assert_eq!(ts_rank(&query, &document), ts_rank(&baseline, &document));
  assert_eq!(
    ts_rank_cd(&query, &document),
    ts_rank_cd(&baseline, &document)
  );
  Ok(())
}

#[test]
fn prefix_span_unions_every_matching_position() -> Result<(), TsError> {
  let vector = to_tsvector("car cart cat", TsConfig::Simple);
  let query = to_tsquery("'car':* <-> 'cat'", TsConfig::Simple)?;
  assert!(query.matches(&vector));
  assert!(!to_tsquery("'car':* <-> 'dog'", TsConfig::Simple)?.matches(&vector));
  let prefix = to_tsquery("'car':*", TsConfig::Simple)?;
  assert!(ts_rank(&prefix, &vector) > 0.0);
  assert!(ts_rank_cd(&prefix, &vector) > 0.0);
  Ok(())
}

#[test]
fn weighted_scoring_only_counts_matching_weight_position() -> Result<(), TsError> {
  let vector = TsVector::parse("'cat':1A,2D")?;
  let all = TsQuery::lexeme("cat");
  let only_d = TsQuery::parse("cat:D")?;
  let all_score = ts_rank(&all, &vector);
  let d_score = ts_rank(&only_d, &vector);
  assert!(d_score > 0.0);
  assert!(d_score < all_score);
  Ok(())
}

#[test]
fn and_folds_false_sentinel_instead_of_dropping_it() {
  let false_query = TsQuery::And(Vec::new());
  let cat = TsQuery::lexeme("cat");
  let folded = TsQuery::and_li(vec![false_query, cat.clone()]);
  assert_eq!(folded, TsQuery::And(Vec::new()));
  assert!(!folded.matches(&to_tsvector("cat", TsConfig::Simple)));

  let nested = TsQuery::and_li(vec![TsQuery::And(vec![cat, TsQuery::lexeme("dog")])]);
  assert_eq!(
    nested,
    TsQuery::And(vec![TsQuery::lexeme("cat"), TsQuery::lexeme("dog")])
  );
}

#[test]
fn phrase_offset_past_position_max_does_not_alias() -> Result<(), TsError> {
  // Both lexemes sit on the maximum position, so `'a' <-> 'b'` would need
  // position 16384; widening evaluation positions to `u32` keeps it unmatched.
  let vector = TsVector::parse("'a':16383 'b':16383")?;
  assert!(!to_tsquery("'a' <-> 'b'", TsConfig::Simple)?.matches(&vector));
  assert!(to_tsquery("'a' <0> 'b'", TsConfig::Simple)?.matches(&vector));
  Ok(())
}

#[test]
fn bare_operand_gap_skips_stopword() -> Result<(), TsError> {
  let query = to_tsquery("quick,the,fox", TsConfig::English)?;
  let text = query.to_string();
  assert!(text.starts_with("'quick' <2> 'fox'"), "{text}");
  assert!(query.matches(&to_tsvector("quick the fox", TsConfig::English)));
  Ok(())
}

#[test]
fn quoted_prefix_folding_and_eval_parse_use_the_configured_language() -> Result<(), TsError> {
  assert!(eval_tsvector_match("数据库系统", "'數據':*")?);
  let direct = to_tsquery("'數據':*", TsConfig::Auto)?;
  assert!(direct.matches(&to_tsvector("数据库系统", TsConfig::Auto)));
  Ok(())
}

#[test]
fn duplicate_lexeme_run_merges_in_one_linear_pass() -> Result<(), TsError> {
  const REPEAT_CNT: u16 = 2_000;
  let mut input = String::with_capacity(usize::from(REPEAT_CNT) * 12);
  for position in 1..=REPEAT_CNT {
    if position != 1 {
      input.push(' ');
    }
    input.push_str("'dup':");
    input.push_str(&position.to_string());
  }
  let vector = TsVector::parse(&input)?;
  assert_eq!(vector.lexeme_li().len(), 1);
  let lexeme = vector
    .find("dup")
    .ok_or(TsError::Internal("missing dup lexeme"))?;
  assert_eq!(lexeme.weight(), b'D');
  assert_eq!(lexeme.position_cnt(), usize::from(REPEAT_CNT));
  let position_li: Vec<u16> = vector.position_li("dup").collect();
  assert_eq!(position_li, (1..=REPEAT_CNT).collect::<Vec<_>>());
  Ok(())
}

#[test]
fn duplicate_lexeme_keeps_highest_weight_per_position() -> Result<(), TsError> {
  let vector = TsVector::parse("'cat':1C,2B 'cat':1A,2D,3B")?;
  assert_eq!(vector.lexeme_li().len(), 1);
  let lexeme = vector
    .find("cat")
    .ok_or(TsError::Internal("missing cat lexeme"))?;
  assert_eq!(lexeme.weight(), b'A');
  assert_eq!(vector.to_string(), "'cat':1A,2B,3B");
  Ok(())
}

#[test]
fn english_prefix_query_stays_a_bare_prefix() -> Result<(), TsError> {
  let query = to_tsquery("'cat':*", TsConfig::English)?;
  assert_eq!(query, TsQuery::prefix("cat"));
  assert!(query.matches(&to_tsvector("cats", TsConfig::English)));
  Ok(())
}

#[test]
fn leading_stopword_boolean_query_keeps_surviving_operand() -> Result<(), TsError> {
  assert_eq!(
    to_tsquery("'the' & 'cat'", TsConfig::English)?,
    TsQuery::lexeme("cat")
  );
  assert_eq!(
    to_tsquery("'the' | 'cat'", TsConfig::English)?,
    TsQuery::lexeme("cat")
  );
  let query = to_tsquery("'the' & 'cat' & 'dog'", TsConfig::English)?;
  assert_eq!(
    query,
    TsQuery::And(vec![TsQuery::lexeme("cat"), TsQuery::lexeme("dog")])
  );
  assert!(query.matches(&to_tsvector("cat dog", TsConfig::English)));
  Ok(())
}

#[test]
fn single_operand_query_collapses_to_bare_operand() -> Result<(), TsError> {
  assert_eq!(
    to_tsquery("'cat'", TsConfig::Simple)?,
    TsQuery::lexeme("cat")
  );
  assert_eq!(
    plainto_tsquery("cat", TsConfig::Simple)?,
    TsQuery::lexeme("cat")
  );
  // A `|` whose right operand is a stop word leaves one operand, which must
  // not be wrapped in an `Or` node.
  assert_eq!(
    to_tsquery("'cat' | 'the'", TsConfig::English)?,
    TsQuery::lexeme("cat")
  );
  assert_eq!(
    to_tsquery("('cat')", TsConfig::Simple)?,
    TsQuery::lexeme("cat")
  );
  Ok(())
}

#[test]
fn multi_operand_query_keeps_operator_shape() -> Result<(), TsError> {
  assert_eq!(
    to_tsquery("'cat' | 'dog'", TsConfig::Simple)?,
    TsQuery::Or(vec![TsQuery::lexeme("cat"), TsQuery::lexeme("dog")])
  );
  assert_eq!(
    to_tsquery("'cat' & 'dog'", TsConfig::Simple)?,
    TsQuery::And(vec![TsQuery::lexeme("cat"), TsQuery::lexeme("dog")])
  );
  Ok(())
}

#[test]
fn concat_shift_uses_last_position_under_mixed_weight_tag() -> Result<(), TsError> {
  // `'a'` packs position 2 with tag `D` and position 7 with tag `B`, so the
  // packed words are not numerically ordered; the ascending-position invariant
  // still makes the last word the maximum position.
  let first = TsVector::parse("'a':2D,7B")?;
  let other = TsVector::parse("'b':1D 'c':1D,2D,3D")?;
  let merged = first.concat(other);
  assert_eq!(merged.to_string(), "'a':2,7B 'b':8 'c':8,9,10");
  assert_eq!(merged.position_li("c").collect::<Vec<_>>(), [8, 9, 10]);
  Ok(())
}

#[test]
fn stripped_duplicate_lexeme_keeps_best_weight() -> Result<(), TsError> {
  let left = TsVector::parse("'cat':1C")?.strip().setweight(b'C')?;
  let right = TsVector::parse("'cat':2A")?.strip().setweight(b'A')?;
  let merged = left.concat(right);
  assert_eq!(merged.lexeme_li().len(), 1);
  let lexeme = merged
    .find("cat")
    .ok_or(TsError::Internal("missing cat lexeme"))?;
  assert_eq!(lexeme.weight(), b'A');
  assert_eq!(lexeme.position_cnt(), 0);
  Ok(())
}

#[test]
fn deep_left_phrase_is_flat_and_iterative() {
  const TERM_CNT: usize = 2_048;
  let mut query = TsQuery::lexeme("w0");
  for idx in 1..TERM_CNT {
    query = query.followed_by(TsQuery::lexeme(&format!("w{idx}")), 1);
  }
  assert!(query.needs_recheck());
  let document = (0..TERM_CNT)
    .map(|idx| format!("w{idx}"))
    .collect::<Vec<_>>()
    .join(" ");
  let vector = to_tsvector(&document, TsConfig::Simple);
  assert!(query.matches(&vector));
  assert!(ts_rank(&query, &vector) > 0.0);
  assert!(ts_rank_cd(&query, &vector) > 0.0);
  assert!(!query.matches(&TsVector::default()));
  let text = query.to_string();
  assert!(
    text.starts_with("'w0' <-> 'w1'"),
    "{}",
    &text[..text.len().min(64)]
  );
  assert!(text.ends_with("'w2047'"), "{}", &text[text.len() - 16..]);
}

#[test]
fn query_budget_rejects_oversized_parse_entry() {
  const WORD_CNT: usize = 3_000;
  let plain = (0..WORD_CNT)
    .map(|idx| format!("w{idx}"))
    .collect::<Vec<_>>()
    .join(" ");
  for result in [
    plainto_tsquery(&plain, TsConfig::Simple),
    phraseto_tsquery(&plain, TsConfig::Simple),
    websearch_to_tsquery(&plain, TsConfig::Simple),
  ] {
    assert!(
      matches!(result, Err(TsError::Syntax(msg)) if msg.contains("node")),
      "accepted oversized input"
    );
  }
  let phrase = repeat_n("'cat'", WORD_CNT)
    .collect::<Vec<_>>()
    .join(" <-> ");
  assert!(matches!(
    to_tsquery(&phrase, TsConfig::Simple),
    Err(TsError::Syntax(_))
  ));
}

#[test]
fn query_budget_applies_to_programmatic_trees() {
  let within = TsQuery::and_li(
    (0..2_047)
      .map(|idx| TsQuery::lexeme(&format!("w{idx}")))
      .collect(),
  );
  assert_eq!(within.check_budget(), Ok(()));
  let over = TsQuery::and_li(
    (0..3_000)
      .map(|idx| TsQuery::lexeme(&format!("w{idx}")))
      .collect(),
  );
  assert!(matches!(over.check_budget(), Err(TsError::Syntax(_))));
}

#[test]
fn setweight_rejects_invalid_weight() -> Result<(), TsError> {
  let vector = to_tsvector("cat", TsConfig::Simple);
  for weight in [b'Z', b'0', b' ', 0] {
    assert!(
      matches!(vector.clone().setweight(weight), Err(TsError::Syntax(_))),
      "accepted weight {weight}"
    );
  }
  let weighted_a = vector.clone().setweight(b'a')?;
  let cat_a = weighted_a
    .find("cat")
    .ok_or(TsError::Internal("missing cat lexeme"))?;
  assert_eq!(cat_a.weight(), b'A');
  let weighted_d = vector.setweight(b'D')?;
  let cat_d = weighted_d
    .find("cat")
    .ok_or(TsError::Internal("missing cat lexeme"))?;
  assert_eq!(cat_d.weight(), b'D');
  Ok(())
}

#[test]
fn parse_or_tokenize_vector_rejects_mixed_quoted_prose() {
  let prose = parse_or_tokenize_vector("'the' cats", TsConfig::English);
  assert!(!prose.contains("the"));
  assert!(prose.contains("cat"));
  assert!(prose.contains("cats"));

  let hello = parse_or_tokenize_vector("'hello' world", TsConfig::Simple);
  assert!(hello.contains("hello"));
  assert!(hello.contains("world"));

  let serialized = parse_or_tokenize_vector("'cat':1 'dog':2", TsConfig::English);
  assert_eq!(serialized.position_li("cat").collect::<Vec<_>>(), [1]);
  assert_eq!(serialized.position_li("dog").collect::<Vec<_>>(), [2]);
}

#[test]
fn query_parser_rejects_oversized_byte_input_and_malformed_range_ops() {
  let spaces = " ".repeat(70_000);
  assert_eq!(
    to_tsquery(&spaces, TsConfig::Simple),
    Err(TsError::Syntax("tsquery exceeds maximum byte length"))
  );
  let stopword_spam = "'the' | ".repeat(10_000);
  assert_eq!(
    to_tsquery(&stopword_spam, TsConfig::English),
    Err(TsError::Syntax("tsquery exceeds maximum byte length"))
  );
  assert_eq!(
    plainto_tsquery(&spaces, TsConfig::Simple),
    Err(TsError::Syntax("tsquery exceeds maximum byte length"))
  );
  assert_eq!(
    phraseto_tsquery(&spaces, TsConfig::Simple),
    Err(TsError::Syntax("tsquery exceeds maximum byte length"))
  );
  assert_eq!(
    websearch_to_tsquery(&spaces, TsConfig::Simple),
    Err(TsError::Syntax("tsquery exceeds maximum byte length"))
  );

  for bad in [
    "'a' <..> 'b'",
    "'a' <~> 'b'",
    "'a' <.1> 'b'",
    "'a' <..abc> 'b'",
    "'a' <~-1> 'b'",
  ] {
    assert_eq!(
      to_tsquery(bad, TsConfig::Simple),
      Err(TsError::Syntax("malformed phrase distance")),
      "accepted {bad}"
    );
  }
  for overflow in ["'a' <..16384> 'b'", "'a' <~16384> 'b'"] {
    assert_eq!(
      to_tsquery(overflow, TsConfig::Simple),
      Err(TsError::Syntax("phrase distance out of range")),
      "accepted {overflow}"
    );
  }
}
