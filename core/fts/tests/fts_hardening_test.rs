//! Regression tests for the tsvector/tsquery hardening: bounded phrase
//! evaluation, parser depth, weighted round-trips and rank semantics.

use core::iter::repeat_n;

use anydb_fts_core::{
  POSITION_MAX, TsConfig, TsError, TsLexeme, TsQuery, TsVector, WEIGHT_A, WEIGHT_D, WeightMask,
  eval_tsvector_match, parse_or_tokenize_vector, plainto_tsquery, to_tsquery, to_tsvector,
  tokenize_each, ts_rank, ts_rank_cd, websearch_to_tsquery,
};

const ERROR_QUERY: &str = "valid query";
const ERROR_VECTOR: &str = "valid tsvector";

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
fn long_phrase_evaluation_stays_linear() {
  let word_li: Vec<String> = (0..40).map(|idx| format!("w{idx}")).collect();
  let document = word_li.join(" ");
  let vector = to_tsvector(&document, TsConfig::Simple);
  let query_text = word_li
    .iter()
    .map(|word| format!("'{word}'"))
    .collect::<Vec<_>>()
    .join(" <-> ");
  let query = to_tsquery(&query_text, TsConfig::Simple).unwrap();
  assert!(query.matches(&vector));
}

#[test]
fn weighted_expansion_round_trips_through_parse() {
  let query = to_tsquery("cutting:A", TsConfig::English).unwrap();
  let text = query.to_string();
  assert!(!text.contains("):"), "{text}");
  assert!(text.contains(":A"), "{text}");
  let reparsed = TsQuery::parse(&text).unwrap();
  assert_eq!(reparsed, query);

  let vector = to_tsvector("cutting", TsConfig::English).setweight(WEIGHT_A);
  assert!(reparsed.matches(&vector));

  // A zero mask must not emit a trailing colon.
  let zero = TsQuery::Weighted {
    query: Box::new(TsQuery::Lexeme("x".into())),
    weight_mask: WeightMask::NONE,
  };
  assert_eq!(zero.to_string(), "'x'");
}

#[test]
fn stopword_gap_distance_survives_phrase_parsing() {
  let query = to_tsquery("quick <-> the <-> fox", TsConfig::English).unwrap();
  let text = query.to_string();
  assert!(text.contains("<2>"), "{text}");
  assert!(query.matches(&to_tsvector("quick the fox", TsConfig::English)));
}

#[test]
fn phrase_distance_zero_and_invalid_modifier() {
  let query = to_tsquery("'a' <0> 'b'", TsConfig::Simple).unwrap();
  assert_eq!(query.to_string(), "'a' <0> 'b'");

  for input in ["cat:Z", "cat:", "cat:AE"] {
    assert!(
      to_tsquery(input, TsConfig::Simple).is_err(),
      "accepted {input}"
    );
  }
  // A bare operand is not an implicit AND in PostgreSQL tsquery syntax.
  assert!(to_tsquery("cat dog", TsConfig::Simple).is_err());
  // Whitespace-only input is the canonical empty query.
  assert_eq!(
    to_tsquery("   ", TsConfig::Simple).unwrap(),
    TsQuery::And(Vec::new())
  );
}

#[test]
fn websearch_handles_case_insensitive_or_and_negated_stopword() {
  let query = websearch_to_tsquery("cat or dog", TsConfig::English);
  let text = query.to_string();
  assert!(text.contains(" | "), "{text}");
  assert!(query.matches(&to_tsvector("cat", TsConfig::English)));
  assert!(query.matches(&to_tsvector("dog", TsConfig::English)));

  assert_eq!(
    websearch_to_tsquery("-the", TsConfig::English),
    TsQuery::And(Vec::new())
  );
  assert_eq!(
    websearch_to_tsquery("", TsConfig::English),
    TsQuery::And(Vec::new())
  );
  assert!(
    !plainto_tsquery("the", TsConfig::English).matches(&to_tsvector("the", TsConfig::English))
  );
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
fn lexeme_merge_derives_weight_from_position() {
  let stripped = TsLexeme::new("cat", Default::default(), WEIGHT_A);
  let positioned = TsLexeme::with_pos_weight_li("cat", vec![(1, WEIGHT_D)]);
  let vector = TsVector::from_lexeme_li(vec![stripped, positioned]);
  let lexeme = vector.find("cat").unwrap();
  assert_eq!(lexeme.weight(), WEIGHT_D);
  assert_eq!(lexeme.position_li().collect::<Vec<_>>(), [1]);
  assert_eq!(lexeme.pos_weight(0), WEIGHT_D);
}

#[test]
fn concat_deduplicates_position_after_clamping() {
  let first = TsVector::from_lexeme_li(vec![TsLexeme::with_pos_weight_li(
    "a",
    vec![(POSITION_MAX - 1, WEIGHT_D), (POSITION_MAX, WEIGHT_D)],
  )]);
  let second = TsVector::from_lexeme_li(vec![TsLexeme::with_pos_weight_li(
    "a",
    vec![(1, WEIGHT_D), (2, WEIGHT_D)],
  )]);
  let merged = first.concat(second);
  let lexeme = merged.find("a").unwrap();
  // Both appended positions clamp onto `POSITION_MAX` and deduplicate, while
  // the first operand keeps its own earlier position.
  assert_eq!(
    lexeme.position_li().collect::<Vec<_>>(),
    [POSITION_MAX - 1, POSITION_MAX]
  );
}

#[test]
fn vector_parse_rejects_stray_byte_after_a_position() {
  assert!(TsVector::parse("'cat':1Z").is_err());
  assert!(TsVector::parse("'cat':1AB").is_err());
  assert!(TsVector::parse("'cat':1 'dog':2").is_ok());
}

#[test]
fn vector_parse_unescapes_bare_lexeme() {
  let vector = TsVector::parse(r"ca\t:1").expect(ERROR_VECTOR);
  let lexeme = vector.find("cat").expect(ERROR_VECTOR);
  assert_eq!(lexeme.position_li().collect::<Vec<_>>(), [1]);
}

#[test]
fn binary_codec_rejects_invalid_position() {
  let v2 = [2_u8, 0, 0, 0, 1, 0, 0, 0, 1, b'c', WEIGHT_D, 0, 1, 0, 0];
  assert!(TsVector::decode(&v2).is_err());
}

#[test]
fn binary_codec_normalizes_unordered_position() {
  // One lexeme `c` with positions 2 then 1, forcing the slow decode path.
  let raw = [
    2_u8, 0, 0, 0, 1, 0, 0, 0, 1, b'c', WEIGHT_D, 0, 2, 0, 2, 0, 1,
  ];
  let vector = TsVector::decode(&raw).expect(ERROR_VECTOR);
  assert_eq!(
    vector
      .find("c")
      .expect(ERROR_VECTOR)
      .position_li()
      .collect::<Vec<_>>(),
    [1, 2]
  );
}

#[test]
fn binary_codec_rejects_empty_lexeme_and_invalid_weight() {
  let empty_lexeme = [2_u8, 0, 0, 0, 1, 0, 0, 0, 0, WEIGHT_D, 0, 0];
  assert!(TsVector::decode(&empty_lexeme).is_err());

  let bad_weight = [2_u8, 0, 0, 0, 1, 0, 0, 0, 1, b'c', b'Z', 0, 0];
  assert!(TsVector::decode(&bad_weight).is_err());
}

#[test]
fn negated_phrase_uses_position_level_complement() {
  let negate_left = TsQuery::Phrase {
    left: Box::new(TsQuery::Not(Box::new(TsQuery::lexeme("a")))),
    right: Box::new(TsQuery::lexeme("b")),
    distance: 1,
  };
  assert!(!negate_left.matches(&to_tsvector("a b", TsConfig::Simple)));
  assert!(negate_left.matches(&to_tsvector("c b", TsConfig::Simple)));

  let negate_right = TsQuery::Phrase {
    left: Box::new(TsQuery::lexeme("a")),
    right: Box::new(TsQuery::Not(Box::new(TsQuery::lexeme("b")))),
    distance: 1,
  };
  assert!(negate_right.matches(&to_tsvector("a c", TsConfig::Simple)));
  assert!(!negate_right.matches(&to_tsvector("a b", TsConfig::Simple)));
}

#[test]
fn mixed_width_phrase_right_aligns_narrow_operand() {
  let vector = to_tsvector("a b c d", TsConfig::Simple);
  let narrow = TsQuery::lexeme("a");
  let wide = TsQuery::lexeme("b").followed_by(TsQuery::lexeme("c"), 1);
  let left = TsQuery::or_li(vec![narrow, wide]);
  let query = left.followed_by(TsQuery::lexeme("d"), 2);
  assert!(query.matches(&vector));
}

#[test]
fn cjk_bare_query_segments_into_adjacent_phrase() {
  let vector = to_tsvector("数据库查询优化", TsConfig::Auto);
  let query = to_tsquery("数据库查询", TsConfig::Auto).expect(ERROR_QUERY);
  assert!(query.matches(&vector));
}

#[test]
fn rank_ignores_non_matching_and_negated_operand() {
  let cat = to_tsvector("cat", TsConfig::Simple);
  assert_eq!(
    ts_rank(&to_tsquery("cat & zebra", TsConfig::Simple).unwrap(), &cat),
    0.0
  );
  let negated = to_tsquery("cat & !cat", TsConfig::Simple).unwrap();
  assert_eq!(ts_rank(&negated, &cat), 0.0);

  let doubled = to_tsvector("cat cat", TsConfig::Simple);
  let not_cat = to_tsquery("!cat", TsConfig::Simple).unwrap();
  assert_eq!(ts_rank_cd(&not_cat, &doubled), 0.0);

  let left = TsQuery::or_li(vec![
    to_tsquery("cat", TsConfig::Simple).unwrap(),
    to_tsquery("dog", TsConfig::Simple).unwrap(),
  ]);
  let right = TsQuery::or_li(vec![
    to_tsquery("dog", TsConfig::Simple).unwrap(),
    to_tsquery("cat", TsConfig::Simple).unwrap(),
  ]);
  let document = to_tsvector("cat dog", TsConfig::Simple);
  assert_eq!(ts_rank(&left, &document), ts_rank(&right, &document));
}

#[test]
fn rank_cd_ignores_failed_disjunct_cover() {
  let document = to_tsvector("cat dog", TsConfig::Simple);
  let failed = to_tsquery("cat & zebra | dog", TsConfig::Simple).unwrap();
  let dog = to_tsquery("dog", TsConfig::Simple).unwrap();
  assert!(failed.matches(&document));
  assert_eq!(ts_rank_cd(&failed, &document), ts_rank_cd(&dog, &document));
}

#[test]
fn rank_cd_ignores_failed_phrase_cover() {
  let document = to_tsvector("cat dog", TsConfig::Simple);
  let polluted = to_tsquery("cat <-> zebra | dog", TsConfig::Simple).unwrap();
  let baseline = to_tsquery("dog <-> zebra | dog", TsConfig::Simple).unwrap();
  assert!(polluted.matches(&document));
  assert_eq!(
    ts_rank_cd(&polluted, &document),
    ts_rank_cd(&baseline, &document)
  );
}

#[test]
fn prefix_span_unions_every_matching_position() {
  let vector = to_tsvector("car cart cat", TsConfig::Simple);
  let query = to_tsquery("'car':* <-> 'cat'", TsConfig::Simple).unwrap();
  assert!(query.matches(&vector));
  assert!(
    !to_tsquery("'car':* <-> 'dog'", TsConfig::Simple)
      .unwrap()
      .matches(&vector)
  );
  assert!(ts_rank_cd(&to_tsquery("'car':*", TsConfig::Simple).unwrap(), &vector) > 0.0);
}

#[test]
fn weighted_scoring_only_counts_matching_weight_position() {
  let vector = TsVector::from_lexeme_li(vec![TsLexeme::with_pos_weight_li(
    "cat",
    vec![(1, WEIGHT_A), (2, WEIGHT_D)],
  )]);
  let all = TsQuery::lexeme("cat");
  let only_d = TsQuery::Weighted {
    query: Box::new(TsQuery::lexeme("cat")),
    weight_mask: WeightMask::D,
  };
  let all_score = ts_rank(&all, &vector);
  let d_score = ts_rank(&only_d, &vector);
  assert!(d_score > 0.0);
  assert!(d_score < all_score);
}

#[test]
fn tokenize_each_matches_tsvector_emission() {
  let text = "running 数据库系统 cats";
  let mut emitted = Vec::new();
  tokenize_each(text, TsConfig::Auto, |form, position| {
    emitted.push((form.to_owned(), position));
  });
  assert!(emitted.iter().all(|(form, _)| !form.is_empty()));

  let vector = to_tsvector(text, TsConfig::Auto);
  let mut expected: Vec<(String, u16)> = vector
    .lexeme_li()
    .iter()
    .flat_map(|lexeme| {
      lexeme
        .position_li()
        .map(|position| (lexeme.text().to_owned(), position))
    })
    .collect();
  emitted.sort_unstable();
  expected.sort_unstable();
  assert_eq!(emitted, expected);
}

#[test]
fn quoted_prefix_folding_and_eval_parse_use_the_configured_language() {
  assert!(eval_tsvector_match("数据库系统", "'數據':*").unwrap());
  let direct = to_tsquery("'數據':*", TsConfig::Auto).unwrap();
  assert!(direct.matches(&to_tsvector("数据库系统", TsConfig::Auto)));
}
