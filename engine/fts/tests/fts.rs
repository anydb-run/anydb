//! Tokenizer, `tsvector`/`tsquery` and phrase tests.

use core::ops::{BitAnd, BitOr, Not};
use std::error::Error as StdError;

use anydb_fts::{
  DocStat,
  gin::{CHUNK_DOC_CNT, DocSet},
};
use anydb_fts_core::{TsConfig, TsQuery, TsVector, ts_rank};

#[test]
fn english_tokenizer_keeps_position_gaps_over_stopwords() {
  let vector = TsVector::from_text("The quick brown fox", TsConfig::English);
  assert_eq!(vector.position_li("quick").collect::<Vec<_>>(), [2]);
  assert_eq!(vector.position_li("brown").collect::<Vec<_>>(), [3]);
  assert_eq!(vector.position_li("fox").collect::<Vec<_>>(), [4]);
  assert!(!vector.contains("the"));

  let simple = TsVector::from_text("The quick brown fox", TsConfig::Simple);
  assert!(simple.contains("the"));
  assert_eq!(simple.position_li("the").collect::<Vec<_>>(), [1]);

  let repeated = TsVector::from_text("dog dog cat", TsConfig::Simple);
  assert_eq!(repeated.position_li("dog").collect::<Vec<_>>(), [1, 2]);
  let dog_rank = ts_rank(&TsQuery::lexeme("dog"), &repeated);
  let cat_rank = ts_rank(&TsQuery::lexeme("cat"), &repeated);
  assert!(dog_rank > cat_rank, "term frequency must raise the rank");
  assert!(
    ts_rank(&TsQuery::lexeme("zebra"), &repeated) < cat_rank,
    "an absent lexeme ranks below a present one"
  );
}

#[test]
fn phrase_distance_and_boolean_operators() {
  let vector = TsVector::from_text("quick brown fox", TsConfig::Simple);
  assert!(
    TsQuery::lexeme("quick")
      .followed_by(TsQuery::lexeme("brown"), 1)
      .matches(&vector)
  );
  assert!(
    !TsQuery::lexeme("quick")
      .followed_by(TsQuery::lexeme("fox"), 1)
      .matches(&vector)
  );
  assert!(
    TsQuery::lexeme("quick")
      .followed_by(TsQuery::lexeme("fox"), 2)
      .matches(&vector)
  );

  let query = TsQuery::parse("'quick' <-> 'brown'").expect("parse phrase");
  assert!(query.matches(&vector));
  assert!(query.needs_recheck());
  assert!(
    !TsQuery::parse("'brown' <-> 'quick'")
      .expect("parse reversed")
      .matches(&vector)
  );

  let and = TsQuery::lexeme("quick") & TsQuery::lexeme("fox");
  let or = TsQuery::lexeme("zebra") | TsQuery::lexeme("fox");
  let not = !TsQuery::lexeme("zebra");
  assert!(and.matches(&vector));
  assert!(or.matches(&vector));
  assert!(not.matches(&vector));
  assert!(!(TsQuery::lexeme("quick") & TsQuery::lexeme("zebra")).matches(&vector));

  let nested = TsQuery::parse("(quick | zebra) & !lazy").expect("parse nested");
  assert!(nested.matches(&vector));
}

#[test]
fn tsvector_wire_roundtrip_and_text_form() {
  let vector = TsVector::from_text("alpha beta alpha", TsConfig::Simple);
  let encoded = vector.encode().expect("encode");
  assert_eq!(TsVector::decode(&encoded).expect("decode"), vector);

  let parsed = TsVector::parse("'alpha':1,3 'beta':2").expect("parse vector");
  assert_eq!(parsed, vector);
  let merged = TsVector::parse("'alpha':1 'alpha':3 'beta':2").expect("merge duplicates");
  assert_eq!(
    merged, vector,
    "duplicate lexemes must merge their positions"
  );
  let text = parsed.to_string();
  assert_eq!(
    TsVector::parse(&text).expect("reparse"),
    parsed,
    "text form must round-trip: {text}"
  );

  assert!(TsVector::decode(&[0xFF]).is_err());
}

#[test]
fn merged_lexeme_weights_keep_the_highest_priority() {
  for (input, expected) in [
    ("'foo':1A 'foo':2D", b'A'),
    ("'foo':1D 'foo':2A", b'A'),
    ("'foo':1B 'foo':2C", b'B'),
    ("'foo':1C 'foo':2D", b'C'),
  ] {
    let vector = TsVector::parse(input).expect("parse weighted vector");
    let weight = vector.find("foo").expect("weighted lexeme").weight();
    assert_eq!(weight, expected, "PostgreSQL ranks A above D in {input}");
  }
}
#[test]
fn doc_set_streams_32_bit_chunks() {
  let mut left = DocSet::new();
  let mut right = DocSet::new();
  left.insert(3);
  left.insert(CHUNK_DOC_CNT + 5);
  right.insert(CHUNK_DOC_CNT + 5);
  right.insert(CHUNK_DOC_CNT + 6);
  left.and_assign(&right);
  assert_eq!(left.iter().collect::<Vec<_>>(), [CHUNK_DOC_CNT + 5]);

  let universe = DocSet::universe(CHUNK_DOC_CNT + 6);
  assert_eq!(universe.len(), CHUNK_DOC_CNT + 7);
  assert!(universe.contains(CHUNK_DOC_CNT + 6));
}

#[test]
fn operators_are_exposed_by_the_query_type() {
  let and: TsQuery = TsQuery::lexeme("a").bitand(TsQuery::lexeme("b"));
  let or: TsQuery = TsQuery::lexeme("a").bitor(TsQuery::lexeme("b"));
  let not: TsQuery = TsQuery::lexeme("a").not();
  assert!(matches!(and, TsQuery::And(_)));
  assert!(matches!(or, TsQuery::Or(_)));
  assert!(matches!(not, TsQuery::Not(_)));
}

#[test]
fn doc_stat_counts_unpositioned_lexemes_consistently() -> Result<(), Box<dyn StdError>> {
  // Lexemes without positions still count as one token each, and their term
  // frequency uses that same unit instead of zero.
  let vector = TsVector::parse("'beta' 'alpha'")?;
  let stat = DocStat::from_vector(&vector);
  assert_eq!(stat.doc_len, 2);
  assert_eq!(stat.term_freq("alpha"), 1);
  assert_eq!(stat.term_freq("beta"), 1);
  assert_eq!(stat.term_freq("missing"), 0);

  // Positioned lexemes keep their real frequency, and the encoded row keeps
  // the sorted order the binary-search lookup relies on.
  let positioned = TsVector::from_text("dog dog cat", TsConfig::Simple);
  let stat = DocStat::decode(&DocStat::from_vector(&positioned).encode()?)?;
  assert_eq!(stat.doc_len, 3);
  assert_eq!(stat.term_freq("cat"), 1);
  assert_eq!(stat.term_freq("dog"), 2);
  Ok(())
}
