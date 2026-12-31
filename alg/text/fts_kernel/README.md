[![crates.io](https://img.shields.io/crates/v/fts_kernel.svg)](https://crates.io/crates/fts_kernel) [![docs.rs](https://img.shields.io/docsrs/fts_kernel)](https://docs.rs/fts_kernel) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org/MulanPSL2)

# fts_kernel

Multilingual full-text segmentation, `tsvector`/`tsquery` parser, phrase-position evaluator, and ranking kernel powered by `mcut` and `lexf`.

- [Features](#features)
- [Usage](#usage)
- [API](#api)

## Features

- Multilingual segmentation and morphological expansion combining `mcut` (`CutMode::Search` / `CutMode::Precise`) with `lexf` so surface and stem forms share the same 1-based token position
- PostgreSQL-compatible `TsVector` text parser/formatter (`'lex':1,2A`) and compact versioned binary codec (`encode` / `decode`) with bounds-checked `SliceReader`
- Complete `TsQuery` AST supporting boolean operators (`&`, `|`, `!`), prefix matching (`:*`), weight masks (`A..=D`), flat iterative phrase chains (`<->`, `<N>`), and bounded-distance proximity (`PhraseRange`)
- Query builders: `to_tsquery`, `plainto_tsquery`, `phraseto_tsquery`, `websearch_to_tsquery`, and `parse_or_build_query`
- Explicit-stack AST evaluation and drop with node/depth budgets (`MAX_QUERY_NODE`, `MAX_QUERY_DEPTH`) to prevent stack overflow and denial-of-service inputs
- Relevance scoring via `ts_rank` and cover-density `ts_rank_cd`

## Usage

```rust
use fts_kernel::{
  TsConfig, TsError, TsQuery, TsVector, eval_tsvector_match, phraseto_tsquery, plainto_tsquery,
  to_tsquery, to_tsvector, ts_rank, ts_rank_cd, websearch_to_tsquery,
};

fn main() -> Result<(), TsError> {
  // Multilingual segmentation preserves phrase positions across CJK and English.
  let cjk_vec = to_tsvector("数据库查询优化引擎", TsConfig::Auto);
  let cjk_phrase = phraseto_tsquery("数据库 查询", TsConfig::Auto)?;
  assert!(cjk_phrase.matches(&cjk_vec));

  // English stemming and stop-word gap preservation.
  let en_vec = to_tsvector("Cutting sharp tools rapidly", TsConfig::English);
  let en_query = to_tsquery("cut <-> sharp", TsConfig::English)?;
  assert!(en_query.matches(&en_vec));

  // Plain and Google-style websearch query builders.
  let plain = plainto_tsquery("sharp tools", TsConfig::English)?;
  assert!(plain.matches(&en_vec));
  let web = websearch_to_tsquery("\"sharp tools\" OR engine -missing", TsConfig::English)?;
  assert!(web.matches(&en_vec));

  // Weighted vectors, binary round-trip, and relevance ranking.
  let weighted = to_tsvector("cat", TsConfig::Simple)
    .setweight(b'A')?
    .concat(to_tsvector("dog", TsConfig::Simple).setweight(b'B')?);
  let encoded = weighted.encode()?;
  let decoded = TsVector::decode(&encoded)?;
  assert_eq!(decoded, weighted);

  let q = TsQuery::parse("cat:A & dog:B")?;
  assert!(eval_tsvector_match(&decoded.to_string(), "cat:A & dog:B")?);
  println!(
    "vector={} rank={:.3} rank_cd={:.3}",
    decoded,
    ts_rank(&q, &decoded),
    ts_rank_cd(&q, &decoded),
  );
  Ok(())
}
```

## API

- `TsConfig`, `TsError`, `TsLexeme`, `TsVector`, `TsQuery`, `WeightMask`: core configuration, error, vector, and query types
- `to_tsvector(text: &str, cfg: TsConfig) -> TsVector`: tokenizes and normalizes text into a sorted `TsVector`
- `to_tsquery`, `plainto_tsquery`, `phraseto_tsquery`, `websearch_to_tsquery`: query parsers and builders returning `Result<TsQuery, TsError>`
- `parse_or_tokenize_vector`, `parse_or_build_query`, `eval_tsvector_match`: raw text matching helpers
- `ts_rank`, `ts_rank_cd`: term-frequency and cover-density relevance scoring
- `TsVector::encode` / `TsVector::decode`: compact binary serialization and bounds-checked decoding
