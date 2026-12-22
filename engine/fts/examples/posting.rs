//! Build a term query and inspect the two scan ranges for a prefix.
use std::{
  error::Error,
  io::{Write, stdout},
};

use anydb_base::IndexId;
use anydb_fts::{gin::ShardedGin, key::GinConfig};
use anydb_fts_core::{TsConfig, TsQuery, TsVector};

fn main() -> Result<(), Box<dyn Error>> {
  let gin = ShardedGin::new(GinConfig::new(1024, IndexId::new(7)))?;
  let query = TsQuery::lexeme("rust") & TsQuery::prefix("dat");
  let vector = TsVector::from_text("Rust database", TsConfig::Simple);
  assert!(query.matches(&vector));

  let key = gin.key();
  let mut out = stdout().lock();
  writeln!(out, "{:?}", key.chunk_prefix_span("dat"))?;
  writeln!(out, "{:?}", key.delta_prefix_span("dat"))?;
  Ok(())
}
