use anydb_base::TimeoutBudget;
use anydb_valkey_lua::{Result, ScriptStore, compile_with_timeout};

fn main() -> Result<()> {
  let src = b"return KEYS[1]";
  let mut cache = ScriptStore::new();
  let compiled = compile_with_timeout(src, TimeoutBudget::empty())?;
  cache.insert(src, compiled);
  let digest = ScriptStore::sha1hex(src);
  let _script = cache.find(&digest)?;
  Ok(())
}
