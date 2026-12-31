//! Guards the dialect neutrality of the shared IR surface.
//!
//! Dialect-owned identifiers must not creep back into `sql/ir/src`: system
//! function spellings live in the front ends and quote escaping lives in the
//! dialect adapter's quote style.

use std::{fs, path::Path};

const MANIFEST_DIR: &str = env!("CARGO_MANIFEST_DIR");

/// Dialect-proprietary spellings that must stay out of the IR sources.
const FORBIDDEN_LITERAL_LI: [&str; 3] =
  ["pg_listening_channels", "pg_catalog", "information_schema"];

/// A quote-doubling renderer would reintroduce dialect-owned quoting.
const FORBIDDEN_QUOTE_PATTERN: &str = "write_str(\"\\\"\")";

fn source_file_li() -> Vec<(String, String)> {
  let src = Path::new(MANIFEST_DIR).join("src");
  let mut file_li = Vec::new();
  for entry in fs::read_dir(&src).expect("read src dir") {
    let path = entry.expect("dir entry").path();
    if path.extension().is_some_and(|ext| ext == "rs") {
      let text = fs::read_to_string(&path).expect("read source file");
      file_li.push((path.display().to_string(), text));
    }
  }
  file_li
}

#[test]
fn ir_sources_carry_no_dialect_owned_spellings() {
  for (path, text) in source_file_li() {
    for literal in FORBIDDEN_LITERAL_LI {
      assert!(
        !text.contains(literal),
        "{path} must not hardcode the dialect-owned spelling {literal:?}"
      );
    }
  }
}

#[test]
fn ident_rendering_stays_out_of_the_ir() {
  for (path, text) in source_file_li() {
    assert!(
      !text.contains(FORBIDDEN_QUOTE_PATTERN),
      "{path} must not own identifier quote doubling: found {FORBIDDEN_QUOTE_PATTERN:?}"
    );
  }
}
