//! Parse, validate and render one Apache Fory IDL schema.

use std::io::{self, Write};

use anydb_fdl::{Decl, parse_checked};

fn main() -> anydb_fdl::Result<()> {
  let src = r#"
package demo;

enum Role [id = 100] {
  USER = 0;
  ADMIN = 1;
}

message Account [id = 200] {
  int64 id = 1;
  string email = 2;
  optional string display_name = 3;
  Role role = 4;
  list<string> tag_li = 5;
  map<string, int64> score = 6;
}
"#;

  // Parsing validates tag ids, type ids, references and value cycles.
  let file = parse_checked(src)?;
  let mut out = io::stdout();
  for decl in &file.decl_li {
    match decl {
      Decl::Message(message) => {
        let _ = writeln!(
          out,
          "message {}: {} fields",
          message.name,
          message.field_li.len()
        );
      }
      Decl::Enum(decl) => {
        let _ = writeln!(out, "enum {}: {} values", decl.name, decl.value_li.len());
      }
      Decl::Union(decl) => {
        let _ = writeln!(out, "union {}: {} cases", decl.name, decl.case_li.len());
      }
    }
  }

  // The rendered model implements the anydb_fory traits directly.
  let _ = out.write_all(b"\n");
  let rendered = file.render_rust()?;
  let _ = out.write_all(rendered.as_bytes());
  Ok(())
}
