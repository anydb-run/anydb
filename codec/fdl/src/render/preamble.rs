//! Import list and helper type emission for one generated module.

use super::{Feature, line, wline};

/// Emits only the imports used by the declarations in one module scope.
pub(crate) fn render_import_li(out: &mut String, feature: &Feature, level: usize) {
  if !feature.any() {
    return;
  }
  let mut fdl_li = vec!["ForyDeclKind", "ForySchemaMeta"];
  if feature.message_field || feature.enum_decl || feature.union {
    fdl_li.push("ForyFieldMeta");
  }
  wline!(out, level, "use anydb_fdl::{{{}}};", fdl_li.join(", "));
  let mut fory_li = vec![
    "DecodeContext",
    "EncodeContext",
    "ForyDecode",
    "ForyEncode",
    "ForyTypeDef",
    "Result",
    "TypeDef",
  ];
  if feature.message_field {
    fory_li.push("FieldDef");
    fory_li.push("ForyType");
  }
  if feature.enum_decl || feature.union {
    fory_li.push("Error");
  }
  wline!(out, level, "use anydb_fory::{{{}}};", fory_li.join(", "));
  line(out, level, "use anydb_fory::type_id;");
  if feature.numeric {
    line(out, level, "use anydb_base::SqlDecimal;");
  }
  if feature.uuid {
    line(out, level, "use uuid::Uuid;");
  }
  if feature.timestamp {
    line(out, level, "use jiff::Timestamp;");
  }
  if feature.json {
    line(out, level, "use sonic_rs::Value;");
  }
  if feature.map {
    line(out, level, "use std::collections::BTreeMap;");
  }
}

/// Renders the `bytes`/`jsonb` owner type once at the generated-file root.
pub(crate) fn render_fdl_bin(out: &mut String, level: usize) {
  line(
    out,
    level,
    "/// Owned binary value used by the FDL `bytes` scalar.",
  );
  line(out, level, "pub struct FdlBytes(pub Vec<u8>);");
  out.push('\n');
  line(out, level, "impl ForyEncode for FdlBytes {");
  line(out, level + 1, "fn fory_type_id() -> u32 {");
  line(out, level + 2, "type_id::BINARY");
  line(out, level + 1, "}");
  out.push('\n');
  line(
    out,
    level + 1,
    "fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {",
  );
  line(
    out,
    level + 2,
    "<[u8] as ForyEncode>::encode(self.0.as_slice(), ctx)",
  );
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');
  line(out, level, "impl<'a> ForyDecode<'a> for FdlBytes {");
  line(out, level + 1, "fn fory_type_id() -> u32 {");
  line(out, level + 2, "type_id::BINARY");
  line(out, level + 1, "}");
  out.push('\n');
  line(
    out,
    level + 1,
    "fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {",
  );
  line(
    out,
    level + 2,
    "Ok(Self(<&'a [u8] as ForyDecode<'a>>::decode(ctx)?.to_vec()))",
  );
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');
}
