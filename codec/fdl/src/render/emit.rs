//! Rust source emission for validated declarations.

use core::fmt::Write;

use crate::{
  ast::{Decl, EnumDecl, Message, TypeExpr, Union},
  meta::ForyDeclKind,
  render::{
    Feature, INDENT,
    ctx::RenderCtx,
    field_desc,
    ident::{pascal_case, rust_ident, snake_case},
    order::canonical_order,
  },
};

/// Emits indentation without allocating a per-line string.
fn push_indent(out: &mut String, level: usize) {
  for _ in 0..level {
    out.push_str(INDENT);
  }
}

fn line(out: &mut String, level: usize, text: &str) {
  push_indent(out, level);
  out.push_str(text);
  out.push('\n');
}

macro_rules! wline {
  ($out:expr, $level:expr, $($arg:tt)*) => {{
    push_indent($out, $level);
    let _ = writeln!($out, $($arg)*);
  }};
}

fn ensure_blank_line(out: &mut String) {
  if !out.is_empty() && !out.ends_with("\n\n") {
    out.push('\n');
  }
}

/// Emits only the imports used by the declarations in one module scope.
pub(crate) fn render_import_li(out: &mut String, feature: &Feature, level: usize) {
  if !feature.any() {
    return;
  }
  let mut fdl_li = vec!["ForyDeclKind", "ForySchemaMeta"];
  if feature.message_field || feature.enum_decl || feature.union {
    fdl_li.push("ForyFieldMeta");
  }
  line(
    out,
    level,
    &format!("use anydb_fdl::{{{}}};", fdl_li.join(", ")),
  );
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
  line(
    out,
    level,
    &format!("use anydb_fory::{{{}}};", fory_li.join(", ")),
  );
  line(out, level, "use anydb_fory::type_id;");
  if feature.numeric {
    line(out, level, "use anydb_base::PgNumeric;");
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
pub(crate) fn render_fdl_bytes(out: &mut String, level: usize) {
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

pub(crate) fn render_module<'a>(
  ctx: &RenderCtx<'a>,
  decl_li: &'a [Decl<'a>],
  scope: &mut Vec<&'a str>,
  module: &mut Vec<String>,
  level: usize,
  out: &mut String,
) {
  for decl in decl_li {
    match decl {
      Decl::Message(message) => render_message(ctx, message, scope, module, level, out),
      Decl::Enum(decl) => render_enum(ctx, decl, scope, level, out),
      Decl::Union(union) => render_union(ctx, union, scope, module, level, out),
    }
    ensure_blank_line(out);
  }
}

fn render_message<'a>(
  ctx: &RenderCtx<'a>,
  message: &'a Message<'a>,
  scope: &mut Vec<&'a str>,
  module: &mut Vec<String>,
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(message.name));
  scope.push(message.name);
  let type_id = ctx.info_by_scope(scope).map_or(0, |info| info.type_id);

  wline!(
    out,
    level,
    "// Generated from the FDL message `{}`.",
    message.name
  );
  wline!(out, level, "pub struct {rust_name} {{");
  for field in &message.field_li {
    let field_rust = rust_ident(&snake_case(field.name));
    let ty = ctx.field_rust(field, scope, module);
    wline!(out, level + 1, "pub {field_rust}: {ty},");
  }
  wline!(out, level, "}}");
  out.push('\n');

  render_schema_meta(
    out,
    &MetaHead {
      rust_name: &rust_name,
      name: message.name,
      kind: ForyDeclKind::Message,
      type_id,
    },
    message.field_li.iter().map(|field| {
      (
        field.tag as u32,
        field.name,
        field_desc(field),
        ctx.wire_id(&field.ty, scope),
        field.optional,
      )
    }),
    level,
  );

  let order_li = canonical_order(&message.field_li);
  render_message_encode(ctx, message, scope, &order_li, level, out);
  render_message_decode(
    ctx,
    message,
    (scope.as_slice(), order_li.as_slice()),
    module,
    level,
    out,
  );
  render_message_type_def(ctx, message, scope, type_id, level, out);

  if !message.decl_li.is_empty() {
    let child_module = rust_ident(&snake_case(message.name));
    module.push(child_module.clone());
    wline!(out, level, "pub mod {child_module} {{");
    let child_feature = Feature::new(&message.decl_li);
    if child_feature.any() {
      render_import_li(out, &child_feature, level + 1);
      out.push('\n');
    }
    render_module(ctx, &message.decl_li, scope, module, level + 1, out);
    wline!(out, level, "}}");
    module.pop();
  }
  scope.pop();
}

fn render_enum<'a>(
  ctx: &RenderCtx<'a>,
  decl: &'a EnumDecl<'a>,
  scope: &mut Vec<&'a str>,
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(decl.name));
  scope.push(decl.name);
  let type_id = ctx.info_by_scope(scope).map_or(0, |info| info.type_id);

  wline!(
    out,
    level,
    "// Generated from the FDL enum `{}`.",
    decl.name
  );
  line(out, level, "#[repr(i32)]");
  wline!(out, level, "pub enum {rust_name} {{");
  for value in &decl.value_li {
    wline!(
      out,
      level + 1,
      "{} = {}i32,",
      rust_ident(&pascal_case(value.name)),
      value.value
    );
  }
  wline!(out, level, "}}");
  out.push('\n');

  render_schema_meta(
    out,
    &MetaHead {
      rust_name: &rust_name,
      name: decl.name,
      kind: ForyDeclKind::Enum,
      type_id,
    },
    decl.value_li.iter().map(|value| {
      (
        value.value as u32,
        value.name,
        String::from("enum value"),
        0,
        false,
      )
    }),
    level,
  );

  line(out, level, &format!("impl ForyEncode for {rust_name} {{"));
  line(out, level + 1, "fn fory_type_id() -> u32 {");
  line(out, level + 2, "type_id::ENUM");
  line(out, level + 1, "}");
  out.push('\n');
  line(
    out,
    level + 1,
    "fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {",
  );
  line(out, level + 2, "let value = match self {");
  for value in &decl.value_li {
    wline!(
      out,
      level + 3,
      "Self::{} => {}u32,",
      rust_ident(&pascal_case(value.name)),
      value.value as u32
    );
  }
  line(out, level + 2, "};");
  line(out, level + 2, "ForyEncode::encode(&value, ctx)?;");
  line(out, level + 2, "Ok(())");
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');

  line(
    out,
    level,
    &format!("impl<'a> ForyDecode<'a> for {rust_name} {{"),
  );
  line(
    out,
    level + 1,
    "fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {",
  );
  line(
    out,
    level + 2,
    "let value = <u32 as ForyDecode>::decode(ctx)?;",
  );
  line(out, level + 2, "Ok(match value {");
  for value in &decl.value_li {
    wline!(
      out,
      level + 3,
      "{}u32 => Self::{},",
      value.value as u32,
      rust_ident(&pascal_case(value.name))
    );
  }
  wline!(
    out,
    level + 3,
    "_ => return Err(Error::Corrupt(\"unknown {} enum value\")),",
    decl.name
  );
  line(out, level + 2, "})");
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');

  render_empty_type_def(&rust_name, decl.name, type_id, level, out);
  scope.pop();
}

fn render_union<'a>(
  ctx: &RenderCtx<'a>,
  union: &'a Union<'a>,
  scope: &mut Vec<&'a str>,
  module: &[String],
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(union.name));
  scope.push(union.name);
  let type_id = ctx.info_by_scope(scope).map_or(0, |info| info.type_id);

  wline!(
    out,
    level,
    "// Generated from the FDL union `{}`.",
    union.name
  );
  wline!(out, level, "pub enum {rust_name} {{");
  for case in &union.case_li {
    let ty = ctx.field_rust(case, scope, module);
    wline!(
      out,
      level + 1,
      "{}({ty}),",
      rust_ident(&pascal_case(case.name))
    );
  }
  wline!(out, level, "}}");
  out.push('\n');

  render_schema_meta(
    out,
    &MetaHead {
      rust_name: &rust_name,
      name: union.name,
      kind: ForyDeclKind::Union,
      type_id,
    },
    union.case_li.iter().map(|case| {
      (
        case.tag as u32,
        case.name,
        field_desc(case),
        ctx.wire_id(&case.ty, scope),
        case.optional,
      )
    }),
    level,
  );

  line(out, level, &format!("impl ForyEncode for {rust_name} {{"));
  line(out, level + 1, "fn fory_type_id() -> u32 {");
  line(out, level + 2, "type_id::TYPED_UNION");
  line(out, level + 1, "}");
  out.push('\n');
  line(
    out,
    level + 1,
    "fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {",
  );
  line(out, level + 2, "match self {");
  for case in &union.case_li {
    wline!(
      out,
      level + 3,
      "Self::{}(value) => {{",
      rust_ident(&pascal_case(case.name))
    );
    wline!(
      out,
      level + 4,
      "ForyEncode::encode(&{}u32, ctx)?;",
      case.tag
    );
    encode_value(
      out,
      level + 4,
      ValuePlan {
        value: "value",
        ref_: "value",
        ty: &case.ty,
        reference: case.reference,
        optional: case.optional,
      },
      scope,
      ctx,
    );
    wline!(out, level + 3, "}}");
  }
  line(out, level + 2, "}");
  line(out, level + 2, "Ok(())");
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');

  line(
    out,
    level,
    &format!("impl<'a> ForyDecode<'a> for {rust_name} {{"),
  );
  line(
    out,
    level + 1,
    "fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {",
  );
  line(
    out,
    level + 2,
    "let case = <u32 as ForyDecode>::decode(ctx)?;",
  );
  line(out, level + 2, "Ok(match case {");
  for case in &union.case_li {
    let expr = decode_expr(&case.ty, case.reference, case.optional, scope, module, ctx);
    wline!(
      out,
      level + 3,
      "{}u32 => Self::{}({expr}),",
      case.tag,
      rust_ident(&pascal_case(case.name))
    );
  }
  wline!(
    out,
    level + 3,
    "_ => return Err(Error::Corrupt(\"unknown {} union case\")),",
    union.name
  );
  line(out, level + 2, "})");
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');

  render_empty_type_def(&rust_name, union.name, type_id, level, out);
  scope.pop();
}

struct MetaHead<'a> {
  rust_name: &'a str,
  name: &'a str,
  kind: ForyDeclKind,
  type_id: u32,
}

fn render_schema_meta<'b>(
  out: &mut String,
  head: &MetaHead<'_>,
  field_iter: impl Iterator<Item = (u32, &'b str, String, u32, bool)>,
  level: usize,
) {
  let kind_text = match head.kind {
    ForyDeclKind::Message => "ForyDeclKind::Message",
    ForyDeclKind::Enum => "ForyDeclKind::Enum",
    ForyDeclKind::Union => "ForyDeclKind::Union",
  };
  line(out, level, &format!("impl {} {{", head.rust_name));
  line(
    out,
    level + 1,
    "pub const FORY_SCHEMA_META: ForySchemaMeta = ForySchemaMeta {",
  );
  wline!(out, level + 2, "type_id: {}u32,", head.type_id);
  wline!(out, level + 2, "name: \"{}\",", head.name);
  wline!(out, level + 2, "kind: {kind_text},");
  let mut iter = field_iter.peekable();
  if iter.peek().is_none() {
    line(out, level + 2, "field_li: &[],");
  } else {
    line(out, level + 2, "field_li: &[");
    for (tag, field_name, desc, wire_id, optional) in iter {
      wline!(
        out,
        level + 3,
        "ForyFieldMeta {{ tag: {tag}u32, name: \"{field_name}\", \
         type_desc: \"{desc}\", wire_id: {wire_id}u32, optional: {optional} }},"
      );
    }
    line(out, level + 2, "],");
  }
  line(out, level + 1, "};");
  line(out, level, "}");
  out.push('\n');
}

fn render_message_encode<'a>(
  ctx: &RenderCtx<'a>,
  message: &'a Message<'a>,
  scope: &[&'a str],
  order_li: &[usize],
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(message.name));
  let field_li = &message.field_li;
  line(out, level, &format!("impl ForyEncode for {rust_name} {{"));
  line(out, level + 1, "fn fory_type_id() -> u32 {");
  line(out, level + 2, "type_id::COMPATIBLE_STRUCT");
  line(out, level + 1, "}");
  out.push('\n');
  line(out, level + 1, "fn needs_type_info() -> bool {");
  line(out, level + 2, "true");
  line(out, level + 1, "}");
  out.push('\n');
  line(out, level + 1, "fn type_def_opt() -> Option<TypeDef> {");
  line(
    out,
    level + 2,
    "Option::Some(<Self as ForyTypeDef>::type_def())",
  );
  line(out, level + 1, "}");
  out.push('\n');
  line(out, level + 1, "fn type_id_opt() -> Option<u32> {");
  line(
    out,
    level + 2,
    "Option::Some(<Self as ForyTypeDef>::TYPE_ID)",
  );
  line(out, level + 1, "}");
  out.push('\n');
  line(
    out,
    level + 1,
    "fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {",
  );
  if field_li.is_empty() {
    line(out, level + 2, "let _ = ctx;");
  }
  for index in order_li {
    if let Some(field) = field_li.get(*index) {
      let name = rust_ident(&snake_case(field.name));
      let value = format!("self.{name}");
      let ref_ = format!("&self.{name}");
      encode_value(
        out,
        level + 2,
        ValuePlan {
          value: &value,
          ref_: &ref_,
          ty: &field.ty,
          reference: field.reference,
          optional: field.optional,
        },
        scope,
        ctx,
      );
    }
  }
  line(out, level + 2, "Ok(())");
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');
}

fn render_message_decode<'a>(
  ctx: &RenderCtx<'a>,
  message: &'a Message<'a>,
  fields: (&[&'a str], &[usize]),
  module: &[String],
  level: usize,
  out: &mut String,
) {
  let (scope, order_li) = fields;
  let rust_name = rust_ident(&pascal_case(message.name));
  let field_li = &message.field_li;
  line(
    out,
    level,
    &format!("impl<'a> ForyDecode<'a> for {rust_name} {{"),
  );
  line(
    out,
    level + 1,
    "fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {",
  );
  if field_li.is_empty() {
    line(out, level + 2, "let _ = ctx;");
  }
  for index in order_li {
    if let Some(field) = field_li.get(*index) {
      let expr = decode_expr(
        &field.ty,
        field.reference,
        field.optional,
        scope,
        module,
        ctx,
      );
      wline!(out, level + 2, "let value_{index} = {expr};");
    }
  }
  if field_li.is_empty() {
    line(out, level + 2, "Ok(Self {})");
  } else {
    line(out, level + 2, "Ok(Self {");
    for (index, field) in field_li.iter().enumerate() {
      wline!(
        out,
        level + 3,
        "{}: value_{index},",
        rust_ident(&snake_case(field.name))
      );
    }
    line(out, level + 2, "})");
  }
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');
}

fn render_message_type_def<'a>(
  ctx: &RenderCtx<'a>,
  message: &'a Message<'a>,
  scope: &[&'a str],
  type_id: u32,
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(message.name));
  let name = message.name;
  let field_li = &message.field_li;
  line(out, level, &format!("impl ForyTypeDef for {rust_name} {{"));
  wline!(out, level + 1, "const TYPE_ID: u32 = {type_id}u32;");
  line(out, level + 1, "fn type_def() -> TypeDef {");
  line(out, level + 2, "TypeDef::new(");
  wline!(out, level + 3, "{type_id}u32,");
  wline!(out, level + 3, "\"{name}\",");
  if field_li.is_empty() {
    line(out, level + 3, "vec![],");
  } else {
    line(out, level + 3, "vec![");
    for field in field_li {
      let ty = ctx.fory_type_expr(&field.ty, false, scope);
      wline!(
        out,
        level + 4,
        "FieldDef {{ tag: {}i32, name: String::from(\"{}\"), ty: {ty}, nullable: {} }},",
        field.tag,
        field.name,
        field.optional
      );
    }
    line(out, level + 3, "],");
  }
  line(out, level + 2, ")");
  line(
    out,
    level + 2,
    ".expect(\"the generated FDL type definition is valid\")",
  );
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');
}

fn render_empty_type_def(
  rust_name: &str,
  name: &str,
  type_id: u32,
  level: usize,
  out: &mut String,
) {
  line(out, level, &format!("impl ForyTypeDef for {rust_name} {{"));
  wline!(out, level + 1, "const TYPE_ID: u32 = {type_id}u32;");
  line(out, level + 1, "fn type_def() -> TypeDef {");
  line(out, level + 2, "TypeDef::new(");
  wline!(out, level + 3, "{type_id}u32,");
  wline!(out, level + 3, "\"{name}\",");
  line(out, level + 3, "vec![],");
  line(out, level + 2, ")");
  line(
    out,
    level + 2,
    ".expect(\"the generated FDL type definition is valid\")",
  );
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');
}

struct ValuePlan<'a, 'b> {
  value: &'b str,
  ref_: &'b str,
  ty: &'a TypeExpr<'a>,
  reference: bool,
  optional: bool,
}

fn encode_value<'a>(
  out: &mut String,
  level: usize,
  plan: ValuePlan<'a, '_>,
  scope: &[&'a str],
  ctx: &RenderCtx<'a>,
) {
  let ty = plan.ty;
  let is_struct = ctx.is_message(ty, scope);
  let direct_ref = plan.reference && !is_collection(ty);
  let optional = plan.optional;
  if is_struct {
    if direct_ref {
      if optional {
        line(out, level, &format!("match {} {{", plan.ref_));
        line(out, level + 1, "Option::Some(value) => {");
        line(
          out,
          level + 2,
          "ctx.out().push(type_id::REF_NOT_NULL as u8);",
        );
        line(out, level + 2, "ctx.write_struct(value.as_ref())?;");
        line(out, level + 1, "}");
        line(out, level + 1, "Option::None => {");
        line(out, level + 2, "ctx.out().push(type_id::REF_NULL as u8);");
        line(out, level + 1, "}");
        line(out, level, "}");
      } else {
        line(
          out,
          level,
          &format!("ctx.write_struct({}.as_ref())?;", plan.value),
        );
      }
    } else if optional {
      line(
        out,
        level,
        &format!("ctx.write_opt_struct_field({})?;", plan.ref_),
      );
    } else {
      line(
        out,
        level,
        &format!("ctx.write_struct_field({})?;", plan.ref_),
      );
    }
    return;
  }
  if direct_ref {
    if optional {
      line(out, level, &format!("match {} {{", plan.ref_));
      line(out, level + 1, "Option::Some(value) => {");
      line(
        out,
        level + 2,
        "ctx.out().push(type_id::REF_NOT_NULL as u8);",
      );
      line(out, level + 2, "ForyEncode::encode(value.as_ref(), ctx)?;");
      line(out, level + 1, "}");
      line(out, level + 1, "Option::None => {");
      line(out, level + 2, "ctx.out().push(type_id::REF_NULL as u8);");
      line(out, level + 1, "}");
      line(out, level, "}");
    } else {
      line(
        out,
        level,
        &format!("ForyEncode::encode({}.as_ref(), ctx)?;", plan.value),
      );
    }
    return;
  }
  line(
    out,
    level,
    &format!("ForyEncode::encode({}, ctx)?;", plan.ref_),
  );
}

fn decode_expr<'a>(
  ty: &TypeExpr<'a>,
  reference: bool,
  optional: bool,
  scope: &[&'a str],
  module: &[String],
  ctx: &RenderCtx<'a>,
) -> String {
  let is_struct = ctx.is_message(ty, scope);
  let base = ctx.type_rust(ty, scope, module);
  let direct_ref = reference && !is_collection(ty);
  if is_struct {
    if direct_ref {
      if optional {
        format!("ctx.read_opt_struct_field::<{base}>()?.map(Box::new)")
      } else {
        format!("Box::new(ctx.read_struct_field::<{base}>()?)")
      }
    } else if optional {
      format!("ctx.read_opt_struct_field::<{base}>()?")
    } else {
      format!("ctx.read_struct_field::<{base}>()?")
    }
  } else if direct_ref {
    if optional {
      format!("<Option<{base}> as ForyDecode>::decode(ctx)?.map(Box::new)")
    } else {
      format!("Box::new(<{base} as ForyDecode>::decode(ctx)?)")
    }
  } else if optional {
    format!("<Option<{base}> as ForyDecode>::decode(ctx)?")
  } else {
    format!("<{base} as ForyDecode>::decode(ctx)?")
  }
}

fn is_collection(ty: &TypeExpr<'_>) -> bool {
  matches!(ty, TypeExpr::List(_) | TypeExpr::Map(..))
}
