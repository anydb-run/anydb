//! Declaration, metadata and trait implementation emission.

use core::iter::empty;

use anydb_fory::to_snake_case;

use crate::{
  ast::{Decl, EnumDecl, Message, Union},
  meta::ForyDeclKind,
  render::{
    Feature,
    ctx::{RenderCtx, canonical_order},
    field_desc,
    ident::{pascal_case, rust_ident},
    line,
    value::{ValuePlan, decode_expr, encode_value},
    wline,
  },
};

fn ensure_blank_line(out: &mut String) {
  if !out.is_empty() && !out.ends_with("\n\n") {
    out.push('\n');
  }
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
    let field_rust = rust_ident(&to_snake_case(field.name));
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
        field.tag,
        field.name,
        field_desc(field),
        ctx.wire_id(&field.ty, scope),
        field.optional,
      )
    }),
    level,
  );

  let order_li = canonical_order(ctx, &message.field_li, scope);
  render_message_encode(ctx, message, scope, &order_li, level, out);
  render_message_decode(ctx, message, (scope, &order_li), module, level, out);
  render_type_def(
    out,
    &rust_name,
    message.name,
    type_id,
    message.field_li.iter().map(|field| {
      (
        field.tag,
        field.name,
        ctx.fory_type_expr(&field.ty, false, scope),
        field.optional,
      )
    }),
    level,
  );

  if !message.decl_li.is_empty() {
    let child_module = rust_ident(&to_snake_case(message.name));
    module.push(child_module.clone());
    wline!(out, level, "pub mod {child_module} {{");
    let child_feature = Feature::scope(&message.decl_li);
    if child_feature.any() {
      super::preamble::render_import_li(out, &child_feature, level + 1);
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
        value.value,
        value.name,
        String::from("enum value"),
        0,
        false,
      )
    }),
    level,
  );

  wline!(out, level, "impl ForyEncode for {rust_name} {{");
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

  wline!(out, level, "impl<'a> ForyDecode<'a> for {rust_name} {{");
  line(out, level + 1, "fn fory_type_id() -> u32 {");
  line(out, level + 2, "type_id::ENUM");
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

  render_type_def(out, &rust_name, decl.name, type_id, empty(), level);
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
        case.tag,
        case.name,
        field_desc(case),
        ctx.wire_id(&case.ty, scope),
        case.optional,
      )
    }),
    level,
  );

  wline!(out, level, "impl ForyEncode for {rust_name} {{");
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

  wline!(out, level, "impl<'a> ForyDecode<'a> for {rust_name} {{");
  line(out, level + 1, "fn fory_type_id() -> u32 {");
  line(out, level + 2, "type_id::TYPED_UNION");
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

  render_type_def(out, &rust_name, union.name, type_id, empty(), level);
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
  field_iter: impl Iterator<Item = (i64, &'b str, String, u32, bool)>,
  level: usize,
) {
  let kind_text = match head.kind {
    ForyDeclKind::Message => "ForyDeclKind::Message",
    ForyDeclKind::Enum => "ForyDeclKind::Enum",
    ForyDeclKind::Union => "ForyDeclKind::Union",
  };
  wline!(out, level, "impl {} {{", head.rust_name);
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
  wline!(out, level, "impl ForyEncode for {rust_name} {{");
  line(out, level + 1, "fn fory_type_id() -> u32 {");
  line(out, level + 2, "type_id::COMPATIBLE_STRUCT");
  line(out, level + 1, "}");
  out.push('\n');
  line(out, level + 1, "fn needs_type_info() -> bool {");
  line(out, level + 2, "true");
  line(out, level + 1, "}");
  out.push('\n');
  line(
    out,
    level + 1,
    "fn type_def_opt() -> Result<Option<TypeDef>> {",
  );
  line(
    out,
    level + 2,
    "Ok(Option::Some(<Self as ForyTypeDef>::type_def()?))",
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
      let name = rust_ident(&to_snake_case(field.name));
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
  layout: (&[&'a str], &[usize]),
  module: &[String],
  level: usize,
  out: &mut String,
) {
  let (scope, order_li) = layout;
  let rust_name = rust_ident(&pascal_case(message.name));
  let field_li = &message.field_li;
  wline!(out, level, "impl<'a> ForyDecode<'a> for {rust_name} {{");
  line(out, level + 1, "fn fory_type_id() -> u32 {");
  line(out, level + 2, "type_id::COMPATIBLE_STRUCT");
  line(out, level + 1, "}");
  out.push('\n');
  line(out, level + 1, "fn needs_type_info() -> bool {");
  line(out, level + 2, "true");
  line(out, level + 1, "}");
  out.push('\n');
  line(
    out,
    level + 1,
    "fn type_def_opt() -> Result<Option<TypeDef>> {",
  );
  line(
    out,
    level + 2,
    "Ok(Option::Some(<Self as ForyTypeDef>::type_def()?))",
  );
  line(out, level + 1, "}");
  out.push('\n');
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
        rust_ident(&to_snake_case(field.name))
      );
    }
    line(out, level + 2, "})");
  }
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');
}

fn render_type_def<'b>(
  out: &mut String,
  rust_name: &str,
  name: &str,
  type_id: u32,
  field_iter: impl Iterator<Item = (i64, &'b str, String, bool)>,
  level: usize,
) {
  wline!(out, level, "impl ForyTypeDef for {rust_name} {{");
  wline!(out, level + 1, "const TYPE_ID: u32 = {type_id}u32;");
  line(out, level + 1, "fn type_def() -> Result<TypeDef> {");
  line(out, level + 2, "TypeDef::new(");
  wline!(out, level + 3, "{type_id}u32,");
  wline!(out, level + 3, "\"{name}\",");
  let mut iter = field_iter.peekable();
  if iter.peek().is_none() {
    line(out, level + 3, "vec![],");
  } else {
    line(out, level + 3, "vec![");
    for (tag, field_name, ty, nullable) in iter {
      wline!(
        out,
        level + 4,
        "FieldDef {{ tag: {tag}i32, name: String::from(\"{field_name}\"), \
         ty: {ty}, nullable: {nullable} }},"
      );
    }
    line(out, level + 3, "],");
  }
  line(out, level + 2, ")");
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');
}
