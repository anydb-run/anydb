//! Rust code renderer for the schema AST.
//!
//! Generated models implement `anydb_fory` traits directly. No derive macro,
//! `syn` or `quote` is involved.

use core::fmt::Write;

use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  ast::{Decl, EnumDecl, FdlFile, Field, Message, Scalar, TypeExpr, Union},
  meta::ForyDeclKind,
};

/// Fixed first line of every generated file.
const HEADER: &str = "// DON'T EDIT , GEN BY anydb_fdl";
/// One Rust indentation level.
const INDENT: &str = "  ";

// Wire type ids mirrored from `anydb_fory::type_id`.
const WIRE_BOOL: u32 = 1;
const WIRE_INT8: u32 = 2;
const WIRE_INT16: u32 = 3;
const WIRE_VARINT32: u32 = 5;
const WIRE_VARINT64: u32 = 7;
const WIRE_UINT8: u32 = 9;
const WIRE_UINT16: u32 = 10;
const WIRE_VAR_UINT32: u32 = 12;
const WIRE_VAR_UINT64: u32 = 14;
const WIRE_FLOAT32: u32 = 19;
const WIRE_FLOAT64: u32 = 20;
const WIRE_STRING: u32 = 21;
const WIRE_LIST: u32 = 22;
const WIRE_MAP: u32 = 24;
const WIRE_ENUM: u32 = 25;
const WIRE_STRUCT: u32 = 28;
const WIRE_TIMESTAMP: u32 = 38;
const WIRE_DECIMAL: u32 = 40;
const WIRE_BINARY: u32 = 41;
const WIRE_U128: u32 = 64;
const WIRE_INT128: u32 = 65;

/// Renders one validated schema as a self-contained Rust model.
pub fn render_rust(file: &FdlFile<'_>) -> String {
  let ctx = RenderCtx::new(&file.decl_li);
  let mut body = String::new();
  let feature = Feature::from_decl_li(&file.decl_li);
  render_module(&ctx, &file.decl_li, &[], &[], 0, &mut body);

  let mut out = String::new();
  out.push_str(HEADER);
  out.push_str("\n\n");
  if feature.any() {
    render_imports(&mut out, &feature, 0);
    out.push('\n');
    render_fdl_bytes(&mut out, &feature, 0);
  }
  out.push_str(&body);
  if !out.ends_with('\n') {
    out.push('\n');
  }
  out
}

struct ValuePlan<'a, 'b> {
  value: &'b str,
  ref_: &'b str,
  ty: &'a TypeExpr<'a>,
  reference: bool,
  optional: bool,
}

struct DeclInfo<'a> {
  decl: &'a Decl<'a>,
  module: Vec<String>,
  rust_name: String,
  type_id: u32,
}

struct RenderCtx<'a> {
  info_li: Vec<DeclInfo<'a>>,
  index: HashMap<String, u32>,
}

impl<'a> RenderCtx<'a> {
  fn new(decl_li: &'a [Decl<'a>]) -> Self {
    let mut ctx = Self {
      info_li: Vec::new(),
      index: HashMap::new(),
    };
    ctx.collect(decl_li, &mut Vec::new(), &mut Vec::new());
    ctx.assign_type_id();
    ctx
  }

  fn collect(
    &mut self,
    decl_li: &'a [Decl<'a>],
    scope: &mut Vec<&'a str>,
    module: &mut Vec<String>,
  ) {
    for decl in decl_li {
      let simple = decl.name();
      scope.push(simple);
      let index = self.info_li.len() as u32;
      self.index.insert(scope.join("."), index);
      self.info_li.push(DeclInfo {
        decl,
        module: module.clone(),
        rust_name: rust_ident(&pascal_case(simple)),
        type_id: 0,
      });
      if let Decl::Message(message) = decl {
        module.push(rust_ident(&snake_case(simple)));
        self.collect(&message.decl_li, scope, module);
        module.pop();
      }
      scope.pop();
    }
  }

  fn assign_type_id(&mut self) {
    let mut used: HashSet<u32> = HashSet::new();
    for info in &self.info_li {
      if let Some(id) = info.decl.id()
        && let Ok(id) = u32::try_from(id.value)
      {
        used.insert(id);
      }
    }
    let mut next = u32::MAX;
    for info in &mut self.info_li {
      if let Some(id) = info.decl.id()
        && let Ok(id) = u32::try_from(id.value)
      {
        info.type_id = id;
        continue;
      }
      while used.contains(&next) && next > 0 {
        next -= 1;
      }
      info.type_id = next;
      used.insert(next);
    }
  }

  fn resolve(&self, scope: &[&str], path: &str) -> Option<&DeclInfo<'a>> {
    let seg_li: Vec<&str> = path
      .split('.')
      .map(str::trim)
      .filter(|segment| !segment.is_empty())
      .collect();
    if seg_li.is_empty() {
      return None;
    }
    for depth in (0..=scope.len()).rev() {
      let mut candidate = String::new();
      for segment in &scope[..depth] {
        candidate.push_str(segment);
        candidate.push('.');
      }
      candidate.push_str(&seg_li.join("."));
      if let Some(&index) = self.index.get(&candidate) {
        return self.info_li.get(index as usize);
      }
    }
    None
  }

  fn rust_path(&self, info: &DeclInfo<'a>, module: &[String]) -> String {
    let common = info
      .module
      .iter()
      .zip(module)
      .take_while(|(left, right)| left == right)
      .count();
    let mut out = String::new();
    for _ in common..module.len() {
      out.push_str("super::");
    }
    for segment in &info.module[common..] {
      out.push_str(segment);
      out.push_str("::");
    }
    out.push_str(&info.rust_name);
    out
  }

  fn type_rust(&self, ty: &TypeExpr<'_>, scope: &[&str], module: &[String]) -> String {
    match ty {
      TypeExpr::Scalar(kind) => scalar_rust(*kind).to_string(),
      TypeExpr::Named(path) => self.resolve(scope, path.as_str()).map_or_else(
        || raw_rust_path(path.as_str()),
        |info| self.rust_path(info, module),
      ),
      TypeExpr::List(list) => {
        let elem = self.type_rust(&list.elem, scope, module);
        if list.optional {
          format!("Vec<Option<{elem}>>")
        } else {
          format!("Vec<{elem}>")
        }
      }
      TypeExpr::Map(map) => {
        let key = self.type_rust(&map.key, scope, module);
        let value = self.type_rust(&map.value, scope, module);
        if map.value_optional {
          format!("BTreeMap<{key}, Option<{value}>>")
        } else {
          format!("BTreeMap<{key}, {value}>")
        }
      }
    }
  }

  fn field_rust(&self, field: &Field<'_>, scope: &[&str], module: &[String]) -> String {
    let base = self.type_rust(&field.ty, scope, module);
    let base = if field.reference && !is_collection(&field.ty) {
      format!("Box<{base}>")
    } else {
      base
    };
    if field.optional {
      format!("Option<{base}>")
    } else {
      base
    }
  }

  fn is_message(&self, ty: &TypeExpr<'_>, scope: &[&str]) -> bool {
    if let TypeExpr::Named(path) = ty
      && let Some(info) = self.resolve(scope, path.as_str())
    {
      return matches!(info.decl, Decl::Message(_));
    }
    false
  }

  fn fory_type_expr(&self, ty: &TypeExpr<'_>, optional: bool, scope: &[&str]) -> String {
    let base = match ty {
      TypeExpr::Scalar(kind) => scalar_fory(*kind).to_string(),
      TypeExpr::Named(path) => {
        let kind = self
          .resolve(scope, path.as_str())
          .map_or(ForyDeclKind::Enum, |info| match info.decl {
            Decl::Message(_) => ForyDeclKind::Message,
            Decl::Enum(_) => ForyDeclKind::Enum,
            Decl::Union(_) => ForyDeclKind::Union,
          });
        let type_id = self
          .resolve(scope, path.as_str())
          .map_or(0, |info| info.type_id);
        match kind {
          ForyDeclKind::Message => format!("ForyType::Struct({type_id}u32)"),
          ForyDeclKind::Enum | ForyDeclKind::Union => format!("ForyType::Enum({type_id}u32)"),
        }
      }
      TypeExpr::List(list) => format!(
        "ForyType::List(Box::new({}))",
        self.fory_type_expr(&list.elem, list.optional, scope)
      ),
      TypeExpr::Map(map) => format!(
        "ForyType::Map(Box::new({}), Box::new({}))",
        self.fory_type_expr(&map.key, false, scope),
        self.fory_type_expr(&map.value, map.value_optional, scope)
      ),
    };
    if optional {
      format!("ForyType::Optional(Box::new({base}))")
    } else {
      base
    }
  }

  fn wire_id(&self, ty: &TypeExpr<'_>, scope: &[&str]) -> u32 {
    match ty {
      TypeExpr::Scalar(kind) => scalar_wire(*kind),
      TypeExpr::Named(path) => self
        .resolve(scope, path.as_str())
        .map_or(WIRE_ENUM, |info| {
          if matches!(info.decl, Decl::Message(_)) {
            WIRE_STRUCT
          } else {
            WIRE_ENUM
          }
        }),
      TypeExpr::List(_) => WIRE_LIST,
      TypeExpr::Map(..) => WIRE_MAP,
    }
  }
}

#[derive(Debug, Default)]
struct Feature {
  message: bool,
  message_field: bool,
  enum_decl: bool,
  union: bool,
  bytes: bool,
  map: bool,
  numeric: bool,
  uuid: bool,
  timestamp: bool,
  json: bool,
}

impl Feature {
  fn any(&self) -> bool {
    self.message || self.enum_decl || self.union
  }

  fn from_decl_li(decl_li: &[Decl<'_>]) -> Self {
    let mut feature = Self::default();
    for decl in decl_li {
      match decl {
        Decl::Message(message) => {
          feature.message = true;
          if !message.field_li.is_empty() {
            feature.message_field = true;
          }
          for field in &message.field_li {
            feature.scan_type(&field.ty);
          }
        }
        Decl::Enum(_) => feature.enum_decl = true,
        Decl::Union(union) => {
          feature.union = true;
          for case in &union.case_li {
            feature.scan_type(&case.ty);
          }
        }
      }
    }
    feature
  }

  fn scan_type(&mut self, ty: &TypeExpr<'_>) {
    match ty {
      TypeExpr::Scalar(kind) => match kind {
        Scalar::Bytes | Scalar::Jsonb => self.bytes = true,
        Scalar::Uuid => self.uuid = true,
        Scalar::Timestamp => self.timestamp = true,
        Scalar::Decimal => self.numeric = true,
        Scalar::Json => self.json = true,
        _ => {}
      },
      TypeExpr::Named(_) => {}
      TypeExpr::List(list) => self.scan_type(&list.elem),
      TypeExpr::Map(map) => {
        self.map = true;
        self.scan_type(&map.key);
        self.scan_type(&map.value);
      }
    }
  }
}

fn render_imports(out: &mut String, feature: &Feature, level: usize) {
  if !feature.any() {
    return;
  }
  line(
    out,
    level,
    "use anydb_fdl::{ForyDeclKind, ForyFieldMeta, ForySchemaMeta};",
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

fn render_fdl_bytes(out: &mut String, feature: &Feature, level: usize) {
  if !feature.bytes {
    return;
  }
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

fn render_module<'a>(
  ctx: &RenderCtx<'a>,
  decl_li: &'a [Decl<'a>],
  scope: &[&'a str],
  module: &[String],
  level: usize,
  out: &mut String,
) {
  for decl in decl_li {
    match decl {
      Decl::Message(message) => render_message(ctx, message, scope, module, level, out),
      Decl::Enum(decl) => render_enum(ctx, decl, scope, module, level, out),
      Decl::Union(union) => render_union(ctx, union, scope, module, level, out),
    }
    ensure_blank_line(out);
  }
}

fn render_message<'a>(
  ctx: &RenderCtx<'a>,
  message: &'a Message<'a>,
  scope: &[&'a str],
  module: &[String],
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(message.name));
  let mut decl_scope = scope.to_vec();
  decl_scope.push(message.name);
  let type_id = ctx
    .resolve(&decl_scope, message.name)
    .map_or(0, |info| info.type_id);

  let _ = writeln!(
    out,
    "{}// Generated from the FDL message `{}`.",
    indent(level),
    message.name
  );
  let _ = writeln!(out, "{}pub struct {rust_name} {{", indent(level));
  for field in &message.field_li {
    let field_rust = rust_ident(&snake_case(field.name));
    let ty = ctx.field_rust(field, &decl_scope, module);
    let _ = writeln!(out, "{}pub {field_rust}: {ty},", indent(level + 1));
  }
  let _ = writeln!(out, "{}}}", indent(level));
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
        ctx.wire_id(&field.ty, &decl_scope),
        field.optional,
      )
    }),
    level,
  );

  render_message_encode(ctx, message, &decl_scope, level, out);
  render_message_decode(ctx, message, &decl_scope, module, level, out);
  render_message_type_def(ctx, message, &decl_scope, level, out);

  if !message.decl_li.is_empty() {
    let child_module = rust_ident(&snake_case(message.name));
    let mut module_path = module.to_vec();
    module_path.push(child_module.clone());
    let feature = Feature::from_decl_li(&message.decl_li);
    let _ = writeln!(out, "{}pub mod {child_module} {{", indent(level));
    render_imports(out, &feature, level + 1);
    out.push('\n');
    render_fdl_bytes(out, &feature, level + 1);
    render_module(
      ctx,
      &message.decl_li,
      &decl_scope,
      &module_path,
      level + 1,
      out,
    );
    let _ = writeln!(out, "{}}}", indent(level));
  }
}

fn render_enum<'a>(
  ctx: &RenderCtx<'a>,
  decl: &'a EnumDecl<'a>,
  scope: &[&'a str],
  _module: &[String],
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(decl.name));
  let mut decl_scope = scope.to_vec();
  decl_scope.push(decl.name);
  let type_id = ctx
    .resolve(&decl_scope, decl.name)
    .map_or(0, |info| info.type_id);

  let _ = writeln!(
    out,
    "{}// Generated from the FDL enum `{}`.",
    indent(level),
    decl.name
  );
  line(out, level, "#[repr(i32)]");
  let _ = writeln!(out, "{}pub enum {rust_name} {{", indent(level));
  for value in &decl.value_li {
    let _ = writeln!(
      out,
      "{}{} = {}i32,",
      indent(level + 1),
      rust_ident(&pascal_case(value.name)),
      value.value
    );
  }
  let _ = writeln!(out, "{}}}", indent(level));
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
        value.value as i32 as u32,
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
    let _ = writeln!(
      out,
      "{}Self::{} => {}u32,",
      indent(level + 3),
      rust_ident(&pascal_case(value.name)),
      value.value as i32 as u32
    );
  }
  line(out, level + 2, "};");
  line(out, level + 2, "value.encode(ctx)?;");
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
  line(out, level + 2, "let value = u32::decode(ctx)?;");
  line(out, level + 2, "Ok(match value {");
  for value in &decl.value_li {
    let _ = writeln!(
      out,
      "{}{}u32 => Self::{},",
      indent(level + 3),
      value.value as i32 as u32,
      rust_ident(&pascal_case(value.name))
    );
  }
  let _ = writeln!(
    out,
    "{}_ => return Err(Error::Corrupt(\"unknown {} enum value\")),",
    indent(level + 3),
    decl.name
  );
  line(out, level + 2, "})");
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');

  render_empty_type_def(&rust_name, decl.name, type_id, level, out);
}

fn render_union<'a>(
  ctx: &RenderCtx<'a>,
  union: &'a Union<'a>,
  scope: &[&'a str],
  module: &[String],
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(union.name));
  let mut decl_scope = scope.to_vec();
  decl_scope.push(union.name);
  let type_id = ctx
    .resolve(&decl_scope, union.name)
    .map_or(0, |info| info.type_id);

  let _ = writeln!(
    out,
    "{}// Generated from the FDL union `{}`.",
    indent(level),
    union.name
  );
  let _ = writeln!(out, "{}pub enum {rust_name} {{", indent(level));
  for case in &union.case_li {
    let ty = ctx.field_rust(case, &decl_scope, module);
    let _ = writeln!(
      out,
      "{}{}({ty}),",
      indent(level + 1),
      rust_ident(&pascal_case(case.name))
    );
  }
  let _ = writeln!(out, "{}}}", indent(level));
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
        ctx.wire_id(&case.ty, &decl_scope),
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
    let _ = writeln!(
      out,
      "{}Self::{}(value) => {{",
      indent(level + 3),
      rust_ident(&pascal_case(case.name))
    );
    let _ = writeln!(out, "{}{}u32.encode(ctx)?;", indent(level + 4), case.tag);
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
      &decl_scope,
      ctx,
    );
    let _ = writeln!(out, "{}}}", indent(level + 3));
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
  line(out, level + 2, "let case = u32::decode(ctx)?;");
  line(out, level + 2, "Ok(match case {");
  for case in &union.case_li {
    let expr = decode_expr(
      &case.ty,
      case.reference,
      case.optional,
      &decl_scope,
      module,
      ctx,
    );
    let _ = writeln!(
      out,
      "{}{}u32 => Self::{}({expr}),",
      indent(level + 3),
      case.tag,
      rust_ident(&pascal_case(case.name))
    );
  }
  let _ = writeln!(
    out,
    "{}_ => return Err(Error::Corrupt(\"unknown {} union case\")),",
    indent(level + 3),
    union.name
  );
  line(out, level + 2, "})");
  line(out, level + 1, "}");
  line(out, level, "}");
  out.push('\n');

  render_empty_type_def(&rust_name, union.name, type_id, level, out);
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
  let _ = writeln!(out, "{}type_id: {}u32,", indent(level + 2), head.type_id);
  let _ = writeln!(out, "{}name: \"{}\",", indent(level + 2), head.name);
  let _ = writeln!(out, "{}kind: {kind_text},", indent(level + 2));
  let field_li: Vec<_> = field_iter.collect();
  if field_li.is_empty() {
    line(out, level + 2, "field_li: &[],");
  } else {
    line(out, level + 2, "field_li: &[");
    for (tag, field_name, desc, wire_id, optional) in field_li {
      let _ = writeln!(
        out,
        "{}ForyFieldMeta {{ tag: {tag}u32, name: \"{field_name}\", \
         type_desc: \"{desc}\", wire_id: {wire_id}u32, optional: {optional} }},",
        indent(level + 3)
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
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(message.name));
  let field_li = &message.field_li;
  let order_li = canonical_order(field_li);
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
  line(out, level + 2, "Some(Self::type_def())");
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
    if let Some(field) = field_li.get(index) {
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
  scope: &[&'a str],
  module: &[String],
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(message.name));
  let field_li = &message.field_li;
  let order_li = canonical_order(field_li);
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
  for (slot, index) in order_li.iter().enumerate() {
    if let Some(field) = field_li.get(*index) {
      let expr = decode_expr(
        &field.ty,
        field.reference,
        field.optional,
        scope,
        module,
        ctx,
      );
      let _ = writeln!(out, "{}let value_{slot} = {expr};", indent(level + 2));
    }
  }
  if field_li.is_empty() {
    line(out, level + 2, "Ok(Self {})");
  } else {
    line(out, level + 2, "Ok(Self {");
    for (index, field) in field_li.iter().enumerate() {
      let slot = order_li
        .iter()
        .position(|order| *order == index)
        .unwrap_or_default();
      let _ = writeln!(
        out,
        "{}{}: value_{slot},",
        indent(level + 3),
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
  level: usize,
  out: &mut String,
) {
  let rust_name = rust_ident(&pascal_case(message.name));
  let name = message.name;
  let field_li = &message.field_li;
  let type_id = ctx.resolve(scope, name).map_or(0, |info| info.type_id);
  line(out, level, &format!("impl ForyTypeDef for {rust_name} {{"));
  line(out, level + 1, "fn type_def() -> TypeDef {");
  line(out, level + 2, "TypeDef::new(");
  let _ = writeln!(out, "{}{type_id}u32,", indent(level + 3));
  let _ = writeln!(out, "{}\"{name}\",", indent(level + 3));
  if field_li.is_empty() {
    line(out, level + 3, "vec![],");
  } else {
    line(out, level + 3, "vec![");
    for field in field_li {
      let ty = ctx.fory_type_expr(&field.ty, false, scope);
      let _ = writeln!(
        out,
        "{}FieldDef {{ tag: {}i32, name: String::from(\"{}\"), ty: {ty}, nullable: {} }},",
        indent(level + 4),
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
  line(out, level + 1, "fn type_def() -> TypeDef {");
  line(out, level + 2, "TypeDef::new(");
  let _ = writeln!(out, "{}{type_id}u32,", indent(level + 3));
  let _ = writeln!(out, "{}\"{name}\",", indent(level + 3));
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
        line(out, level + 1, "Some(value) => {");
        line(
          out,
          level + 2,
          "ctx.out().push(type_id::REF_NOT_NULL as u8);",
        );
        line(out, level + 2, "ctx.write_struct(value.as_ref())?;");
        line(out, level + 1, "}");
        line(out, level + 1, "None => {");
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
      line(out, level + 1, "Some(value) => {");
      line(
        out,
        level + 2,
        "ctx.out().push(type_id::REF_NOT_NULL as u8);",
      );
      line(out, level + 2, "value.as_ref().encode(ctx)?;");
      line(out, level + 1, "}");
      line(out, level + 1, "None => {");
      line(out, level + 2, "ctx.out().push(type_id::REF_NULL as u8);");
      line(out, level + 1, "}");
      line(out, level, "}");
    } else {
      line(
        out,
        level,
        &format!("{}.as_ref().encode(ctx)?;", plan.value),
      );
    }
    return;
  }
  line(out, level, &format!("{}.encode(ctx)?;", plan.value));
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
      format!("<Option<{base}>>::decode(ctx)?.map(Box::new)")
    } else {
      format!("Box::new(<{base}>::decode(ctx)?)")
    }
  } else if optional {
    format!("<Option<{base}>>::decode(ctx)?")
  } else {
    format!("<{base}>::decode(ctx)?")
  }
}

/// Field order used by `anydb_fory::TypeDef`: primitives first, then nullable
/// primitives, then every other value; each group follows the wire ordering.
fn canonical_order(field_li: &[Field<'_>]) -> Vec<usize> {
  let mut order_li: Vec<usize> = (0..field_li.len()).collect();
  order_li.sort_by(|left, right| {
    let left_field = &field_li[*left];
    let right_field = &field_li[*right];
    let left_group = group(left_field);
    let right_group = group(right_field);
    left_group.cmp(&right_group).then_with(|| {
      if left_group == 2 {
        left_field.tag.cmp(&right_field.tag)
      } else {
        is_compressed(&left_field.ty)
          .cmp(&is_compressed(&right_field.ty))
          .then_with(|| byte_len(&right_field.ty).cmp(&byte_len(&left_field.ty)))
          .then_with(|| wire_id(&left_field.ty).cmp(&wire_id(&right_field.ty)))
          .then_with(|| left_field.tag.cmp(&right_field.tag))
      }
    })
  });
  order_li
}

fn group(field: &Field<'_>) -> u8 {
  if !is_primitive(&field.ty) {
    2
  } else if field.optional {
    1
  } else {
    0
  }
}

fn is_primitive(ty: &TypeExpr<'_>) -> bool {
  matches!(
    ty,
    TypeExpr::Scalar(
      Scalar::Bool
        | Scalar::I8
        | Scalar::U8
        | Scalar::I16
        | Scalar::U16
        | Scalar::I32
        | Scalar::U32
        | Scalar::I64
        | Scalar::U64
        | Scalar::I128
        | Scalar::U128
        | Scalar::F32
        | Scalar::F64
    )
  )
}

fn is_compressed(ty: &TypeExpr<'_>) -> bool {
  matches!(
    ty,
    TypeExpr::Scalar(Scalar::I32 | Scalar::U32 | Scalar::I64 | Scalar::U64)
  )
}

fn byte_len(ty: &TypeExpr<'_>) -> u8 {
  match ty {
    TypeExpr::Scalar(kind) => match kind {
      Scalar::Bool | Scalar::I8 | Scalar::U8 => 1,
      Scalar::I16 | Scalar::U16 => 2,
      Scalar::I32 | Scalar::U32 | Scalar::F32 => 4,
      Scalar::I64 | Scalar::U64 | Scalar::F64 | Scalar::Timestamp => 8,
      Scalar::I128 | Scalar::U128 | Scalar::Uuid => 16,
      _ => 0,
    },
    TypeExpr::Named(_) | TypeExpr::List(_) | TypeExpr::Map(..) => 0,
  }
}

fn wire_id(ty: &TypeExpr<'_>) -> u32 {
  match ty {
    TypeExpr::Scalar(kind) => scalar_wire(*kind),
    TypeExpr::Named(_) => WIRE_STRUCT,
    TypeExpr::List(_) => WIRE_LIST,
    TypeExpr::Map(..) => WIRE_MAP,
  }
}

fn field_desc(field: &Field<'_>) -> String {
  let mut out = String::new();
  if field.optional {
    out.push_str("optional ");
  }
  if field.reference {
    out.push_str("ref ");
  }
  out.push_str(&type_desc(&field.ty));
  out
}

fn type_desc(ty: &TypeExpr<'_>) -> String {
  match ty {
    TypeExpr::Scalar(kind) => scalar_desc(*kind).to_string(),
    TypeExpr::Named(path) => path.to_string(),
    TypeExpr::List(list) => {
      let mut elem = String::new();
      if list.optional {
        elem.push_str("optional ");
      }
      if list.reference {
        elem.push_str("ref ");
      }
      elem.push_str(&type_desc(&list.elem));
      format!("list<{elem}>")
    }
    TypeExpr::Map(map) => {
      let mut value = String::new();
      if map.value_optional {
        value.push_str("optional ");
      }
      if map.value_reference {
        value.push_str("ref ");
      }
      value.push_str(&type_desc(&map.value));
      format!("map<{}, {value}>", type_desc(&map.key))
    }
  }
}

fn is_collection(ty: &TypeExpr<'_>) -> bool {
  matches!(ty, TypeExpr::List(_) | TypeExpr::Map(..))
}

const fn scalar_rust(kind: Scalar) -> &'static str {
  match kind {
    Scalar::Bool => "bool",
    Scalar::I8 => "i8",
    Scalar::U8 => "u8",
    Scalar::I16 => "i16",
    Scalar::U16 => "u16",
    Scalar::I32 => "i32",
    Scalar::U32 => "u32",
    Scalar::I64 => "i64",
    Scalar::U64 => "u64",
    Scalar::I128 => "i128",
    Scalar::U128 => "u128",
    Scalar::F32 => "f32",
    Scalar::F64 => "f64",
    Scalar::Text => "String",
    Scalar::Bytes => "FdlBytes",
    Scalar::Uuid => "Uuid",
    Scalar::Timestamp => "Timestamp",
    Scalar::Decimal => "PgNumeric",
    Scalar::Json => "Value",
    Scalar::Jsonb => "FdlBytes",
  }
}

const fn scalar_fory(kind: Scalar) -> &'static str {
  match kind {
    Scalar::Bool => "ForyType::Bool",
    Scalar::I8 => "ForyType::I8",
    Scalar::U8 => "ForyType::U8",
    Scalar::I16 => "ForyType::I16",
    Scalar::U16 => "ForyType::U16",
    Scalar::I32 => "ForyType::I32",
    Scalar::U32 => "ForyType::U32",
    Scalar::I64 => "ForyType::I64",
    Scalar::U64 => "ForyType::U64",
    Scalar::I128 => "ForyType::I128",
    Scalar::U128 => "ForyType::U128",
    Scalar::F32 => "ForyType::F32",
    Scalar::F64 => "ForyType::F64",
    Scalar::Text => "ForyType::Text",
    Scalar::Bytes => "ForyType::Bytes",
    Scalar::Uuid => "ForyType::Uuid",
    Scalar::Timestamp => "ForyType::Timestamp",
    Scalar::Decimal => "ForyType::Decimal",
    Scalar::Json => "ForyType::Json",
    Scalar::Jsonb => "ForyType::Jsonb",
  }
}

const fn scalar_wire(kind: Scalar) -> u32 {
  match kind {
    Scalar::Bool => WIRE_BOOL,
    Scalar::I8 => WIRE_INT8,
    Scalar::U8 => WIRE_UINT8,
    Scalar::I16 => WIRE_INT16,
    Scalar::U16 => WIRE_UINT16,
    Scalar::I32 => WIRE_VARINT32,
    Scalar::U32 => WIRE_VAR_UINT32,
    Scalar::I64 => WIRE_VARINT64,
    Scalar::U64 => WIRE_VAR_UINT64,
    Scalar::I128 => WIRE_INT128,
    Scalar::U128 => WIRE_U128,
    Scalar::F32 => WIRE_FLOAT32,
    Scalar::F64 => WIRE_FLOAT64,
    Scalar::Text | Scalar::Json => WIRE_STRING,
    Scalar::Bytes | Scalar::Uuid | Scalar::Jsonb => WIRE_BINARY,
    Scalar::Timestamp => WIRE_TIMESTAMP,
    Scalar::Decimal => WIRE_DECIMAL,
  }
}

const fn scalar_desc(kind: Scalar) -> &'static str {
  match kind {
    Scalar::Bool => "bool",
    Scalar::I8 => "int8",
    Scalar::U8 => "uint8",
    Scalar::I16 => "int16",
    Scalar::U16 => "uint16",
    Scalar::I32 => "int32",
    Scalar::U32 => "uint32",
    Scalar::I64 => "int64",
    Scalar::U64 => "uint64",
    Scalar::I128 => "int128",
    Scalar::U128 => "uint128",
    Scalar::F32 => "float32",
    Scalar::F64 => "float64",
    Scalar::Text => "string",
    Scalar::Bytes => "bytes",
    Scalar::Uuid => "uuid",
    Scalar::Timestamp => "timestamp",
    Scalar::Decimal => "decimal",
    Scalar::Json => "json",
    Scalar::Jsonb => "jsonb",
  }
}

fn raw_rust_path(path: &str) -> String {
  let seg_li: Vec<&str> = path
    .split('.')
    .map(str::trim)
    .filter(|segment| !segment.is_empty())
    .collect();
  let Some((ty, module_li)) = seg_li.split_last() else {
    return String::new();
  };
  let mut out = String::new();
  for segment in module_li {
    out.push_str(&rust_ident(&snake_case(segment)));
    out.push_str("::");
  }
  out.push_str(&rust_ident(&pascal_case(ty)));
  out
}

fn indent(level: usize) -> String {
  INDENT.repeat(level)
}

fn line(out: &mut String, level: usize, text: &str) {
  out.push_str(&indent(level));
  out.push_str(text);
  out.push('\n');
}

fn ensure_blank_line(out: &mut String) {
  if !out.is_empty() && !out.ends_with("\n\n") {
    out.push('\n');
  }
}

fn snake_case(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 4);
  let byte_li = name.as_bytes();
  for (index, ch) in name.char_indices() {
    if ch.is_ascii_uppercase() {
      if index > 0 {
        let prev_upper = byte_li
          .get(index - 1)
          .is_some_and(|value| value.is_ascii_uppercase());
        let next_upper = byte_li
          .get(index + 1)
          .is_none_or(|value| value.is_ascii_uppercase());
        if !prev_upper || !next_upper {
          out.push('_');
        }
      }
      out.push(ch.to_ascii_lowercase());
    } else if ch.is_ascii_alphanumeric() || ch == '_' {
      out.push(ch.to_ascii_lowercase());
    } else {
      out.push('_');
    }
  }
  if out.is_empty() {
    out.push('_');
  }
  out
}

fn pascal_case(name: &str) -> String {
  let snake = snake_case(name);
  let mut out = String::with_capacity(name.len());
  let mut upper = true;
  for ch in snake.chars() {
    if ch == '_' {
      upper = true;
    } else if upper {
      out.push(ch.to_ascii_uppercase());
      upper = false;
    } else {
      out.push(ch);
    }
  }
  if out.is_empty() {
    out.push('_');
  }
  out
}

fn rust_ident(name: &str) -> String {
  const KEYWORD_LI: &[&str] = &[
    "abstract", "as", "async", "await", "become", "box", "break", "const", "continue", "crate",
    "do", "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if", "impl",
    "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override", "priv", "pub", "ref",
    "return", "self", "Self", "static", "struct", "super", "trait", "true", "try", "type",
    "typeof", "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
  ];
  if KEYWORD_LI.contains(&name) {
    format!("{name}_")
  } else {
    name.to_string()
  }
}
