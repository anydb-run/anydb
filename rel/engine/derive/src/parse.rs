//! Attribute and field AST parsing for `#[derive(RelTable)]`.

use proc_macro2::Span;
use syn::{
  Attribute, Data, DeriveInput, Error, Expr, Fields, GenericArgument, Ident, Lit, PathArguments,
  Result, Type, meta::ParseNestedMeta, parenthesized, parse::Parse, punctuated::Punctuated,
  spanned::Spanned, token::Comma,
};

/// Mirrors `anydb_spi_type::CharacterWidth::MAX` inside this proc-macro crate.
const MAX_CHARACTER_WIDTH: i32 = 10_485_760;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ScalarKind {
  Bool,
  I8,
  U8,
  I16,
  U16,
  I32,
  U32,
  I64,
  U64,
  I128,
  U128,
  F32,
  F64,
  String,
  BoxStr,
  VecU8,
  BoxBytes,
  VecU64,
  TenantId,
  PrincipalId,
  ResourceId,
  CredentialId,
  JobId,
  EngineId,
  EngineMask,
  DatabaseId,
  TableId,
  SchemaId,
  OrgId,
  NodeId,
  ColId,
}

pub struct FieldSpec {
  pub ident: Ident,
  pub col_id: u32,
  pub col_name: String,
  pub scalar: ScalarKind,
  pub nullable: bool,
  pub sql_type_override: Option<String>,
  pub varchar: Option<i32>,
  pub is_hidden: bool,
}

struct ColAttrState {
  col_id: u32,
  col_name: String,
  sql_type_override: Option<String>,
  varchar: Option<i32>,
  is_pk: bool,
  is_shard: bool,
  is_hidden: bool,
}

pub struct IndexSpec {
  pub id: u64,
  pub name: String,
  pub col_li: Vec<String>,
  pub include_li: Vec<String>,
  pub unique: bool,
  pub null_not_distinct: bool,
  pub kind_tag: u8,
}

pub struct TableSpec {
  pub struct_ident: Ident,
  pub key_ident: Ident,
  pub vis: syn::Visibility,
  pub table_id: u64,
  pub table_name: String,
  pub kind: String,
  pub cdc_mode: String,
  pub write_policy: String,
  pub handle_override: Option<String>,
  pub shard_by_li: Vec<String>,
  pub pk_li: Vec<String>,
  pub field_li: Vec<FieldSpec>,
  pub index_li: Vec<IndexSpec>,
}

struct TableAttrState {
  table_id: Option<u64>,
  table_name: Option<String>,
  kind: String,
  cdc_mode: String,
  write_policy: String,
  handle_override: Option<String>,
  key_ident: Option<Ident>,
  shard_by_li: Vec<String>,
  pk_li: Vec<String>,
}

impl Default for TableAttrState {
  fn default() -> Self {
    Self {
      table_id: None,
      table_name: None,
      kind: String::from("Static"),
      cdc_mode: String::from("Row"),
      write_policy: String::from("ReadOnly"),
      handle_override: None,
      key_ident: None,
      shard_by_li: Vec::new(),
      pk_li: Vec::new(),
    }
  }
}

pub fn parse_table(ast: &DeriveInput) -> Result<TableSpec> {
  let Data::Struct(data_struct) = &ast.data else {
    return Err(Error::new(
      ast.span(),
      "RelTable can only be derived for structs",
    ));
  };
  let Fields::Named(named) = &data_struct.fields else {
    return Err(Error::new(
      ast.span(),
      "RelTable requires a struct with named fields",
    ));
  };

  let mut state = TableAttrState::default();
  let mut index_li: Vec<IndexSpec> = Vec::new();

  for attr in &ast.attrs {
    if attr.path().is_ident("rel_table") {
      parse_rel_table_attr(attr, &mut state)?;
    } else if attr.path().is_ident("rel_index") {
      index_li.push(parse_rel_index_attr(attr)?);
    }
  }

  let table_id = state.table_id.ok_or_else(|| {
    Error::new(
      ast.span(),
      "missing `#[rel_table(id = ...)]` table identifier",
    )
  })?;
  let table_name = state
    .table_name
    .unwrap_or_else(|| to_snake_case(&ast.ident.to_string()));
  let key_ident = state
    .key_ident
    .unwrap_or_else(|| Ident::new(&format!("{}Key", ast.ident), ast.ident.span()));
  let mut shard_by_li = state.shard_by_li;
  let mut pk_li = state.pk_li;

  let mut field_li = Vec::with_capacity(named.named.len());
  for (idx, field) in named.named.iter().enumerate() {
    let Some(ident) = field.ident.clone() else {
      return Err(Error::new(field.span(), "expected named field"));
    };
    let mut col_state = ColAttrState {
      col_id: (idx as u32) + 1,
      col_name: ident.to_string(),
      sql_type_override: None,
      varchar: None,
      is_pk: false,
      is_shard: false,
      is_hidden: false,
    };

    for attr in &field.attrs {
      if attr.path().is_ident("rel_col") {
        parse_rel_col_attr(attr, &mut col_state)?;
      }
    }
    let (scalar, nullable) = classify_field_type(&field.ty)?;
    if col_state.varchar.is_some()
      && (!matches!(scalar, ScalarKind::String | ScalarKind::BoxStr)
        || col_state.sql_type_override.is_some())
    {
      return Err(Error::new(
        field.span(),
        "varchar requires a string field without a type override",
      ));
    }
    if col_state.is_pk && !pk_li.contains(&col_state.col_name) {
      pk_li.push(col_state.col_name.clone());
    }
    if col_state.is_shard && !shard_by_li.contains(&col_state.col_name) {
      shard_by_li.push(col_state.col_name.clone());
    }
    field_li.push(FieldSpec {
      ident,
      col_id: col_state.col_id,
      col_name: col_state.col_name,
      scalar,
      nullable,
      sql_type_override: col_state.sql_type_override,
      varchar: col_state.varchar,
      is_hidden: col_state.is_hidden,
    });
  }

  for pk_name in &pk_li {
    if !field_li
      .iter()
      .any(|f| f.col_name == *pk_name || f.ident == pk_name.as_str())
    {
      return Err(Error::new(
        ast.span(),
        format!("primary key column `{pk_name}` does not exist on struct"),
      ));
    }
  }
  for shard_name in &shard_by_li {
    if !field_li
      .iter()
      .any(|f| f.col_name == *shard_name || f.ident == shard_name.as_str())
    {
      return Err(Error::new(
        ast.span(),
        format!("shard_by column `{shard_name}` does not exist on struct"),
      ));
    }
  }
  for idx in &index_li {
    for cname in &idx.col_li {
      if !field_li
        .iter()
        .any(|f| f.col_name == *cname || f.ident == cname.as_str())
      {
        return Err(Error::new(
          ast.span(),
          format!("index `{}` references unknown column `{cname}`", idx.name),
        ));
      }
    }
  }

  Ok(TableSpec {
    struct_ident: ast.ident.clone(),
    key_ident,
    vis: ast.vis.clone(),
    table_id,
    table_name,
    kind: state.kind,
    cdc_mode: state.cdc_mode,
    write_policy: state.write_policy,
    handle_override: state.handle_override,
    shard_by_li,
    pk_li,
    field_li,
    index_li,
  })
}

fn parse_rel_table_attr(attr: &Attribute, state: &mut TableAttrState) -> Result<()> {
  attr.parse_nested_meta(|meta| {
    if meta.path.is_ident("id") || meta.path.is_ident("table_id") {
      let val = meta.value()?;
      let lit: Lit = val.parse()?;
      state.table_id = Some(lit_to_u64(&lit)?);
      return Ok(());
    }
    if meta.path.is_ident("name") {
      let val = meta.value()?;
      let lit: syn::LitStr = val.parse()?;
      state.table_name = Some(lit.value());
      return Ok(());
    }
    if meta.path.is_ident("kind") {
      let val = meta.value()?;
      let lit: syn::LitStr = val.parse()?;
      state.kind = normalize_kind(&lit.value(), lit.span())?;
      return Ok(());
    }
    if meta.path.is_ident("cdc") || meta.path.is_ident("cdc_mode") {
      let val = meta.value()?;
      let lit: syn::LitStr = val.parse()?;
      state.cdc_mode = normalize_cdc(&lit.value(), lit.span())?;
      return Ok(());
    }
    if meta.path.is_ident("write_policy") {
      let val = meta.value()?;
      let lit: syn::LitStr = val.parse()?;
      state.write_policy = normalize_write_policy(&lit.value(), lit.span())?;
      return Ok(());
    }
    if meta.path.is_ident("handle") {
      let val = meta.value()?;
      let lit: syn::LitStr = val.parse()?;
      state.handle_override = Some(lit.value());
      return Ok(());
    }
    if meta.path.is_ident("key") {
      let val = meta.value()?;
      let ident: Ident = val.parse()?;
      state.key_ident = Some(ident);
      return Ok(());
    }
    if meta.path.is_ident("shard_by") {
      parse_name_list_meta(&meta, &mut state.shard_by_li)?;
      return Ok(());
    }
    if meta.path.is_ident("pk") {
      parse_name_list_meta(&meta, &mut state.pk_li)?;
      return Ok(());
    }
    Err(meta.error("unsupported #[rel_table] attribute key"))
  })
}

fn parse_rel_index_attr(attr: &Attribute) -> Result<IndexSpec> {
  let mut id: Option<u64> = None;
  let mut name: Option<String> = None;
  let mut col_li: Vec<String> = Vec::new();
  let mut include_li: Vec<String> = Vec::new();
  let mut unique = false;
  let mut null_not_distinct = false;
  let mut kind_tag: u8 = 0;

  attr.parse_nested_meta(|meta| {
    if meta.path.is_ident("id") {
      let val = meta.value()?;
      let lit: Lit = val.parse()?;
      id = Some(lit_to_u64(&lit)?);
      return Ok(());
    }
    if meta.path.is_ident("name") {
      let val = meta.value()?;
      let lit: syn::LitStr = val.parse()?;
      name = Some(lit.value());
      return Ok(());
    }
    if meta.path.is_ident("cols") || meta.path.is_ident("col") {
      parse_name_list_meta(&meta, &mut col_li)?;
      return Ok(());
    }
    if meta.path.is_ident("include") {
      parse_name_list_meta(&meta, &mut include_li)?;
      return Ok(());
    }
    if meta.path.is_ident("unique") {
      if meta.input.peek(syn::Token![=]) {
        let val = meta.value()?;
        let lit: syn::LitBool = val.parse()?;
        unique = lit.value();
      } else {
        unique = true;
      }
      return Ok(());
    }
    if meta.path.is_ident("nulls_not_distinct") {
      null_not_distinct = true;
      return Ok(());
    }
    if meta.path.is_ident("kind_tag") {
      let val = meta.value()?;
      let lit: syn::LitInt = val.parse()?;
      kind_tag = lit.base10_parse::<u8>()?;
      return Ok(());
    }
    Err(meta.error("unsupported #[rel_index] attribute key"))
  })?;

  let id = id.ok_or_else(|| Error::new(attr.span(), "missing `id` in #[rel_index]"))?;
  let name = name.ok_or_else(|| Error::new(attr.span(), "missing `name` in #[rel_index]"))?;
  if col_li.is_empty() {
    return Err(Error::new(attr.span(), "missing `cols` in #[rel_index]"));
  }
  if null_not_distinct && !unique {
    return Err(Error::new(
      attr.span(),
      "nulls_not_distinct requires a unique index",
    ));
  }
  Ok(IndexSpec {
    id,
    name,
    col_li,
    include_li,
    unique,
    null_not_distinct,
    kind_tag,
  })
}

fn parse_rel_col_attr(attr: &Attribute, state: &mut ColAttrState) -> Result<()> {
  attr.parse_nested_meta(|meta| {
    if meta.path.is_ident("id") {
      let val = meta.value()?;
      let lit: syn::LitInt = val.parse()?;
      state.col_id = lit.base10_parse::<u32>()?;
      return Ok(());
    }
    if meta.path.is_ident("name") {
      let val = meta.value()?;
      let lit: syn::LitStr = val.parse()?;
      state.col_name = lit.value();
      return Ok(());
    }
    if meta.path.is_ident("varchar") {
      let lit: syn::LitInt = meta.value()?.parse()?;
      let limit = lit.base10_parse::<i32>()?;
      if !(1..=MAX_CHARACTER_WIDTH).contains(&limit) || state.varchar.is_some() {
        return Err(meta.error("expected a single varchar length in 1..=10485760"));
      }
      state.varchar = Some(limit);
      return Ok(());
    }
    if meta.path.is_ident("ty") {
      let val = meta.value()?;
      let lit: syn::LitStr = val.parse()?;
      state.sql_type_override = Some(lit.value());
      return Ok(());
    }
    if meta.path.is_ident("pk") {
      state.is_pk = true;
      return Ok(());
    }
    if meta.path.is_ident("shard") {
      state.is_shard = true;
      return Ok(());
    }
    if meta.path.is_ident("hidden") {
      state.is_hidden = true;
      return Ok(());
    }
    Err(meta.error("unsupported #[rel_col] attribute key"))
  })
}

fn parse_name_list_meta(meta: &ParseNestedMeta<'_>, out: &mut Vec<String>) -> Result<()> {
  if meta.input.peek(syn::Token![=]) {
    let val = meta.value()?;
    let expr: Expr = val.parse()?;
    match expr {
      Expr::Lit(el) => {
        if let Lit::Str(ls) = el.lit {
          let s = ls.value();
          for part in s.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() {
              out.push(trimmed.to_owned());
            }
          }
          return Ok(());
        }
        Err(Error::new(el.span(), "expected string literal"))
      }
      Expr::Array(arr) => {
        for elem in arr.elems {
          push_name_expr(&elem, out)?;
        }
        Ok(())
      }
      other => Err(Error::new(
        other.span(),
        "expected string or array of column names",
      )),
    }
  } else {
    let content;
    parenthesized!(content in meta.input);
    let items: Punctuated<Expr, Comma> = content.parse_terminated(Expr::parse, Comma)?;
    for elem in items {
      push_name_expr(&elem, out)?;
    }
    Ok(())
  }
}

fn push_name_expr(expr: &Expr, out: &mut Vec<String>) -> Result<()> {
  match expr {
    Expr::Lit(el) => {
      if let Lit::Str(ls) = &el.lit {
        let s = ls.value();
        if !s.is_empty() {
          out.push(s);
        }
        Ok(())
      } else {
        Err(Error::new(el.span(), "expected string literal"))
      }
    }
    Expr::Path(ep) => {
      if let Some(ident) = ep.path.get_ident() {
        out.push(ident.to_string());
        Ok(())
      } else {
        Err(Error::new(ep.span(), "expected column identifier"))
      }
    }
    other => Err(Error::new(other.span(), "expected column name")),
  }
}

fn lit_to_u64(lit: &Lit) -> Result<u64> {
  match lit {
    Lit::Int(li) => li.base10_parse::<u64>(),
    other => Err(Error::new(other.span(), "expected integer literal")),
  }
}

fn normalize_kind(raw: &str, span: Span) -> Result<String> {
  match raw.to_ascii_lowercase().as_str() {
    "static" => Ok(String::from("Static")),
    "user" => Ok(String::from("User")),
    "view" => Ok(String::from("View")),
    "matview" | "mat_view" => Ok(String::from("MatView")),
    "temp" => Ok(String::from("Temp")),
    "partition" => Ok(String::from("Partition")),
    _ => Err(Error::new(span, format!("unknown table kind `{raw}`"))),
  }
}

fn normalize_cdc(raw: &str, span: Span) -> Result<String> {
  match raw.to_ascii_lowercase().as_str() {
    "none" => Ok(String::from("None")),
    "row" => Ok(String::from("Row")),
    "gate" => Ok(String::from("Gate")),
    _ => Err(Error::new(span, format!("unknown cdc mode `{raw}`"))),
  }
}

fn normalize_write_policy(raw: &str, span: Span) -> Result<String> {
  match raw.to_ascii_lowercase().as_str() {
    "readonly" | "read_only" => Ok(String::from("ReadOnly")),
    "controlplaneonly" | "control_plane_only" => Ok(String::from("ControlPlaneOnly")),
    _ => Err(Error::new(span, format!("unknown write_policy `{raw}`"))),
  }
}

fn classify_field_type(ty: &Type) -> Result<(ScalarKind, bool)> {
  if let Some(inner) = unwrap_option(ty) {
    let scalar = classify_non_option(inner)?;
    return Ok((scalar, true));
  }
  Ok((classify_non_option(ty)?, false))
}

fn unwrap_option(ty: &Type) -> Option<&Type> {
  let Type::Path(tp) = ty else {
    return None;
  };
  let seg = tp.path.segments.last()?;
  if seg.ident != "Option" {
    return None;
  }
  let PathArguments::AngleBracketed(args) = &seg.arguments else {
    return None;
  };
  let Some(GenericArgument::Type(inner)) = args.args.first() else {
    return None;
  };
  Some(inner)
}

fn classify_non_option(ty: &Type) -> Result<ScalarKind> {
  let Type::Path(tp) = ty else {
    return Err(Error::new(ty.span(), "unsupported field type for RelTable"));
  };
  let Some(seg) = tp.path.segments.last() else {
    return Err(Error::new(ty.span(), "unsupported field type"));
  };
  let name = seg.ident.to_string();
  match name.as_str() {
    "bool" => Ok(ScalarKind::Bool),
    "i8" => Ok(ScalarKind::I8),
    "u8" => Ok(ScalarKind::U8),
    "i16" => Ok(ScalarKind::I16),
    "u16" => Ok(ScalarKind::U16),
    "i32" => Ok(ScalarKind::I32),
    "u32" => Ok(ScalarKind::U32),
    "i64" => Ok(ScalarKind::I64),
    "u64" => Ok(ScalarKind::U64),
    "i128" => Ok(ScalarKind::I128),
    "u128" => Ok(ScalarKind::U128),
    "f32" => Ok(ScalarKind::F32),
    "f64" => Ok(ScalarKind::F64),
    "String" => Ok(ScalarKind::String),
    "TenantId" => Ok(ScalarKind::TenantId),
    "PrincipalId" => Ok(ScalarKind::PrincipalId),
    "ResourceId" => Ok(ScalarKind::ResourceId),
    "CredentialId" => Ok(ScalarKind::CredentialId),
    "JobId" => Ok(ScalarKind::JobId),
    "EngineId" => Ok(ScalarKind::EngineId),
    "EngineMask" => Ok(ScalarKind::EngineMask),
    "DatabaseId" => Ok(ScalarKind::DatabaseId),
    "TableId" => Ok(ScalarKind::TableId),
    "SchemaId" => Ok(ScalarKind::SchemaId),
    "OrgId" => Ok(ScalarKind::OrgId),
    "NodeId" => Ok(ScalarKind::NodeId),
    "ColId" => Ok(ScalarKind::ColId),
    "Box" => {
      let PathArguments::AngleBracketed(args) = &seg.arguments else {
        return Err(Error::new(ty.span(), "expected Box<T>"));
      };
      let Some(GenericArgument::Type(inner)) = args.args.first() else {
        return Err(Error::new(ty.span(), "expected Box<T>"));
      };
      if let Type::Path(itp) = inner
        && itp.path.is_ident("str")
      {
        return Ok(ScalarKind::BoxStr);
      }
      if let Type::Slice(slice) = inner
        && let Type::Path(etp) = &*slice.elem
        && etp.path.is_ident("u8")
      {
        return Ok(ScalarKind::BoxBytes);
      }
      Err(Error::new(ty.span(), "unsupported Box<T> field type"))
    }
    "Vec" => {
      let PathArguments::AngleBracketed(args) = &seg.arguments else {
        return Err(Error::new(ty.span(), "expected Vec<T>"));
      };
      let Some(GenericArgument::Type(inner)) = args.args.first() else {
        return Err(Error::new(ty.span(), "expected Vec<T>"));
      };
      if let Type::Path(itp) = inner {
        if itp.path.is_ident("u8") {
          return Ok(ScalarKind::VecU8);
        }
        if itp.path.is_ident("u64") {
          return Ok(ScalarKind::VecU64);
        }
      }
      Err(Error::new(ty.span(), "unsupported Vec<T> field type"))
    }
    _ => Err(Error::new(
      ty.span(),
      format!("unsupported field type `{name}` for RelTable"),
    )),
  }
}

fn to_snake_case(input: &str) -> String {
  let mut out = String::with_capacity(input.len() + 4);
  for (idx, ch) in input.chars().enumerate() {
    if ch.is_uppercase() {
      if idx > 0 {
        out.push('_');
      }
      for low in ch.to_lowercase() {
        out.push(low);
      }
    } else {
      out.push(ch);
    }
  }
  out
}
