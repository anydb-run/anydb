//! Per-field key and row codec token helpers for `rel_derive`.

use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};
use syn::{Error, Ident, Result};

use crate::parse::{FieldSpec, ScalarKind};

pub(super) fn key_field_type(scalar: ScalarKind) -> TokenStream {
  match scalar {
    ScalarKind::Bool => quote!(bool),
    ScalarKind::I8 => quote!(i8),
    ScalarKind::U8 => quote!(u8),
    ScalarKind::I16 => quote!(i16),
    ScalarKind::U16 => quote!(u16),
    ScalarKind::I32 => quote!(i32),
    ScalarKind::U32 => quote!(u32),
    ScalarKind::I64 => quote!(i64),
    ScalarKind::U64 => quote!(u64),
    ScalarKind::I128 => quote!(i128),
    ScalarKind::U128 => quote!(u128),
    ScalarKind::F32 => quote!(f32),
    ScalarKind::F64 => quote!(f64),
    ScalarKind::String => quote!(String),
    ScalarKind::BoxStr => quote!(Box<str>),
    ScalarKind::VecU8 => quote!(Vec<u8>),
    ScalarKind::BoxBytes => quote!(Box<[u8]>),
    ScalarKind::VecU64 => quote!(Vec<u64>),
    ScalarKind::TenantId => quote!(anydb_spi_type::TenantId),
    ScalarKind::PrincipalId => quote!(anydb_spi_type::PrincipalId),
    ScalarKind::ResourceId => quote!(anydb_spi_type::ResourceId),
    ScalarKind::CredentialId => quote!(anydb_spi_type::CredentialId),
    ScalarKind::JobId => quote!(anydb_spi_type::JobId),
    ScalarKind::EngineId => quote!(anydb_spi_type::EngineId),
    ScalarKind::EngineMask => quote!(anydb_spi_type::EngineMask),
    ScalarKind::DatabaseId => quote!(anydb_spi_type::DatabaseId),
    ScalarKind::TableId => quote!(anydb_spi_type::TableId),
    ScalarKind::SchemaId => quote!(anydb_spi_type::SchemaId),
    ScalarKind::OrgId => quote!(anydb_spi_type::OrgId),
    ScalarKind::NodeId => quote!(anydb_spi_type::NodeId),
    ScalarKind::ColId => quote!(anydb_spi_type::ColId),
  }
}

pub(super) fn sql_type_name(f: &FieldSpec) -> &str {
  if let Some(ov) = &f.sql_type_override {
    return ov.as_str();
  }
  match f.scalar {
    ScalarKind::Bool => "Bool",
    ScalarKind::I8 => "Int1",
    ScalarKind::U8 => "Uint1",
    ScalarKind::I16 => "Int2",
    ScalarKind::U16 | ScalarKind::EngineId => "Uint2",
    ScalarKind::I32 => "Int4",
    ScalarKind::U32 | ScalarKind::ColId => "Uint4",
    ScalarKind::I64 => "Int8",
    ScalarKind::U64
    | ScalarKind::TenantId
    | ScalarKind::PrincipalId
    | ScalarKind::ResourceId
    | ScalarKind::CredentialId
    | ScalarKind::JobId
    | ScalarKind::EngineMask
    | ScalarKind::DatabaseId
    | ScalarKind::TableId
    | ScalarKind::SchemaId
    | ScalarKind::OrgId
    | ScalarKind::NodeId => "Uint8",
    ScalarKind::I128 => "Int128",
    ScalarKind::U128 => "Uint128",
    ScalarKind::F32 => "Float4",
    ScalarKind::F64 => "Float8",
    ScalarKind::String | ScalarKind::BoxStr => "Text",
    ScalarKind::VecU8 | ScalarKind::BoxBytes => "Bytea",
    ScalarKind::VecU64 => "Uint8Array",
  }
}

pub(super) fn expr_to_u64(expr: TokenStream, scalar: ScalarKind) -> TokenStream {
  match scalar {
    ScalarKind::U64 => expr,
    ScalarKind::EngineMask => quote!(#expr.raw()),
    _ => quote!(#expr.get()),
  }
}

pub(super) fn expr_to_i64(expr: TokenStream, scalar: ScalarKind) -> TokenStream {
  match scalar {
    ScalarKind::I64 => expr,
    ScalarKind::U64 => quote!(#expr as i64),
    ScalarKind::EngineMask => quote!(#expr.raw() as i64),
    _ => quote!(#expr.get() as i64),
  }
}

pub(super) fn expr_from_u64(
  expr: TokenStream,
  scalar: ScalarKind,
  span: Span,
) -> Result<TokenStream> {
  match scalar {
    ScalarKind::U64 => Ok(expr),
    ScalarKind::I64 => Ok(quote!(#expr as i64)),
    ScalarKind::EngineMask => Ok(quote!(anydb_spi_type::EngineMask::from_raw(#expr))),
    ScalarKind::DatabaseId => Ok(quote!(anydb_spi_type::DatabaseId::new(#expr))),
    ScalarKind::TableId => Ok(quote!(anydb_spi_type::TableId::new(#expr))),
    ScalarKind::SchemaId => Ok(quote!(anydb_spi_type::SchemaId::new(#expr))),
    ScalarKind::OrgId => Ok(quote!(anydb_spi_type::OrgId::new(#expr))),
    ScalarKind::NodeId => Ok(quote!(anydb_spi_type::NodeId::new(#expr))),
    ScalarKind::TenantId => Ok(quote! {
      anydb_spi_type::TenantId::new(#expr)
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("zero tenant_id")))?
    }),
    ScalarKind::PrincipalId => Ok(quote! {
      anydb_spi_type::PrincipalId::new(#expr)
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("zero principal_id")))?
    }),
    ScalarKind::ResourceId => Ok(quote! {
      anydb_spi_type::ResourceId::new(#expr)
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("zero resource_id")))?
    }),
    ScalarKind::CredentialId => Ok(quote! {
      anydb_spi_type::CredentialId::new(#expr)
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("zero credential_id")))?
    }),
    ScalarKind::JobId => Ok(quote! {
      anydb_spi_type::JobId::new(#expr)
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("zero job_id")))?
    }),
    _ => Err(Error::new(span, "unsupported 64-bit integer PK type")),
  }
}

pub(super) fn encode_key_field(f: &FieldSpec) -> Result<TokenStream> {
  let ident = &f.ident;
  let ts = match f.scalar {
    ScalarKind::Bool => quote!(buf.push(u8::from(self.#ident));),
    ScalarKind::I8 => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_i8_arr(self.#ident));)
    }
    ScalarKind::U8 => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_u8_arr(self.#ident));)
    }
    ScalarKind::I16 => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_i16_arr(self.#ident));)
    }
    ScalarKind::U16 => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_u16_arr(self.#ident));)
    }
    ScalarKind::EngineId => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_u16_arr(self.#ident.get()));)
    }
    ScalarKind::I32 => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_i32_arr(self.#ident));)
    }
    ScalarKind::U32 => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_u32_arr(self.#ident));)
    }
    ScalarKind::ColId => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_u32_arr(self.#ident.get()));)
    }
    ScalarKind::I64 => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_i64_arr(self.#ident));)
    }
    ScalarKind::U64 => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_u64_arr(self.#ident));)
    }
    ScalarKind::EngineMask => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_u64_arr(self.#ident.raw()));)
    }
    ScalarKind::TenantId
    | ScalarKind::PrincipalId
    | ScalarKind::ResourceId
    | ScalarKind::CredentialId
    | ScalarKind::JobId
    | ScalarKind::DatabaseId
    | ScalarKind::TableId
    | ScalarKind::SchemaId
    | ScalarKind::OrgId
    | ScalarKind::NodeId => {
      quote!(buf.extend_from_slice(&anydb_spi_rel::ordkey::encode_u64_arr(self.#ident.get()));)
    }
    ScalarKind::String | ScalarKind::BoxStr => {
      quote!(anydb_spi_rel::ordkey::encode_bytes(self.#ident.as_bytes(), buf);)
    }
    ScalarKind::VecU8 | ScalarKind::BoxBytes => {
      quote!(anydb_spi_rel::ordkey::encode_bytes(&self.#ident, buf);)
    }
    _ => {
      return Err(Error::new(
        f.ident.span(),
        format!("unsupported key column type for `{}`", f.col_name),
      ));
    }
  };
  Ok(ts)
}

pub(super) fn decode_key_field(f: &FieldSpec) -> Result<TokenStream> {
  let ident = &f.ident;
  let ts = match f.scalar {
    ScalarKind::Bool => quote! {
      let (&b, rest) = cur.split_first()
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("truncated bool key")))?;
      cur = rest;
      let #ident = b != 0;
    },
    ScalarKind::I8 => fixed_ord_decode(ident, 1, quote!(anydb_spi_rel::ordkey::decode_i8_arr)),
    ScalarKind::U8 => fixed_ord_decode(ident, 1, quote!(anydb_spi_rel::ordkey::decode_u8_arr)),
    ScalarKind::I16 => fixed_ord_decode(ident, 2, quote!(anydb_spi_rel::ordkey::decode_i16_arr)),
    ScalarKind::U16 => fixed_ord_decode(ident, 2, quote!(anydb_spi_rel::ordkey::decode_u16_arr)),
    ScalarKind::EngineId => {
      let raw = fixed_ord_decode(
        &format_ident!("_raw_{ident}"),
        2,
        quote!(anydb_spi_rel::ordkey::decode_u16_arr),
      );
      let tmp = format_ident!("_raw_{ident}");
      quote! {
        #raw
        let #ident = anydb_spi_type::EngineId::new(#tmp);
      }
    }
    ScalarKind::I32 => fixed_ord_decode(ident, 4, quote!(anydb_spi_rel::ordkey::decode_i32_arr)),
    ScalarKind::U32 => fixed_ord_decode(ident, 4, quote!(anydb_spi_rel::ordkey::decode_u32_arr)),
    ScalarKind::ColId => {
      let raw = fixed_ord_decode(
        &format_ident!("_raw_{ident}"),
        4,
        quote!(anydb_spi_rel::ordkey::decode_u32_arr),
      );
      let tmp = format_ident!("_raw_{ident}");
      quote! {
        #raw
        let #ident = anydb_spi_type::ColId::new(#tmp);
      }
    }
    ScalarKind::I64 => fixed_ord_decode(ident, 8, quote!(anydb_spi_rel::ordkey::decode_i64_arr)),
    ScalarKind::U64 => fixed_ord_decode(ident, 8, quote!(anydb_spi_rel::ordkey::decode_u64_arr)),
    ScalarKind::EngineMask
    | ScalarKind::TenantId
    | ScalarKind::PrincipalId
    | ScalarKind::ResourceId
    | ScalarKind::CredentialId
    | ScalarKind::JobId
    | ScalarKind::DatabaseId
    | ScalarKind::TableId
    | ScalarKind::SchemaId
    | ScalarKind::OrgId
    | ScalarKind::NodeId => {
      let tmp = format_ident!("_raw_{ident}");
      let raw = fixed_ord_decode(&tmp, 8, quote!(anydb_spi_rel::ordkey::decode_u64_arr));
      let conv = expr_from_u64(quote!(#tmp), f.scalar, f.ident.span())?;
      quote! {
        #raw
        let #ident = #conv;
      }
    }
    ScalarKind::String => quote! {
      let (raw_bytes, consumed) = anydb_spi_rel::ordkey::decode_bytes(cur)
        .map_err(|_| anydb_spi_rel::RelErr::TypeMismatch(Box::from("invalid string key")))?;
      cur = cur.get(consumed..)
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("key cursor overflow")))?;
      let #ident = String::from_utf8(raw_bytes)
        .map_err(|_| anydb_spi_rel::RelErr::TypeMismatch(Box::from("invalid utf8 key")))?;
    },
    ScalarKind::BoxStr => quote! {
      let (raw_bytes, consumed) = anydb_spi_rel::ordkey::decode_bytes(cur)
        .map_err(|_| anydb_spi_rel::RelErr::TypeMismatch(Box::from("invalid string key")))?;
      cur = cur.get(consumed..)
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("key cursor overflow")))?;
      let #ident = String::from_utf8(raw_bytes)
        .map_err(|_| anydb_spi_rel::RelErr::TypeMismatch(Box::from("invalid utf8 key")))?
        .into_boxed_str();
    },
    ScalarKind::VecU8 => quote! {
      let (#ident, consumed) = anydb_spi_rel::ordkey::decode_bytes(cur)
        .map_err(|_| anydb_spi_rel::RelErr::TypeMismatch(Box::from("invalid bytes key")))?;
      cur = cur.get(consumed..)
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("key cursor overflow")))?;
    },
    ScalarKind::BoxBytes => quote! {
      let (raw_bytes, consumed) = anydb_spi_rel::ordkey::decode_bytes(cur)
        .map_err(|_| anydb_spi_rel::RelErr::TypeMismatch(Box::from("invalid bytes key")))?;
      cur = cur.get(consumed..)
        .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("key cursor overflow")))?;
      let #ident = raw_bytes.into_boxed_slice();
    },
    _ => {
      return Err(Error::new(
        f.ident.span(),
        format!("unsupported key column type for `{}`", f.col_name),
      ));
    }
  };
  Ok(ts)
}

fn fixed_ord_decode(ident: &Ident, width: usize, func: TokenStream) -> TokenStream {
  quote! {
    let (head, rest) = cur.split_at_checked(#width)
      .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from("truncated fixed key")))?;
    cur = rest;
    let arr: [u8; #width] = head
      .try_into()
      .map_err(|_| anydb_spi_rel::RelErr::TypeMismatch(Box::from("invalid key width")))?;
    let #ident = #func(arr);
  }
}

pub(super) fn expr_to_datum(
  val_copy: TokenStream,
  val_ref: TokenStream,
  f: &FieldSpec,
) -> TokenStream {
  let cid = f.col_id;
  let col_expr = quote!(anydb_spi_type::ColId::new(#cid));
  let is_oid = f.sql_type_override.as_deref() == Some("Oid");
  let is_ts = f.sql_type_override.as_deref() == Some("Timestamp");
  let is_date = f.sql_type_override.as_deref() == Some("Date");
  match f.scalar {
    ScalarKind::Bool => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Bool(#val_copy))?;),
    ScalarKind::I8 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Int1(#val_copy))?;),
    ScalarKind::U8 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Uint1(#val_copy))?;),
    ScalarKind::I16 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Int2(#val_copy))?;),
    ScalarKind::U16 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Uint2(#val_copy))?;),
    ScalarKind::EngineId => {
      quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Uint2(#val_copy.get()))?; )
    }
    ScalarKind::I32 if is_date => {
      quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Date(#val_copy))?; )
    }
    ScalarKind::I32 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Int4(#val_copy))?;),
    ScalarKind::U32 if is_oid => {
      quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Oid(#val_copy))?; )
    }
    ScalarKind::U32 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Uint4(#val_copy))?;),
    ScalarKind::ColId => {
      quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Uint4(#val_copy.get()))?; )
    }
    ScalarKind::I64 if is_ts => {
      quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Timestamp(#val_copy))?; )
    }
    ScalarKind::I64 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Int8(#val_copy))?;),
    ScalarKind::U64 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Uint8(#val_copy))?;),
    ScalarKind::EngineMask => {
      quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Uint8(#val_copy.raw()))?; )
    }
    ScalarKind::TenantId
    | ScalarKind::PrincipalId
    | ScalarKind::ResourceId
    | ScalarKind::CredentialId
    | ScalarKind::JobId
    | ScalarKind::DatabaseId
    | ScalarKind::TableId
    | ScalarKind::SchemaId
    | ScalarKind::OrgId
    | ScalarKind::NodeId => {
      quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Uint8(#val_copy.get()))?; )
    }
    ScalarKind::I128 => quote! {
      out.push_col(
        #col_expr,
        anydb_spi_type::Datum::Int128(anydb_spi_type::CompactI128::from_i128(#val_copy)),
      )?;
    },
    ScalarKind::U128 => quote! {
      out.push_col(
        #col_expr,
        anydb_spi_type::Datum::Uint128(anydb_spi_type::CompactU128::from_u128(#val_copy)),
      )?;
    },
    ScalarKind::F32 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Float4(#val_copy))?;),
    ScalarKind::F64 => quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Float8(#val_copy))?;),
    ScalarKind::String | ScalarKind::BoxStr => {
      quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Text(#val_ref.as_ref()))?; )
    }
    ScalarKind::VecU8 | ScalarKind::BoxBytes => {
      quote!(out.push_col(#col_expr, anydb_spi_type::Datum::Bytea(#val_ref.as_ref()))?; )
    }
    ScalarKind::VecU64 => quote! {
      let arr_bytes = anydb_spi_rel::encode_u64_array(#val_ref.as_slice());
      out.push_col(
        #col_expr,
        anydb_spi_type::Datum::Array(anydb_spi_rel::array_ref_from_bytes(&arr_bytes)),
      )?;
    },
  }
}

pub(super) fn decode_row_field(f: &FieldSpec) -> Result<TokenStream> {
  let ident = &f.ident;
  let cid = f.col_id;
  let cname = &f.col_name;
  let col_expr = quote!(anydb_spi_type::ColId::new(#cid));
  let extract_non_null = decode_datum_expr(f)?;

  if f.nullable {
    Ok(quote! {
      #ident: match row.get(#col_expr) {
        None | Some(anydb_spi_type::Datum::Null) => None,
        Some(datum) => Some(#extract_non_null),
      },
    })
  } else {
    Ok(quote! {
      #ident: {
        let datum = row
          .get(#col_expr)
          .ok_or_else(|| anydb_spi_rel::RelErr::TypeMismatch(Box::from(concat!("missing column ", #cname))))?;
        #extract_non_null
      },
    })
  }
}

fn decode_datum_expr(f: &FieldSpec) -> Result<TokenStream> {
  let cname = &f.col_name;
  let err_expr = quote!(anydb_spi_rel::RelErr::TypeMismatch(Box::from(
    concat!("type mismatch for column ", #cname)
  )));
  let is_oid = f.sql_type_override.as_deref() == Some("Oid");
  let is_ts = f.sql_type_override.as_deref() == Some("Timestamp");
  let is_date = f.sql_type_override.as_deref() == Some("Date");
  let ts = match f.scalar {
    ScalarKind::Bool => {
      quote!(match datum { anydb_spi_type::Datum::Bool(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::I8 => {
      quote!(match datum { anydb_spi_type::Datum::Int1(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::U8 => {
      quote!(match datum { anydb_spi_type::Datum::Uint1(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::I16 => {
      quote!(match datum { anydb_spi_type::Datum::Int2(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::U16 => {
      quote!(match datum { anydb_spi_type::Datum::Uint2(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::EngineId => {
      quote!(match datum { anydb_spi_type::Datum::Uint2(v) => anydb_spi_type::EngineId::new(v), _ => return Err(#err_expr) })
    }
    ScalarKind::I32 if is_date => {
      quote!(match datum { anydb_spi_type::Datum::Date(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::I32 => {
      quote!(match datum { anydb_spi_type::Datum::Int4(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::U32 if is_oid => {
      quote!(match datum { anydb_spi_type::Datum::Oid(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::U32 => {
      quote!(match datum { anydb_spi_type::Datum::Uint4(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::ColId => {
      quote!(match datum { anydb_spi_type::Datum::Uint4(v) => anydb_spi_type::ColId::new(v), _ => return Err(#err_expr) })
    }
    ScalarKind::I64 if is_ts => {
      quote!(match datum { anydb_spi_type::Datum::Timestamp(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::I64 => {
      quote!(match datum { anydb_spi_type::Datum::Int8(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::U64 => {
      quote!(match datum { anydb_spi_type::Datum::Uint8(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::EngineMask => {
      quote!(match datum { anydb_spi_type::Datum::Uint8(v) => anydb_spi_type::EngineMask::from_raw(v), _ => return Err(#err_expr) })
    }
    ScalarKind::TenantId
    | ScalarKind::PrincipalId
    | ScalarKind::ResourceId
    | ScalarKind::CredentialId
    | ScalarKind::JobId
    | ScalarKind::DatabaseId
    | ScalarKind::TableId
    | ScalarKind::SchemaId
    | ScalarKind::OrgId
    | ScalarKind::NodeId => {
      let conv = expr_from_u64(quote!(v), f.scalar, f.ident.span())?;
      quote!(match datum { anydb_spi_type::Datum::Uint8(v) => #conv, _ => return Err(#err_expr) })
    }
    ScalarKind::I128 => {
      quote!(match datum { anydb_spi_type::Datum::Int128(v) => v.get(), _ => return Err(#err_expr) })
    }
    ScalarKind::U128 => {
      quote!(match datum { anydb_spi_type::Datum::Uint128(v) => v.get(), _ => return Err(#err_expr) })
    }
    ScalarKind::F32 => {
      quote!(match datum { anydb_spi_type::Datum::Float4(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::F64 => {
      quote!(match datum { anydb_spi_type::Datum::Float8(v) => v, _ => return Err(#err_expr) })
    }
    ScalarKind::String => {
      quote!(match datum { anydb_spi_type::Datum::Text(v) => v.to_owned(), _ => return Err(#err_expr) })
    }
    ScalarKind::BoxStr => {
      quote!(match datum { anydb_spi_type::Datum::Text(v) => v.into(), _ => return Err(#err_expr) })
    }
    ScalarKind::VecU8 => {
      quote!(match datum { anydb_spi_type::Datum::Bytea(v) => v.to_vec(), _ => return Err(#err_expr) })
    }
    ScalarKind::BoxBytes => {
      quote!(match datum { anydb_spi_type::Datum::Bytea(v) => v.into(), _ => return Err(#err_expr) })
    }
    ScalarKind::VecU64 => quote! {
      match datum {
        anydb_spi_type::Datum::Array(arr) => anydb_spi_rel::decode_u64_array(arr.as_bytes())?,
        _ => return Err(#err_expr),
      }
    },
  };
  Ok(ts)
}
