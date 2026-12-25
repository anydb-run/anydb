//! Token generation for `StaticTable`, `RelKey`, `RelRow`, and `RelStaticTable`.

mod codec;

use codec::{
  decode_key_field, decode_row_field, encode_key_field, expr_from_u64, expr_to_datum, expr_to_i64,
  expr_to_u64, key_field_type, sql_type_name,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{Ident, Result};

use crate::parse::{FieldSpec, ScalarKind, TableSpec};

pub fn generate(spec: &TableSpec) -> Result<TokenStream> {
  let struct_ident = &spec.struct_ident;
  let key_ident = &spec.key_ident;
  let vis = &spec.vis;
  let table_id = spec.table_id;
  let table_name = &spec.table_name;

  let kind_ident = format_ident!("{}", spec.kind);
  let cdc_ident = format_ident!("{}", spec.cdc_mode);
  let policy_ident = format_ident!("{}", spec.write_policy);

  let shard_fields = resolve_fields(spec, &spec.shard_by_li)?;
  let pk_fields = resolve_fields(spec, &spec.pk_li)?;

  let mut key_fields: Vec<&FieldSpec> = Vec::new();
  for f in &shard_fields {
    if !key_fields.iter().any(|k| k.ident == f.ident) {
      key_fields.push(f);
    }
  }
  for f in &pk_fields {
    if !key_fields.iter().any(|k| k.ident == f.ident) {
      key_fields.push(f);
    }
  }

  let key_struct_tokens = gen_key_struct(vis, key_ident, &key_fields);
  let rel_key_tokens = gen_rel_key(spec, key_ident, &shard_fields, &pk_fields, &key_fields)?;
  let schema_tokens = gen_static_table(
    spec,
    &kind_ident,
    &cdc_ident,
    &policy_ident,
    &shard_fields,
    &pk_fields,
  );
  let rel_row_tokens = gen_rel_row(spec, struct_ident, key_ident, &key_fields, table_id)?;
  let rel_static_tokens = quote! {
    impl anydb_spi_rel::RelStaticTable for #struct_ident {
      fn get<T: anydb_spi_rel::RelTxn>(
        txn: &T,
        key: &Self::Key,
      ) -> impl core::future::Future<Output = anydb_spi_rel::RelResult<Option<Self>>> {
        anydb_spi_rel::static_get::<Self, T>(txn, key)
      }

      fn put<T: anydb_spi_rel::RelTxn>(
        txn: &mut T,
        row: &Self,
      ) -> impl core::future::Future<Output = anydb_spi_rel::RelResult<()>> {
        anydb_spi_rel::static_put::<Self, T>(txn, row)
      }

      fn remove<T: anydb_spi_rel::RelTxn>(
        txn: &mut T,
        key: &Self::Key,
      ) -> impl core::future::Future<Output = anydb_spi_rel::RelResult<()>> {
        anydb_spi_rel::static_remove::<Self, T>(txn, key)
      }
    }
  };

  let static_id_check = if spec.kind == "Static" {
    quote! {
      const _: [(); 1] = [(); (#table_id >= 1 && #table_id <= anydb_spi_type::TableId::STATIC_MAX) as usize];
    }
  } else {
    quote! {}
  };

  let key_struct_doc = format!("Primary and shard key for `{table_name}`.");
  Ok(quote! {
    #[doc = #key_struct_doc]
    #key_struct_tokens
    #rel_key_tokens
    #schema_tokens
    #rel_row_tokens
    #rel_static_tokens
    #static_id_check
  })
}

fn resolve_fields<'a>(spec: &'a TableSpec, name_li: &[String]) -> Result<Vec<&'a FieldSpec>> {
  let mut out = Vec::with_capacity(name_li.len());
  for name in name_li {
    let found = spec
      .field_li
      .iter()
      .find(|f| f.col_name == *name || f.ident == name.as_str())
      .ok_or_else(|| {
        syn::Error::new(
          spec.struct_ident.span(),
          format!(
            "column `{name}` not found on struct `{}`",
            spec.struct_ident
          ),
        )
      })?;
    out.push(found);
  }
  Ok(out)
}

fn gen_key_struct(
  vis: &syn::Visibility,
  key_ident: &Ident,
  key_fields: &[&FieldSpec],
) -> TokenStream {
  let field_defs = key_fields.iter().map(|f| {
    let ident = &f.ident;
    let ty = key_field_type(f.scalar);
    let doc = format!("Key column `{}`.", f.col_name);
    quote! {
      #[doc = #doc]
      pub #ident: #ty
    }
  });
  quote! {
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
    #vis struct #key_ident {
      #(#field_defs,)*
    }
  }
}

fn use_int_pk(spec: &TableSpec, pk_fields: &[&FieldSpec]) -> bool {
  if let Some(ov) = &spec.handle_override {
    return ov.eq_ignore_ascii_case("int");
  }
  if pk_fields.len() != 1 {
    return false;
  }
  matches!(
    pk_fields[0].scalar,
    ScalarKind::I64
      | ScalarKind::U64
      | ScalarKind::TenantId
      | ScalarKind::PrincipalId
      | ScalarKind::ResourceId
      | ScalarKind::CredentialId
      | ScalarKind::JobId
      | ScalarKind::DatabaseId
      | ScalarKind::TableId
      | ScalarKind::SchemaId
      | ScalarKind::OrgId
      | ScalarKind::NodeId
  )
}

fn gen_rel_key(
  spec: &TableSpec,
  key_ident: &Ident,
  shard_fields: &[&FieldSpec],
  pk_fields: &[&FieldSpec],
  key_fields: &[&FieldSpec],
) -> Result<TokenStream> {
  let encode_body = if pk_fields.is_empty() {
    quote! {}
  } else if use_int_pk(spec, pk_fields) {
    let f = pk_fields[0];
    let ident = &f.ident;
    let as_i64 = expr_to_i64(quote!(self.#ident), f.scalar);
    quote! {
      out.push_i64_be(#as_i64);
    }
  } else {
    let stmts = pk_fields
      .iter()
      .map(|f| encode_key_field(f))
      .collect::<Result<Vec<_>>>()?;
    quote! {
      let buf = out.as_mut_vec();
      #(#stmts)*
    }
  };

  let decode_body = if pk_fields.is_empty() {
    quote! {
      if !bytes.is_empty() {
        return Err(anydb_spi_rel::RelErr::TypeMismatch(Box::from("expected empty key")));
      }
      Ok(Self::default())
    }
  } else if use_int_pk(spec, pk_fields) {
    let f = pk_fields[0];
    let ident = &f.ident;
    let from_u64 = expr_from_u64(quote!(raw_val), f.scalar, f.ident.span())?;
    let other_inits = key_fields
      .iter()
      .filter(|kf| kf.ident != f.ident)
      .map(|kf| {
        let kident = &kf.ident;
        quote!(#kident: core::default::Default::default())
      });
    quote! {
      let arr: [u8; 8] = bytes
        .try_into()
        .map_err(|_| anydb_spi_rel::RelErr::TypeMismatch(Box::from("expected 8-byte int handle")))?;
      let raw_val = u64::from_be_bytes(arr) ^ (1u64 << 63);
      Ok(Self {
        #ident: #from_u64,
        #(#other_inits,)*
      })
    }
  } else {
    let decode_stmts = pk_fields
      .iter()
      .map(|f| decode_key_field(f))
      .collect::<Result<Vec<_>>>()?;
    let field_inits = key_fields.iter().map(|kf| {
      let kident = &kf.ident;
      if pk_fields.iter().any(|pf| pf.ident == kf.ident) {
        quote!(#kident)
      } else {
        quote!(#kident: core::default::Default::default())
      }
    });
    quote! {
      let mut cur = bytes;
      #(#decode_stmts)*
      if !cur.is_empty() {
        return Err(anydb_spi_rel::RelErr::TypeMismatch(Box::from("trailing bytes in key")));
      }
      Ok(Self {
        #(#field_inits,)*
      })
    }
  };

  let shard_body = if shard_fields.is_empty() {
    quote! {
      anydb_spi_rel::ShardKey::empty()
    }
  } else if shard_fields.len() == 1 && is_u64_like(shard_fields[0].scalar) {
    let f = shard_fields[0];
    let ident = &f.ident;
    let as_u64 = expr_to_u64(quote!(self.#ident), f.scalar);
    quote! {
      anydb_spi_rel::ShardKey::from_u64(#as_u64)
    }
  } else {
    let stmts = shard_fields
      .iter()
      .map(|f| encode_key_field(f))
      .collect::<Result<Vec<_>>>()?;
    quote! {
      let mut raw = Vec::new();
      let buf = &mut raw;
      #(#stmts)*
      anydb_spi_rel::ShardKey::new(raw)
    }
  };

  Ok(quote! {
    impl anydb_spi_rel::RelKey for #key_ident {
      fn encode(&self, out: &mut anydb_spi_rel::KeyBuilder<'_>) {
        #encode_body
      }

      fn decode(bytes: &[u8]) -> anydb_spi_rel::RelResult<Self> {
        #decode_body
      }

      fn shard_key(&self) -> anydb_spi_rel::ShardKey {
        #shard_body
      }
    }
  })
}

fn gen_static_table(
  spec: &TableSpec,
  kind_ident: &Ident,
  cdc_ident: &Ident,
  policy_ident: &Ident,
  shard_fields: &[&FieldSpec],
  pk_fields: &[&FieldSpec],
) -> TokenStream {
  let struct_ident = &spec.struct_ident;
  let table_id = spec.table_id;
  let table_name = &spec.table_name;

  let shard_cols = shard_fields.iter().map(|f| {
    let cid = f.col_id;
    quote!(anydb_spi_type::ColId::new(#cid))
  });

  let col_defs = spec.field_li.iter().map(|f| {
    let cid = f.col_id;
    let cname = &f.col_name;
    let ty_ident = format_ident!("{}", sql_type_name(f));
    let not_null = !f.nullable;
    quote! {
      anydb_spi_type::ColSchema {
        col_id: anydb_spi_type::ColId::new(#cid),
        name: #cname,
        ty: anydb_spi_type::SqlType::#ty_ident,
        not_null: #not_null,
      }
    }
  });

  let handle_expr = if pk_fields.is_empty() {
    quote!(anydb_spi_rel::StaticHandleLayout::RowId)
  } else if use_int_pk(spec, pk_fields) {
    let cid = pk_fields[0].col_id;
    quote!(anydb_spi_rel::StaticHandleLayout::IntPk(anydb_spi_type::ColId::new(#cid)))
  } else {
    let pk_cols = pk_fields.iter().map(|f| {
      let cid = f.col_id;
      quote!(anydb_spi_type::ColId::new(#cid))
    });
    quote!(anydb_spi_rel::StaticHandleLayout::CommonPk(&[#(#pk_cols,)*]))
  };

  let index_defs = spec.index_li.iter().map(|idx| {
    let iid = idx.id;
    let iname = &idx.name;
    let unique = idx.unique;
    let kind_tag = idx.kind_tag;
    let key_cols = idx.col_li.iter().filter_map(|name| {
      spec
        .field_li
        .iter()
        .find(|f| f.col_name == *name || f.ident == name.as_str())
        .map(|f| {
          let cid = f.col_id;
          quote!(anydb_spi_type::ColId::new(#cid))
        })
    });
    let inc_cols = idx.include_li.iter().filter_map(|name| {
      spec
        .field_li
        .iter()
        .find(|f| f.col_name == *name || f.ident == name.as_str())
        .map(|f| {
          let cid = f.col_id;
          quote!(anydb_spi_type::ColId::new(#cid))
        })
    });
    quote! {
      anydb_spi_rel::IndexSchema {
        index_id: anydb_spi_type::IndexId::new(#iid),
        name: #iname,
        key_col_li: &[#(#key_cols,)*],
        include_col_li: &[#(#inc_cols,)*],
        unique: #unique,
        kind_tag: #kind_tag,
      }
    }
  });

  let hidden_cols = spec.field_li.iter().filter(|f| f.is_hidden).map(|f| {
    let cid = f.col_id;
    quote!(anydb_spi_type::ColId::new(#cid))
  });

  quote! {
    impl anydb_spi_rel::StaticTable for #struct_ident {
      const SCHEMA: anydb_spi_rel::TableSchema = anydb_spi_rel::TableSchema {
        table_id: anydb_spi_type::TableId::new(#table_id),
        name: #table_name,
        kind: anydb_spi_rel::TableKind::#kind_ident,
        shard_by: &[#(#shard_cols,)*],
        col_li: &[#(#col_defs,)*],
        handle: #handle_expr,
        index_li: &[#(#index_defs,)*],
        cdc_mode: anydb_spi_rel::CdcMode::#cdc_ident,
        write_policy: anydb_spi_rel::WritePolicy::#policy_ident,
        hidden_col_li: &[#(#hidden_cols,)*],
      };
    }
  }
}

fn gen_rel_row(
  spec: &TableSpec,
  struct_ident: &Ident,
  key_ident: &Ident,
  key_fields: &[&FieldSpec],
  table_id: u64,
) -> Result<TokenStream> {
  let key_inits = key_fields.iter().map(|f| {
    let ident = &f.ident;
    if is_copy_scalar(f.scalar) {
      quote!(#ident: self.#ident)
    } else {
      quote!(#ident: self.#ident.clone())
    }
  });

  let col_count = spec.field_li.len() as u32;
  let encode_cols = spec.field_li.iter().map(|f| {
    let ident = &f.ident;
    let cid = f.col_id;
    if f.nullable {
      let datum_expr = expr_to_datum(quote!(*val), quote!(val), f);
      quote! {
        match &self.#ident {
          Some(val) => {
            #datum_expr
          }
          None => out.push_col(anydb_spi_type::ColId::new(#cid), anydb_spi_type::Datum::Null)?,
        }
      }
    } else {
      expr_to_datum(quote!(self.#ident), quote!(&self.#ident), f)
    }
  });

  let decode_cols = spec
    .field_li
    .iter()
    .map(decode_row_field)
    .collect::<Result<Vec<_>>>()?;

  Ok(quote! {
    impl anydb_spi_rel::RelRow for #struct_ident {
      const TABLE: anydb_spi_type::TableId = anydb_spi_type::TableId::new(#table_id);

      type Key = #key_ident;

      fn key(&self) -> Self::Key {
        #key_ident {
          #(#key_inits,)*
        }
      }

      fn encode(&self, out: &mut anydb_spi_rel::RowBuilder<'_>) -> anydb_spi_rel::RelResult<()> {
        let mark = out.len();
        out.start_row(#col_count);
        let res = (|| -> anydb_spi_rel::RelResult<()> {
          #(#encode_cols)*
          Ok(())
        })();
        if res.is_err() {
          out.truncate(mark);
        }
        res
      }

      fn decode(row: &anydb_spi_type::DecodedRow<'_>) -> anydb_spi_rel::RelResult<Self> {
        Ok(Self {
          #(#decode_cols)*
        })
      }
    }
  })
}

fn is_copy_scalar(scalar: ScalarKind) -> bool {
  !matches!(
    scalar,
    ScalarKind::String
      | ScalarKind::BoxStr
      | ScalarKind::VecU8
      | ScalarKind::BoxBytes
      | ScalarKind::VecU64
  )
}

fn is_u64_like(scalar: ScalarKind) -> bool {
  matches!(
    scalar,
    ScalarKind::U64
      | ScalarKind::TenantId
      | ScalarKind::PrincipalId
      | ScalarKind::ResourceId
      | ScalarKind::CredentialId
      | ScalarKind::JobId
      | ScalarKind::DatabaseId
      | ScalarKind::TableId
      | ScalarKind::SchemaId
      | ScalarKind::OrgId
      | ScalarKind::NodeId
      | ScalarKind::EngineMask
  )
}
