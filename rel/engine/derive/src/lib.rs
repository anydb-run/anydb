//! Procedural macro crate generating `StaticTable`, `RelKey`, and `RelRow`
//! implementations for R03 static control-plane tables; `RelStaticTable` is
//! supplied by the blanket implementation in `anydb_spi_rel`.

#![forbid(unsafe_code)]

mod codegen;
mod parse;

use proc_macro::TokenStream;

/// Derives `StaticTable`, `RelRow`, and a companion `<Struct>Key` implementing
/// `RelKey`; `RelStaticTable` follows from the blanket implementation in
/// `anydb_spi_rel`. Use `#[rel_col(varchar = 255)]` for bounded strings or
/// `#[rel_col(ty = "Varchar")]` for an unbounded varchar.
#[proc_macro_derive(RelTable, attributes(rel_table, rel_col, rel_index))]
pub fn derive_rel_table(input: TokenStream) -> TokenStream {
  let ast = syn::parse_macro_input!(input as syn::DeriveInput);
  match parse::parse_table(&ast).and_then(|spec| codegen::generate(&spec)) {
    Ok(tokens) => tokens.into(),
    Err(err) => err.to_compile_error().into(),
  }
}
