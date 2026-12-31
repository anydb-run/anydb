//! Derive macros for `icode`.

mod decode;
mod encode;
mod ext_enum;
mod shared;

use proc_macro::TokenStream;
use syn::{DeriveInput, parse_macro_input};

use crate::shared::Input;

fn expand(input: TokenStream, f: fn(&Input) -> proc_macro2::TokenStream) -> TokenStream {
  let input = parse_macro_input!(input as DeriveInput);
  Input::parse(input)
    .map_or_else(|e| e.to_compile_error(), |i| f(&i))
    .into()
}

/// Derives `icode::Encode`. Field attribute `#[icode(skip)]` omits a field.
#[proc_macro_derive(Encode, attributes(icode))]
pub fn derive_encode(input: TokenStream) -> TokenStream {
  expand(input, encode::derive)
}

/// Derives `icode::Decode`. Field attributes: `#[icode(skip)]` fills
/// `Default::default()`; `#[icode(default)]` marks a field appended in a later
/// schema version, defaulted when decoding older data.
#[proc_macro_derive(Decode, attributes(icode))]
pub fn derive_decode(input: TokenStream) -> TokenStream {
  expand(input, decode::derive)
}
