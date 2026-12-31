//! `#[derive(Encode)]` expansion.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::Lifetime;

use crate::{
  ext_enum,
  shared::{
    Body, Field, Input, Style, Variant, coder_struct, is_unit_enum, live, pattern, repr_u8_prim,
    slots, unit_pattern,
  },
};

/// Fully qualified `Encoder` trait path of a field column.
pub(crate) fn tr(p: &TokenStream, f: &Field) -> TokenStream {
  let ty = &f.ty;
  quote!(<<#ty as #p::Encode>::Enc as #p::Encoder<#ty>>)
}

pub(crate) fn column(p: &TokenStream, f: &Field) -> TokenStream {
  let ty = &f.ty;
  quote!(<#ty as #p::Encode>::Enc)
}

fn emit_single_enc(p: &TokenStream, f: &Field, slice_mode: bool) -> TokenStream {
  let tr_f = tr(p, f);
  let name = &f.bind;
  let m = &f.member;
  if slice_mode {
    quote!(#tr_f::encode_slice_map(&mut self.#name, it.clone(), move |u| &f(u).#m);)
  } else {
    quote!(#tr_f::encode_iter(&mut self.#name, it.clone().map(|v| &v.#m));)
  }
}

/// Emits linear compile-time `HAS_PRIM` fusion over chunks of up to 8 fields.
fn emit_prim_group(p: &TokenStream, group: &[&Field], slice_mode: bool) -> TokenStream {
  if group.is_empty() {
    return TokenStream::new();
  }
  if group.len() == 1 {
    return emit_single_enc(p, group[0], slice_mode);
  }
  let n_li: Vec<_> = group.iter().map(|f| &f.bind).collect();
  let m_li: Vec<_> = group.iter().map(|f| &f.member).collect();
  let tr_li: Vec<_> = group.iter().map(|f| tr(p, f)).collect();
  let single_li: Vec<_> = group
    .iter()
    .map(|f| emit_single_enc(p, f, slice_mode))
    .collect();
  let p_var: Vec<_> = (0..group.len()).map(|i| format_ident!("__p{i}")).collect();
  let d_var: Vec<_> = (0..group.len()).map(|i| format_ident!("__d{i}")).collect();
  let step = quote! {
    // SAFETY: caller reserved capacity in every column and `HAS_PRIM` guarantees plain bitwise copy.
    unsafe {
      #(if #tr_li::HAS_PRIM {
        #d_var = #p::FastVec::write_ref(#d_var, &__v.#m_li);
      })*
    }
  };
  let loop_body = if slice_mode {
    quote!(for __s in it.clone() { for __u in __s { let __v = f(__u); #step } })
  } else {
    quote!(for __v in it.clone() { #step })
  };
  quote! {{
    let __np: usize = 0usize #(+ (#tr_li::HAS_PRIM as usize))*;
    if __np >= 2 {
      #(let mut #p_var = if #tr_li::HAS_PRIM { #tr_li::prim(&mut self.#n_li) } else { ::core::option::Option::None };)*
      #(let mut #d_var = match &mut #p_var {
        ::core::option::Option::Some(p) => p.end_ptr(),
        ::core::option::Option::None => ::core::ptr::null_mut(),
      };)*
      #loop_body
      // SAFETY: pointers stay within each column's reserved capacity.
      unsafe {
        #(if let ::core::option::Option::Some(p) = #p_var {
          p.set_end_ptr(#d_var);
        })*
      }
      #(if !#tr_li::HAS_PRIM {
        #single_li
      })*
    } else {
      #(#single_li)*
    }
  }}
}

fn emit_struct_batch(p: &TokenStream, field_li: &[Field], slice_mode: bool) -> TokenStream {
  live(field_li)
    .collect::<Vec<_>>()
    .chunks(8)
    .map(|chunk| emit_prim_group(p, chunk, slice_mode))
    .collect()
}

/// Expansion pieces: columns `(name, type)` plus method bodies.
pub(crate) struct Part {
  pub(crate) col_li: Vec<(TokenStream, TokenStream)>,
  pub(crate) has_prim: TokenStream,
  pub(crate) reserve: TokenStream,
  pub(crate) encode: TokenStream,
  /// Optional field-by-field batch body (structs and unit enums).
  pub(crate) batch: Option<TokenStream>,
  /// Optional nested-slice projection batch body (structs).
  pub(crate) slice_map: Option<TokenStream>,
  pub(crate) prim: TokenStream,
  pub(crate) collect: TokenStream,
}

fn part_struct(p: &TokenStream, input: &Input, field_li: &[Field], _style: Style) -> Part {
  let ident = &input.ident;
  let (_, ty_g, _) = input.generic.split_for_impl();
  let self_ty = quote!(#ident #ty_g);
  let mut col_li: Vec<_> = live(field_li)
    .map(|f| {
      let b = &f.bind;
      (quote!(#b), column(p, f))
    })
    .collect();
  let name_li: Vec<_> = live(field_li).map(|f| &f.bind).collect();
  let tr_li: Vec<_> = live(field_li).map(|f| tr(p, f)).collect();
  let pat = pattern(&quote!(#ident), field_li, _style);
  let field_n = slots(field_li).count();
  let has_live = !name_li.is_empty();
  col_li.push((quote!(__any), quote!(bool)));
  let batch = has_live.then(|| {
    let body = emit_struct_batch(p, field_li, false);
    quote! {
      if it.clone().next().is_none() {
        return;
      }
      self.__any = true;
      #body
    }
  });
  let slice_map = has_live.then(|| {
    let cross = emit_struct_batch(p, field_li, true);
    quote! {
      if ::core::mem::size_of::<#self_ty>() <= 32 {
        if !it.clone().any(|__s| !__s.is_empty()) {
          return;
        }
        self.__any = true;
        #cross
      } else {
        for __s in it {
          if !__s.is_empty() {
            Self::encode_iter(self, __s.iter().map(f));
          }
        }
      }
    }
  });
  let collect = quote! {
    if !self.__any {
      return;
    }
    self.__any = false;
    let node = _out.node(#field_n);
    #(#tr_li::collect(&mut self.#name_li, _out);)*
    _out.node_end(node);
  };
  Part {
    has_prim: quote!(false),
    batch,
    slice_map,
    prim: TokenStream::new(),
    col_li,
    reserve: quote!(#(#tr_li::reserve(&mut self.#name_li, _n);)*),
    encode: if has_live {
      quote! {
        self.__any = true;
        let #pat = _v;
        #(#tr_li::encode(&mut self.#name_li, #name_li);)*
      }
    } else {
      quote!(self.__any = true;)
    },
    collect,
  }
}

fn part_enum(p: &TokenStream, input: &Input, variant_li: &[Variant], repr_u8_unit: bool) -> Part {
  let ident = &input.ident;
  let (_, ty_g, _) = input.generic.split_for_impl();
  let self_ty = quote!(#ident #ty_g);
  let multi = variant_li.len() > 1;
  let is_unit_enum = is_unit_enum(variant_li);
  let mut col_li = Vec::new();
  if multi {
    col_li.push((quote!(tag), quote!(#p::VarEnc)));
  }
  let mut arm_li = Vec::new();
  let mut unit_arm_li = Vec::new();
  let mut name_li = Vec::new();
  let mut tr_all = Vec::new();
  for (i, v) in variant_li.iter().enumerate() {
    let vi = &v.ident;
    let v_path = quote!(#ident::#vi);
    let pat = pattern(&v_path, &v.field_li, v.style);
    let v_name_li: Vec<_> = live(&v.field_li).map(|f| f.bind.clone()).collect();
    let tr_li: Vec<_> = live(&v.field_li).map(|f| tr(p, f)).collect();
    for f in live(&v.field_li) {
      let b = &f.bind;
      col_li.push((quote!(#b), column(p, f)));
    }
    let idx_u8 = i as u8;
    if is_unit_enum {
      let u_pat = unit_pattern(&v_path, v.style);
      unit_arm_li.push(quote!(#u_pat => #idx_u8,));
    }
    let tag = multi.then(|| {
      quote! {
        self.tag.push(#idx_u8);
        #(#tr_li::reserve(&mut self.#v_name_li, 1);)*
      }
    });
    arm_li.push(quote! {
      #pat => {
        #tag
        #(#tr_li::encode(&mut self.#v_name_li, #v_name_li);)*
      }
    });
    name_li.extend(v_name_li);
    tr_all.extend(tr_li);
  }
  let batch = is_unit_enum.then(|| {
    quote! {
      let mut dst = self.tag.end_ptr();
      for v in it {
        let tag: u8 = match v {
          #(#unit_arm_li)*
        };
        // SAFETY: caller reserved capacity for all items in `self.tag`.
        unsafe {
          dst.write(tag);
          dst = dst.add(1);
        }
      }
      // SAFETY: wrote one discriminant byte per item within reserved capacity.
      unsafe { self.tag.set_end_ptr(dst) };
    }
  });
  let reserve = if multi {
    quote!(self.tag.reserve(_n);)
  } else {
    quote!(#(#tr_all::reserve(&mut self.#name_li, _n);)*)
  };
  let tag_collect = multi.then(|| quote!(self.tag.collect(_out);));
  let has_prim = repr_u8_prim(repr_u8_unit, &self_ty);
  let prim = if repr_u8_unit {
    quote! {
      #[inline(always)]
      fn prim(&mut self) -> ::core::option::Option<&mut #p::FastVec<#self_ty>> {
        if Self::HAS_PRIM {
          // SAFETY: `#[repr(u8)]` unit enum with contiguous `0..` discriminants matching its bytes.
          ::core::option::Option::Some(unsafe { self.tag.vec_as::<#self_ty>() })
        } else {
          ::core::option::Option::None
        }
      }
    }
  } else {
    TokenStream::new()
  };
  Part {
    has_prim,
    batch,
    slice_map: None,
    prim,
    col_li,
    reserve,
    encode: if variant_li.is_empty() {
      quote!(match *_v {})
    } else {
      quote!(match _v { #(#arm_li)* })
    },
    collect: quote! {
      #tag_collect
      #(#tr_all::collect(&mut self.#name_li, _out);)*
    },
  }
}

pub fn derive(input: &Input) -> TokenStream {
  let p = input.private();
  let ident = &input.ident;
  let enc = input.coder_ident("Enc");
  let generic = input.coder_generic(None);
  let (impl_g, ty_g, where_c) = generic.split_for_impl();

  let Part {
    col_li,
    has_prim,
    reserve,
    encode,
    batch,
    slice_map,
    prim,
    collect,
  } = match &input.body {
    Body::Struct(field_li, style) => part_struct(&p, input, field_li, *style),
    Body::Enum {
      variant_li,
      repr_u8_unit,
      extensible,
    } => {
      if *extensible {
        ext_enum::part_encode(&p, input, variant_li)
      } else {
        part_enum(&p, input, variant_li, *repr_u8_unit)
      }
    }
  };
  let borrow = if input.life.as_ref().is_some_and(|l| l.ident == "__v") {
    Lifetime::new("'__batch", ident.span())
  } else {
    Lifetime::new("'__v", ident.span())
  };
  let item = input.coder_ident("Item");
  let batch_fn = batch.map(|b| {
    quote! {
      #[inline(always)]
      fn encode_iter<#borrow>(&mut self, it: impl ::core::iter::Iterator<Item = &#borrow #ident #ty_g> + ::core::clone::Clone)
      where
        #ident #ty_g: #borrow,
      {
        #b
      }
    }
  });
  let slice_map_fn = slice_map.map(|b| {
    quote! {
      #[inline(always)]
      fn encode_slice_map<#borrow, #item: #borrow>(
        &mut self,
        it: impl ::core::iter::Iterator<Item = &#borrow [#item]> + ::core::clone::Clone,
        f: impl ::core::ops::Fn(&#borrow #item) -> &#borrow #ident #ty_g + ::core::marker::Copy,
      ) where
        #ident #ty_g: #borrow,
      {
        #b
      }
    }
  });
  let struct_def = coder_struct(
    &enc,
    &impl_g,
    &ty_g,
    where_c,
    &col_li,
    &quote!(fn() -> #ident #ty_g),
  );

  quote! {
    const _: () = {
      #struct_def

      impl #impl_g #p::Encode for #ident #ty_g #where_c {
        type Enc = #enc #ty_g;
      }

      impl #impl_g #p::Encoder<#ident #ty_g> for #enc #ty_g #where_c {
        const HAS_PRIM: bool = #has_prim;

        #[inline(always)]
        fn reserve(&mut self, _n: usize) {
          #reserve
        }

        #[inline(always)]
        fn encode(&mut self, _v: &#ident #ty_g) {
          #encode
        }

        #batch_fn

        #slice_map_fn

        fn collect(&mut self, _out: &mut #p::Out) {
          #collect
        }

        #prim
      }
    };
  }
}
