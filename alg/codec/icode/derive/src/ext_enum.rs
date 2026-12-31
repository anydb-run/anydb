//! `#[icode(extensible)]` enum expansion for `Encode` and `Decode`.

use proc_macro2::TokenStream;
use quote::quote;

use crate::{
  decode::{Ctx as DecCtx, Part as DecPart, build as dec_build},
  encode::{Part as EncPart, column as enc_col, tr as enc_tr},
  shared::{Input, Variant, live, pattern, slot_layout, slots},
};

pub(crate) fn part_encode(p: &TokenStream, input: &Input, variant_li: &[Variant]) -> EncPart {
  let ident = &input.ident;
  let normal_li: Vec<_> = variant_li.iter().filter(|v| !v.other).collect();
  let normal_n = normal_li.len();

  let mut col_li = vec![
    (quote!(tag), quote!(#p::VarEnc)),
    (quote!(__any), quote!(bool)),
  ];
  if normal_n > 0 {
    col_li.push((quote!(__seen), quote!([bool; #normal_n])));
  }

  let mut arm_li = Vec::with_capacity(variant_li.len());
  let mut normal_idx = 0usize;
  for v in variant_li {
    let vi = &v.ident;
    let pat = pattern(&quote!(#ident::#vi), &v.field_li, v.style);
    if v.other {
      arm_li.push(quote! {
        #pat => {
          self.__any = true;
          self.tag.push(#p::EXTENSIBLE_OTHER_TAG);
        }
      });
    } else {
      let idx = normal_idx;
      normal_idx += 1;
      let idx_u8 = idx as u8;
      let v_name_li: Vec<_> = live(&v.field_li).map(|f| &f.bind).collect();
      let tr_li: Vec<_> = live(&v.field_li).map(|f| enc_tr(p, f)).collect();
      for f in live(&v.field_li) {
        let b = &f.bind;
        col_li.push((quote!(#b), enc_col(p, f)));
      }
      arm_li.push(quote! {
        #pat => {
          self.__any = true;
          self.tag.push(#idx_u8);
          self.__seen[#idx] = true;
          #(#tr_li::reserve(&mut self.#v_name_li, 1);)*
          #(#tr_li::encode(&mut self.#v_name_li, #v_name_li);)*
        }
      });
    }
  }

  let mut collect_variants = TokenStream::new();
  for (idx, v) in normal_li.iter().enumerate() {
    let v_field_n = slots(&v.field_li).count();
    let v_name_li: Vec<_> = live(&v.field_li).map(|f| &f.bind).collect();
    let tr_li: Vec<_> = live(&v.field_li).map(|f| enc_tr(p, f)).collect();
    collect_variants.extend(quote! {
      if self.__seen[#idx] {
        self.__seen[#idx] = false;
        let __vnode = _out.node(#v_field_n);
        #(#tr_li::collect(&mut self.#v_name_li, _out);)*
        _out.node_end(__vnode);
      }
    });
  }

  EncPart {
    has_prim: quote!(false),
    batch: None,
    slice_map: None,
    prim: TokenStream::new(),
    col_li,
    reserve: quote!(self.tag.reserve(_n);),
    encode: if variant_li.is_empty() {
      quote!(match *_v {})
    } else {
      quote!(match _v { #(#arm_li)* })
    },
    collect: quote! {
      if !self.__any {
        return;
      }
      self.__any = false;
      let __outer = _out.node(#normal_n);
      self.tag.collect(_out);
      #collect_variants
      _out.node_end(__outer);
    },
  }
}

pub(crate) fn part_decode(cx: &DecCtx<'_>, ident: &syn::Ident, variant_li: &[Variant]) -> DecPart {
  let p = &cx.p;
  let de = &cx.de;
  let normal_li: Vec<_> = variant_li.iter().filter(|v| !v.other).collect();
  let other_var = variant_li.iter().find(|v| v.other);
  let normal_n = normal_li.len();
  let allow_unknown = other_var.is_some();

  let mut col_li = vec![(quote!(tag), quote!(#p::VarDec<#de>))];
  if normal_n > 0 {
    col_li.push((quote!(__vfn), quote!([usize; #normal_n])));
    col_li.push((quote!(__vactive), quote!([bool; #normal_n])));
  }

  let mut pop_variants = TokenStream::new();
  let mut validate = TokenStream::new();
  let mut arm_li = Vec::with_capacity(normal_n);

  for (idx, v) in normal_li.iter().enumerate() {
    let vi = &v.ident;
    let (v_field_n, v_required, v_has_default) = slot_layout(&v.field_li);
    let mut pop_fields = TokenStream::new();
    let mut fields_init = Vec::with_capacity(v.field_li.len());
    let mut slot_idx = 0usize;

    for f in &v.field_li {
      let m = &f.member;
      if f.skip || f.reserved {
        let dv = cx.default_expr(f);
        fields_init.push(quote!(#m: #dv));
        if f.reserved {
          slot_idx += 1;
        }
        continue;
      }
      let b = &f.bind;
      let tr = cx.tr(f);
      col_li.push((quote!(#b), cx.col(f)));

      let pop_call = cx.populate(f, quote!(&mut __vsub), quote!(__c));
      if v_has_default && slot_idx >= v_required {
        pop_fields.extend(quote!(if #slot_idx < __vf { #pop_call }));
      } else {
        pop_fields.extend(pop_call);
      }

      validate.extend(quote! {
        if self.__vactive[#idx] && #slot_idx < self.__vfn[#idx] {
          #tr::validate(&self.#b)?;
        }
      });

      let val = if v_has_default && slot_idx >= v_required {
        let dv = cx.default_expr(f);
        quote!(if #slot_idx < self.__vfn[#idx] { #tr::decode(&mut self.#b) } else { #dv })
      } else {
        quote!(#tr::decode(&mut self.#b))
      };
      fields_init.push(quote!(#m: #val));
      slot_idx += 1;
    }

    pop_variants.extend(quote! {
      if #idx < __known {
        let __c = self.tag.count(#idx);
        if __c > 0 {
          let (mut __vsub, __vf) = sub.node(#v_required)?;
          self.__vfn[#idx] = __vf;
          self.__vactive[#idx] = true;
          #pop_fields
          __vsub.finish_node(__vf, #v_field_n)?;
        } else {
          self.__vactive[#idx] = false;
        }
      } else {
        self.__vactive[#idx] = false;
      }
    });

    let idx_u8 = idx as u8;
    arm_li.push(quote!(#idx_u8 => #ident::#vi { #(#fields_init),* },));
  }

  let (populate, body) = match (normal_n, other_var) {
    (0, None) => (
      quote!(#p::never(_n)?;),
      // SAFETY: populate rejects any non-zero count for uninhabited enums.
      quote!(unsafe { ::core::hint::unreachable_unchecked() }),
    ),
    (0, Some(ov)) => {
      let ovi = &ov.ident;
      let ov_build = dec_build(cx, quote!(#ident::#ovi), &ov.field_li);
      (
        quote! {
          if _n == 0 {
            return ::core::result::Result::Ok(());
          }
          let (mut sub, __written) = _inp.node(0)?;
          self.tag.populate_extensible(&mut sub, _n, 0, __written, true, true)?;
          sub.finish_node(__written, 0)?;
        },
        quote! {
          let _ = self.tag.pop_tag();
          #ov_build
        },
      )
    }
    (..) => {
      let fallback = if let Some(ov) = other_var {
        let ovi = &ov.ident;
        let ov_build = dec_build(cx, quote!(#ident::#ovi), &ov.field_li);
        quote!(_ => #ov_build,)
      } else {
        quote! {
          // SAFETY: `populate_extensible` validated every discriminant `< normal_n`.
          _ => unsafe { ::core::hint::unreachable_unchecked() },
        }
      };
      (
        quote! {
          if _n == 0 {
            self.__vactive = [false; #normal_n];
            return ::core::result::Result::Ok(());
          }
          let (mut sub, __written) = _inp.node(0)?;
          self.tag.populate_extensible(&mut sub, _n, #normal_n, __written, #allow_unknown, true)?;
          let __known = __written.min(#normal_n);
          #pop_variants
          sub.finish_node(__written, __known)?;
        },
        quote! {
          match self.tag.pop_tag() {
            #(#arm_li)*
            #fallback
          }
        },
      )
    }
  };

  let self_ty = cx.self_ty;
  DecPart {
    col_li,
    validate,
    populate,
    decode: quote! {
      #[inline(always)]
      fn decode(&mut self) -> #self_ty {
        #body
      }
    },
    has_prim: quote!(false),
    f32_n: quote!(0usize),
    batch_decode: quote!(false),
  }
}
