//! `#[derive(Decode)]` expansion.

use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};
use syn::{Lifetime, Member};

use crate::{
  ext_enum,
  shared::{
    Body, DefaultMode, Field, Input, Variant, coder_struct, is_unit_enum, live, repr_u8_prim,
    slot_layout,
  },
};

pub(crate) struct Ctx<'a> {
  pub(crate) p: TokenStream,
  pub(crate) de: Lifetime,
  pub(crate) self_ty: &'a TokenStream,
  pub(crate) init_trait: TokenStream,
}

impl Ctx<'_> {
  pub(crate) fn col(&self, f: &Field) -> TokenStream {
    let (p, de, ty) = (&self.p, &self.de, &f.ty);
    quote!(<#ty as #p::Decode<#de>>::Dec)
  }

  /// Fully qualified `Decoder` trait for a field.
  pub(crate) fn tr(&self, f: &Field) -> TokenStream {
    let (p, de, ty) = (&self.p, &self.de, &f.ty);
    let c = self.col(f);
    quote!(<#c as #p::Decoder<#de, #ty>>)
  }

  pub(crate) fn populate(&self, f: &Field, inp: TokenStream, n: TokenStream) -> TokenStream {
    let (b, tr) = (&f.bind, self.tr(f));
    quote!(#tr::populate(&mut self.#b, #inp, #n)?;)
  }

  fn init_name(f: &Field) -> syn::Ident {
    format_ident!("__init_{}", f.bind)
  }

  pub(crate) fn default_expr(&self, f: &Field) -> TokenStream {
    match &f.default {
      DefaultMode::Expr(_) => {
        let name = Self::init_name(f);
        let (ty, init) = (self.self_ty, &self.init_trait);
        quote!(<#ty as #init>::#name())
      }
      DefaultMode::None | DefaultMode::Std => quote!(::core::default::Default::default()),
    }
  }

  /// Value expression for a field.
  pub(crate) fn value(&self, f: &Field) -> TokenStream {
    if f.skip || f.reserved {
      self.default_expr(f)
    } else {
      let (b, tr) = (&f.bind, self.tr(f));
      quote!(#tr::decode(&mut self.#b))
    }
  }
}

/// `Path { member: value, .. }` (braces also work for tuple and unit shapes).
pub(crate) fn build(cx: &Ctx<'_>, path: TokenStream, field_li: &[Field]) -> TokenStream {
  let li = field_li.iter().map(|f| {
    let m = &f.member;
    let v = cx.value(f);
    quote!(#m: #v)
  });
  quote!(#path { #(#li),* })
}

pub(crate) struct Part {
  pub(crate) col_li: Vec<(TokenStream, TokenStream)>,
  pub(crate) validate: TokenStream,
  pub(crate) populate: TokenStream,
  pub(crate) decode: TokenStream,
  pub(crate) has_prim: TokenStream,
  pub(crate) f32_n: TokenStream,
  pub(crate) batch_decode: TokenStream,
}

fn emit_single_dec(cx: &Ctx<'_>, f: &Field) -> TokenStream {
  let m: &Member = &f.member;
  let (b, tr) = (&f.bind, cx.tr(f));
  quote!(#tr::decode_to(&mut self.#b, &raw mut (*out).#m, stride, n);)
}

/// Emits linear compile-time `HAS_PRIM` strided cursor fusion for up to 8 live fields.
fn emit_prim_dec_group(cx: &Ctx<'_>, group: &[&Field]) -> TokenStream {
  if group.is_empty() {
    return TokenStream::new();
  }
  if group.len() == 1 {
    let tr0 = cx.tr(group[0]);
    let s0 = emit_single_dec(cx, group[0]);
    return quote!(if #tr0::HAS_PRIM { #s0 });
  }
  let p = &cx.p;
  let n_li: Vec<_> = group.iter().map(|f| &f.bind).collect();
  let m_li: Vec<_> = group.iter().map(|f| &f.member).collect();
  let tr_li: Vec<_> = group.iter().map(|f| cx.tr(f)).collect();
  let single_li: Vec<_> = group.iter().map(|f| emit_single_dec(cx, f)).collect();
  let c_var: Vec<_> = (0..group.len()).map(|i| format_ident!("__c{i}")).collect();
  let s_var: Vec<_> = (0..group.len()).map(|i| format_ident!("__s{i}")).collect();
  quote! {{
    let __np: usize = 0usize #(+ (#tr_li::HAS_PRIM as usize))*;
    if __np >= 2 {
      #(let mut #c_var = if #tr_li::HAS_PRIM { #tr_li::prim(&mut self.#n_li) } else { ::core::option::Option::None };)*
      #(let mut #s_var = match &#c_var {
        ::core::option::Option::Some(c) => c.ptr(),
        ::core::option::Option::None => ::core::ptr::null(),
      };)*
      for __i in 0..n {
        // SAFETY: caller guarantees `n` writable slots at `stride`; `HAS_PRIM` holds `n` valid items.
        unsafe {
          let __dst = out.byte_add(__i * stride);
          #(if #tr_li::HAS_PRIM {
            #s_var = #p::ColView::read_to(#s_var, &raw mut (*__dst).#m_li);
          })*
        }
      }
      // SAFETY: advanced each cursor by `n`.
      unsafe {
        #(if let ::core::option::Option::Some(c) = #c_var {
          c.set_ptr(#s_var);
        })*
      }
    } else if __np == 1 {
      #(if #tr_li::HAS_PRIM {
        #single_li
      })*
    }
  }}
}

fn emit_try_f32(cx: &Ctx<'_>, group: &[&Field]) -> TokenStream {
  let p = &cx.p;
  let self_ty = cx.self_ty;
  let n_li: Vec<_> = group.iter().map(|f| &f.bind).collect();
  let m_li: Vec<_> = group.iter().map(|f| &f.member).collect();
  let tr_li: Vec<_> = group.iter().map(|f| cx.tr(f)).collect();
  let d_var: Vec<_> = (0..group.len()).map(|i| format_ident!("__f{i}")).collect();
  quote! {{
    if #(#tr_li::HAS_F32 &&)* true {
      if let (#(::core::option::Option::Some(#d_var)),*) = (#(#tr_li::as_f32(&mut self.#n_li)),*) {
        // SAFETY: caller guarantees `n` writable slots at `stride`; field offsets match `#self_ty`.
        unsafe {
          #p::FloatDec::decode_group(
            [#(#d_var),*],
            out.cast::<u8>(),
            [#(::core::mem::offset_of!(#self_ty, #m_li)),*],
            stride,
            n,
          );
        }
        true
      } else {
        false
      }
    } else {
      false
    }
  }}
}

/// Emits linear non-`HAS_PRIM` decoding with compile-time `f32` group fusion (zero AST duplication).
fn emit_non_prim_chunk_dec(cx: &Ctx<'_>, c: &[&Field]) -> TokenStream {
  let m = c.len();
  if m == 0 {
    return TokenStream::new();
  }
  let tr_li: Vec<_> = c.iter().map(|f| cx.tr(f)).collect();
  let s_li: Vec<_> = c.iter().map(|f| emit_single_dec(cx, f)).collect();
  if m == 1 {
    let (t0, s0) = (&tr_li[0], &s_li[0]);
    return quote!(if !#t0::HAS_PRIM { #s0 });
  }
  let mut try_li = TokenStream::new();
  for len in (2..=m).rev() {
    for start in 0..=m - len {
      let idx_li = start..start + len;
      let guard = idx_li.clone().map(|i| quote!(!__d[#i]));
      let try_f32 = emit_try_f32(cx, &c[start..start + len]);
      let set = idx_li.map(|i| quote!(__d[#i] = true;));
      try_li.extend(quote! {
        if #(#guard &&)* #try_f32 {
          #(#set)*
        }
      });
    }
  }
  let idx_li = 0..m;
  quote! {{
    let mut __d = [false; #m];
    #try_li
    #(if !#tr_li::HAS_PRIM && !__d[#idx_li] { #s_li })*
  }}
}

fn emit_fill_default(m: &Member, v: &TokenStream) -> TokenStream {
  quote! {
    for __i in 0..n {
      (&raw mut (*out.byte_add(__i * stride)).#m).write(#v);
    }
  }
}

fn emit_struct_batch_dec(cx: &Ctx<'_>, field_li: &[Field]) -> TokenStream {
  let live_all: Vec<&Field> = live(field_li).collect();
  let mut out = TokenStream::new();
  for chunk in live_all.chunks(8) {
    out.extend(emit_prim_dec_group(cx, chunk));
  }
  let mut run: Vec<&Field> = Vec::new();
  let flush = |out: &mut TokenStream, run: &mut Vec<&Field>| {
    for chunk in run.chunks(4) {
      out.extend(emit_non_prim_chunk_dec(cx, chunk));
    }
    run.clear();
  };
  for f in field_li {
    if f.skip || f.reserved {
      flush(&mut out, &mut run);
      let m: &Member = &f.member;
      let skip_v = cx.default_expr(f);
      out.extend(emit_fill_default(m, &skip_v));
    } else {
      run.push(f);
    }
  }
  flush(&mut out, &mut run);
  out
}

fn part_struct(cx: &Ctx<'_>, self_ty: &TokenStream, field_li: &[Field]) -> Part {
  let p = &cx.p;
  let de = &cx.de;
  let live_li: Vec<_> = live(field_li).collect();
  let (field_n, required, has_default) = slot_layout(field_li);
  let mut col_li =
    Vec::with_capacity(live_li.len() + usize::from(has_default || !live_li.is_empty()));
  let mut pop = TokenStream::new();
  let mut validate = TokenStream::new();
  let mut write = TokenStream::new();
  let mut partial_batch = TokenStream::new();
  let mut index = 0usize;
  for f in field_li {
    let m = &f.member;
    let slot = quote!((&raw mut (*out_p).#m));
    if f.skip || f.reserved {
      let v = cx.default_expr(f);
      write.extend(quote!(#slot.write(#v);));
      if has_default {
        partial_batch.extend(emit_fill_default(m, &v));
      }
      if f.reserved {
        index += 1;
      }
      continue;
    }
    let (b, ty, tr) = (&f.bind, &f.ty, cx.tr(f));
    col_li.push((quote!(#b), cx.col(f)));
    let populate = cx.populate(f, quote!(&mut sub), quote!(_n));
    let check = quote!(#tr::validate(&self.#b)?;);
    let read =
      quote!(#tr::decode_in(&mut self.#b, &mut *#slot.cast::<::core::mem::MaybeUninit<#ty>>()););
    let read_batch = quote!(#tr::decode_to(&mut self.#b, &raw mut (*out).#m, stride, n););
    if has_default {
      validate.extend(quote!(if #index < self.__field_n { #check }));
      if index < required {
        pop.extend(populate);
        write.extend(read);
        partial_batch.extend(read_batch);
      } else {
        let v = cx.default_expr(f);
        pop.extend(quote!(if #index < field_n { #populate }));
        write.extend(quote!(if #index < self.__field_n { #read } else { #slot.write(#v); }));
        let fill_v = emit_fill_default(m, &v);
        partial_batch.extend(quote! {
          if #index < self.__field_n {
            #read_batch
          } else {
            #fill_v
          }
        });
      }
    } else {
      pop.extend(populate);
      validate.extend(check);
      write.extend(read);
    }
    index += 1;
  }
  let (empty_guard, remember) = if has_default {
    col_li.push((quote!(__field_n), quote!(usize)));
    (
      quote! {
        if _n == 0 {
          self.__field_n = 0;
          return ::core::result::Result::Ok(());
        }
      },
      quote!(self.__field_n = field_n;),
    )
  } else if !live_li.is_empty() {
    col_li.push((quote!(__live), quote!(bool)));
    validate = quote!(if self.__live { #validate });
    (
      quote! {
        if _n == 0 {
          self.__live = false;
          return ::core::result::Result::Ok(());
        }
        self.__live = true;
      },
      TokenStream::new(),
    )
  } else {
    (
      quote! {
        if _n == 0 {
          return ::core::result::Result::Ok(());
        }
      },
      TokenStream::new(),
    )
  };
  // Only populated columns may take part in fused reads.
  let partial = has_default.then(|| {
    quote! {
      if self.__field_n < #field_n {
        // SAFETY: caller supplies `n` writable slots at `stride`; populated columns have `n` items.
        unsafe {
          #partial_batch
        }
        return;
      }
    }
  });
  let batch = emit_struct_batch_dec(cx, field_li);
  let batch_flag_li = live(field_li).map(|f| {
    let tr = cx.tr(f);
    quote!(#tr::BATCH_DECODE)
  });
  let has_skip = field_li.iter().any(|f| f.skip || f.reserved);
  let live_bind: Vec<_> = live_li.iter().map(|f| &f.bind).collect();
  let live_mem: Vec<_> = live_li.iter().map(|f| &f.member).collect();
  let live_tr: Vec<_> = live_li.iter().map(|f| cx.tr(f)).collect();
  let (f32_n, f32_flat, collect_f32_fn) = if !has_skip && !has_default && !live_li.is_empty() {
    (
      quote! {{
        let s = 0usize #(+ #live_tr::F32_N)*;
        if true #(&& #live_tr::F32_N > 0)* && s <= 16 { s } else { 0 }
      }},
      quote! {
        if Self::F32_N >= 2 {
          let mut __dec = [::core::ptr::null_mut(); 16];
          let mut __off = [0usize; 16];
          let mut __idx = 0usize;
          // SAFETY: leaf decoders belong to distinct fields; caller upholds writable `out` slots.
          unsafe {
            <Self as #p::Decoder<#de, #self_ty>>::collect_f32(
              self,
              0,
              &mut __dec,
              &mut __off,
              &mut __idx,
            );
            #p::FloatDec::decode_flat(
              &__dec[..Self::F32_N],
              &__off[..Self::F32_N],
              out.cast::<u8>(),
              stride,
              n,
            );
          }
          return;
        }
      },
      quote! {
        #[inline(always)]
        unsafe fn collect_f32(
          &mut self,
          base_off: usize,
          dec_li: &mut [*mut #p::FloatDec<#de, f32>],
          off_li: &mut [usize],
          idx: &mut usize,
        ) {
          if Self::F32_N > 0 {
            // SAFETY: field pointers of `self` are distinct; offsets lie inside `#self_ty`.
            unsafe {
              #(#live_tr::collect_f32(
                &mut self.#live_bind,
                base_off + ::core::mem::offset_of!(#self_ty, #live_mem),
                dec_li,
                off_li,
                idx,
              );)*
            }
          }
        }
      },
    )
  } else {
    (quote!(0usize), TokenStream::new(), TokenStream::new())
  };
  let decode_in_body = if write.is_empty() {
    quote!(let _ = out;)
  } else {
    quote! {
      let out_p = out.as_mut_ptr();
      // SAFETY: every field slot lies inside `out` and is written exactly once.
      unsafe {
        #write
      }
    }
  };
  let batch_decode = if live_li.len() >= 2 {
    quote!(true)
  } else {
    quote!(false #(|| #batch_flag_li)*)
  };
  let populate = quote! {
    #empty_guard
    let (mut sub, field_n) = _inp.node(#required)?;
    #remember
    #pop
    sub.finish_node(field_n, #field_n)?;
  };
  Part {
    col_li,
    validate,
    populate,
    decode: quote! {
      #[inline(always)]
      unsafe fn decode_to(&mut self, out: *mut #self_ty, stride: usize, n: usize) {
        let _ = (out, stride);
        if n == 0 {
          return;
        }
        #partial
        #f32_flat
        // SAFETY: field places of each slot, forwarded with the caller's stride.
        unsafe {
          #batch
        }
      }

      #[inline(always)]
      fn decode_in(&mut self, out: &mut ::core::mem::MaybeUninit<#self_ty>) {
        #decode_in_body
      }

      #collect_f32_fn
    },
    has_prim: quote!(false),
    f32_n,
    batch_decode,
  }
}

fn part_enum(
  cx: &Ctx<'_>,
  self_ty: &TokenStream,
  ident: &syn::Ident,
  variant_li: &[Variant],
  repr_u8_unit: bool,
) -> Part {
  let p = &cx.p;
  let multi = variant_li.len() > 1;
  let is_unit_enum = is_unit_enum(variant_li);
  let mut col_li = Vec::new();
  if multi {
    let de = &cx.de;
    col_li.push((quote!(tag), quote!(#p::VarDec<#de>)));
  }
  let hist = !is_unit_enum;
  let count = variant_li.len();
  let mut pop_li = Vec::new();
  let mut arm_li = Vec::new();
  let mut validate = TokenStream::new();
  for (i, v) in variant_li.iter().enumerate() {
    let vi = &v.ident;
    for f in live(&v.field_li) {
      let b = &f.bind;
      col_li.push((quote!(#b), cx.col(f)));
      let tr = cx.tr(f);
      validate.extend(quote!(#tr::validate(&self.#b)?;));
    }
    let n = if multi { quote!(c) } else { quote!(_n) };
    let pop: Vec<_> = live(&v.field_li)
      .map(|f| cx.populate(f, quote!(_inp), n.clone()))
      .collect();
    if !pop.is_empty() {
      pop_li.push(if multi {
        quote! {
          let c = self.tag.count(#i);
          #(#pop)*
        }
      } else {
        quote!(#(#pop)*)
      });
    }
    let val = build(cx, quote!(#ident::#vi), &v.field_li);
    let i = i as u8;
    arm_li.push(quote!(#i => #val,));
  }
  let (populate, body) = match variant_li {
    [] => (
      quote!(#p::never(_n)?;),
      // SAFETY: populate rejects any non-zero count for uninhabited enums.
      quote!(unsafe { ::core::hint::unreachable_unchecked() }),
    ),
    [v] => (
      quote!(#(#pop_li)*),
      build(
        cx,
        {
          let vi = &v.ident;
          quote!(#ident::#vi)
        },
        &v.field_li,
      ),
    ),
    _ => (
      quote! {
        self.tag.populate(_inp, _n, #count, #hist)?;
        #(#pop_li)*
      },
      quote! {
        match self.tag.pop_tag() {
          #(#arm_li)*
          // SAFETY: populate validated every discriminant `< count`.
          _ => unsafe { ::core::hint::unreachable_unchecked() },
        }
      },
    ),
  };
  let de = &cx.de;
  let unit_loop = quote! {
    let mut ptr = self.tag.ptr();
    for i in 0..n {
      // SAFETY: `populate` validated every discriminant `< count`; caller guarantees writable slots.
      unsafe {
        let v = match *ptr {
          #(#arm_li)*
          _ => ::core::hint::unreachable_unchecked(),
        };
        ptr = ptr.add(1);
        out.byte_add(i * stride).write(v);
      }
    }
    // SAFETY: advanced by `n` tags.
    unsafe { self.tag.set_ptr(ptr) };
  };
  let repr_u8_prim = repr_u8_prim(repr_u8_unit, self_ty);
  let batch_fn = (repr_u8_unit || is_unit_enum).then(|| {
    let decode_to_body = if repr_u8_unit {
      quote! {
        if Self::HAS_PRIM {
          // SAFETY: `#[repr(u8)]` unit enum with contiguous discriminants; `populate` validated `< count`.
          unsafe { self.tag.col_as::<#self_ty>().decode_transmute_to(out, stride, n) };
        } else {
          #unit_loop
        }
      }
    } else {
      unit_loop.clone()
    };
    let prim_fn = repr_u8_unit.then(|| {
      quote! {
        #[inline(always)]
        fn prim(&mut self) -> ::core::option::Option<&mut #p::ColView<#de, #self_ty>> {
          if Self::HAS_PRIM {
            // SAFETY: `#[repr(u8)]` unit enum with contiguous discriminants `0..count`;
            // `populate` validated every tag `< count`.
            ::core::option::Option::Some(unsafe { self.tag.col_as::<#self_ty>() })
          } else {
            ::core::option::Option::None
          }
        }
      }
    });
    quote! {
      #[inline(always)]
      unsafe fn decode_to(&mut self, out: *mut #self_ty, stride: usize, n: usize) {
        if n == 0 {
          return;
        }
        #decode_to_body
      }

      #prim_fn
    }
  });
  let batch_decode = if is_unit_enum {
    quote!(!Self::HAS_PRIM)
  } else {
    quote!(false)
  };
  Part {
    col_li,
    validate,
    populate,
    decode: quote! {
      #[inline(always)]
      fn decode(&mut self) -> #self_ty {
        #body
      }

      #batch_fn
    },
    has_prim: repr_u8_prim,
    f32_n: quote!(0usize),
    batch_decode,
  }
}

pub fn derive(input: &Input) -> TokenStream {
  let p = input.private();
  let de = input
    .life
    .clone()
    .unwrap_or_else(|| Lifetime::new("'__de", Span::call_site()));
  let ident = &input.ident;
  let dec = input.coder_ident("Dec");
  let generic = input.coder_generic(Some(&de));
  let (impl_g, dec_g, where_c) = generic.split_for_impl();
  let (_, ty_g, _) = input.generic.split_for_impl();
  let self_ty = quote!(#ident #ty_g);
  let init = input.coder_ident("Init");
  let cx = Ctx {
    init_trait: quote!(#init #dec_g),
    p: p.clone(),
    de: de.clone(),
    self_ty: &self_ty,
  };

  let Part {
    col_li,
    validate,
    populate,
    decode,
    has_prim,
    f32_n,
    batch_decode,
  } = match &input.body {
    Body::Struct(field_li, _) => part_struct(&cx, &self_ty, field_li),
    Body::Enum {
      variant_li,
      repr_u8_unit,
      extensible,
    } => {
      if *extensible {
        ext_enum::part_decode(&cx, ident, variant_li)
      } else {
        part_enum(&cx, &self_ty, ident, variant_li, *repr_u8_unit)
      }
    }
  };
  // Isolate initializer control flow and bind Self to the source type.
  let mut decl = TokenStream::new();
  let mut body = TokenStream::new();
  for f in input.field_li() {
    if let DefaultMode::Expr(expr) = &f.default {
      let name = Ctx::init_name(f);
      let ty = &f.ty;
      let sig = quote!(fn #name() -> #ty);
      decl.extend(quote!(#sig;));
      body.extend(quote!(#[inline] #sig { #expr }));
    }
  }
  let init_impl = (!decl.is_empty()).then(|| {
    quote! {
      trait #init #impl_g #where_c { #decl }
      impl #impl_g #init #dec_g for #self_ty #where_c { #body }
    }
  });
  let dec_struct = coder_struct(
    &dec,
    &impl_g,
    &dec_g,
    where_c,
    &col_li,
    &quote!(fn() -> (&#de (), #self_ty)),
  );

  quote! {
    const _: () = {
      #dec_struct

      #init_impl

      impl #impl_g #p::Decode<#de> for #self_ty #where_c {
        type Dec = #dec #dec_g;
      }

      impl #impl_g #p::Decoder<#de, #self_ty> for #dec #dec_g #where_c {
        const HAS_PRIM: bool = #has_prim;
        const F32_N: usize = #f32_n;
        const BATCH_DECODE: bool = #batch_decode;

        fn populate(&mut self, _inp: &mut #p::In<#de>, _n: usize) -> #p::Result<()> {
          #populate
          ::core::result::Result::Ok(())
        }

        #[inline]
        fn validate(&self) -> #p::Result<()> {
          #validate
          ::core::result::Result::Ok(())
        }

        #decode
      }
    };
  }
}
