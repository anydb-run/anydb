//! Parsed input model shared by both derives.

use proc_macro2::{Ident, Span, TokenStream};
use quote::{format_ident, quote};
use syn::{
  Attribute, Data, DeriveInput, Error, Expr, Fields, Generics, Lifetime, Member, Path, Result,
  Token, Type, meta::ParseNestedMeta, parenthesized, parse_quote, token::Paren,
};

pub enum DefaultMode {
  None,
  Std,
  Expr(Box<Expr>),
}

pub struct Field {
  pub member: Member,
  pub ty: Type,
  /// Local binding / column name.
  pub bind: Ident,
  pub skip: bool,
  pub reserved: bool,
  pub default: DefaultMode,
}

pub struct Variant {
  pub ident: Ident,
  pub field_li: Vec<Field>,
  pub style: Style,
  pub other: bool,
}

#[derive(Clone, Copy)]
pub enum Style {
  Named,
  Tuple,
  Unit,
}

pub enum Body {
  Struct(Vec<Field>, Style),
  Enum {
    variant_li: Vec<Variant>,
    repr_u8_unit: bool,
    extensible: bool,
  },
}

pub struct Input {
  pub ident: Ident,
  pub generic: Generics,
  /// The single lifetime parameter, if any.
  pub life: Option<Lifetime>,
  pub crate_path: Path,
  pub body: Body,
}

/// Max enum variants (one discriminant byte).
const MAX_VARIANT: usize = 256;

impl Input {
  pub fn parse(input: DeriveInput) -> Result<Self> {
    let mut life_li = input.generics.lifetimes();
    let life = life_li.next().map(|p| p.lifetime.clone());
    if life_li.next().is_some() {
      return Err(Error::new_spanned(
        &input.generics,
        "icode supports at most one lifetime parameter",
      ));
    }
    let ContainerAttr {
      crate_path,
      all_default: struct_default,
      extensible,
    } = parse_container_attr(&input.attrs)?;
    let body = match input.data {
      Data::Struct(s) => {
        if extensible {
          return Err(Error::new_spanned(
            &input.ident,
            "#[icode(extensible)] is only supported on enums",
          ));
        }
        if parse_repr(&input.attrs).packed {
          return Err(Error::new_spanned(
            &input.ident,
            "icode does not support #[repr(packed)] structs",
          ));
        }
        let style = style(&s.fields);
        let mut li = field_li(s.fields, "f", false, false)?;
        if struct_default {
          for f in &mut li {
            if !f.skip && !f.reserved && matches!(f.default, DefaultMode::None) {
              f.default = DefaultMode::Std;
            }
          }
        }
        check_trailing_default(&li)?;
        Body::Struct(li, style)
      }
      Data::Enum(e) => {
        if struct_default {
          return Err(Error::new_spanned(
            &input.ident,
            "#[icode(default)] on container is only supported for structs",
          ));
        }
        let repr_u8_unit = !extensible
          && parse_repr(&input.attrs).u8_unaligned()
          && e.variants.len() >= 2
          && e
            .variants
            .iter()
            .all(|v| matches!(v.fields, Fields::Unit) && v.discriminant.is_none());
        let mut seen_other = false;
        let mut normal_n = 0usize;
        let variant_li = e
          .variants
          .into_iter()
          .enumerate()
          .map(|(i, v)| {
            let other = parse_variant_other(&v.attrs)?;
            if other {
              if !extensible {
                return Err(Error::new_spanned(
                  &v.ident,
                  "#[icode(other)] requires #[icode(extensible)] on the enum",
                ));
              }
              if seen_other {
                return Err(Error::new_spanned(
                  &v.ident,
                  "at most one variant may be marked #[icode(other)]",
                ));
              }
              seen_other = true;
            } else {
              normal_n += 1;
            }
            let v_style = style(&v.fields);
            let fields = field_li(v.fields, &format!("v{i}_"), true, extensible)?;
            if other && fields.iter().any(|f| !f.skip) {
              return Err(Error::new_spanned(
                &v.ident,
                "#[icode(other)] variant cannot have non-skipped fields",
              ));
            }
            if extensible {
              check_trailing_default(&fields)?;
            }
            Ok(Variant {
              ident: v.ident,
              style: v_style,
              field_li: fields,
              other,
            })
          })
          .collect::<Result<Vec<_>>>()?;
        if extensible {
          if seen_other && normal_n >= MAX_VARIANT {
            return Err(Error::new_spanned(
              &input.ident,
              "#[icode(extensible)] enum with #[icode(other)] supports at most 255 normal variants",
            ));
          }
          if !seen_other && normal_n > MAX_VARIANT {
            return Err(Error::new_spanned(
              &input.ident,
              "icode supports at most 256 enum variants",
            ));
          }
        } else if variant_li.len() > MAX_VARIANT {
          return Err(Error::new_spanned(
            &input.ident,
            "icode supports at most 256 enum variants",
          ));
        }
        Body::Enum {
          variant_li,
          repr_u8_unit,
          extensible,
        }
      }
      Data::Union(u) => {
        return Err(Error::new_spanned(
          u.union_token,
          "icode does not support unions",
        ));
      }
    };
    Ok(Self {
      ident: input.ident,
      generic: input.generics,
      life,
      crate_path,
      body,
    })
  }

  /// Path to runtime helpers used by macro expansions.
  pub fn private(&self) -> TokenStream {
    let c = &self.crate_path;
    quote!(#c::__private)
  }

  pub fn field_li(&self) -> impl Iterator<Item = &Field> {
    let (field_li, variant_li): (&[Field], &[Variant]) = match &self.body {
      Body::Struct(li, _) => (li, &[]),
      Body::Enum { variant_li, .. } => (&[], variant_li),
    };
    field_li
      .iter()
      .chain(variant_li.iter().flat_map(|v| &v.field_li))
  }

  /// Keep user bounds and constrain the actual columns, including associated
  /// types. Skipped and reserved fields need only their initializer.
  pub fn coder_generic(&self, de: Option<&Lifetime>) -> Generics {
    let mut generic = self.generic.clone();
    if let Some(de) = de
      && self.life.is_none()
    {
      generic.params.insert(0, parse_quote!(#de));
    }
    if generic.type_params().next().is_some() || generic.const_params().next().is_some() {
      let p = self.private();
      let pred = &mut generic.make_where_clause().predicates;
      for f in self.field_li() {
        let ty = &f.ty;
        if let Some(de) = de {
          if !f.skip && !f.reserved {
            pred.push(parse_quote!(#ty: #p::Decode<#de>));
          }
          if ((f.skip || f.reserved) && matches!(f.default, DefaultMode::None))
            || matches!(f.default, DefaultMode::Std)
          {
            pred.push(parse_quote!(#ty: ::core::default::Default));
          }
        } else if !f.skip && !f.reserved {
          pred.push(parse_quote!(#ty: #p::Encode));
        }
      }
    }
    generic
  }

  pub fn coder_ident(&self, suffix: &str) -> Ident {
    let mut name = format_ident!("__Icode{}{}", self.ident, suffix);
    while self.generic.type_params().any(|p| p.ident == name)
      || self.generic.const_params().any(|p| p.ident == name)
    {
      name = format_ident!("{name}_");
    }
    name
  }
}

fn style(f: &Fields) -> Style {
  match f {
    Fields::Named(_) => Style::Named,
    Fields::Unnamed(_) => Style::Tuple,
    Fields::Unit => Style::Unit,
  }
}

fn consume_nested_paren(m: &ParseNestedMeta<'_>) -> Result<()> {
  if m.input.peek(Paren) {
    let inner;
    parenthesized!(inner in m.input);
    inner.parse::<TokenStream>()?;
  }
  Ok(())
}

struct ReprInfo {
  packed: bool,
  u8_repr: bool,
  aligned: bool,
}

impl ReprInfo {
  fn u8_unaligned(self) -> bool {
    self.u8_repr && !self.aligned
  }
}

fn parse_repr(attr_li: &[Attribute]) -> ReprInfo {
  let mut info = ReprInfo {
    packed: false,
    u8_repr: false,
    aligned: false,
  };
  for a in attr_li.iter().filter(|a| a.path().is_ident("repr")) {
    let _ = a.parse_nested_meta(|m| {
      if m.path.is_ident("packed") {
        info.packed = true;
        info.aligned = true;
      } else if m.path.is_ident("u8") {
        info.u8_repr = true;
      } else if m.path.is_ident("align") {
        info.aligned = true;
      }
      consume_nested_paren(&m)
    });
  }
  info
}

struct ContainerAttr {
  crate_path: Path,
  all_default: bool,
  extensible: bool,
}

fn parse_container_attr(attr_li: &[Attribute]) -> Result<ContainerAttr> {
  let mut crate_path: Path = parse_quote!(::icode);
  let mut all_default = false;
  let mut extensible = false;
  for a in attr_li.iter().filter(|a| a.path().is_ident("icode")) {
    a.parse_nested_meta(|m| {
      if m.path.is_ident("crate") {
        crate_path = m.value()?.parse()?;
        Ok(())
      } else if m.path.is_ident("default") && !m.input.peek(Token![=]) {
        all_default = true;
        Ok(())
      } else if m.path.is_ident("extensible") && !m.input.peek(Token![=]) {
        extensible = true;
        Ok(())
      } else {
        Err(m.error("expected `crate = ...`, `default`, or `extensible`"))
      }
    })?;
  }
  Ok(ContainerAttr {
    crate_path,
    all_default,
    extensible,
  })
}

fn parse_variant_other(attr_li: &[Attribute]) -> Result<bool> {
  let mut other = false;
  for a in attr_li.iter().filter(|a| a.path().is_ident("icode")) {
    a.parse_nested_meta(|m| {
      if m.path.is_ident("other") && !m.input.peek(Token![=]) {
        other = true;
        Ok(())
      } else {
        Err(m.error("expected `other` on enum variant"))
      }
    })?;
  }
  Ok(other)
}

fn check_trailing_default(li: &[Field]) -> Result<()> {
  let mut seen_default = false;
  for f in li {
    if f.skip || f.reserved {
      continue;
    }
    if matches!(f.default, DefaultMode::None) {
      if seen_default {
        return Err(Error::new_spanned(
          &f.ty,
          "fields after `#[icode(default)]` must also be marked `#[icode(default)]`, `#[icode(reserved)]`, or `#[icode(skip)]`",
        ));
      }
    } else {
      seen_default = true;
    }
  }
  Ok(())
}

fn field_li(f: Fields, prefix: &str, in_enum: bool, extensible: bool) -> Result<Vec<Field>> {
  f.into_iter()
    .enumerate()
    .map(|(i, f)| {
      let mut skip = false;
      let mut reserved = false;
      let mut default = DefaultMode::None;
      for a in f.attrs.iter().filter(|a| a.path().is_ident("icode")) {
        a.parse_nested_meta(|m| {
          if m.path.is_ident("skip") {
            skip = true;
            Ok(())
          } else if m.path.is_ident("reserved") && !m.input.peek(Token![=]) {
            reserved = true;
            Ok(())
          } else if m.path.is_ident("default") {
            default = if m.input.peek(Token![=]) {
              DefaultMode::Expr(Box::new(m.value()?.parse()?))
            } else {
              DefaultMode::Std
            };
            Ok(())
          } else {
            Err(m.error("expected `skip`, `reserved`, `default`, or `default = ...`"))
          }
        })?;
      }
      if skip && reserved {
        return Err(Error::new_spanned(
          &f.ty,
          "#[icode(reserved)] cannot be combined with #[icode(skip)]",
        ));
      }
      if in_enum && !extensible && reserved {
        return Err(Error::new_spanned(
          &f.ty,
          "non-extensible enum variant fields do not support #[icode(reserved)]; mark the enum #[icode(extensible)] or wrap variant fields in a struct",
        ));
      }
      if in_enum && !extensible && !skip && !matches!(default, DefaultMode::None) {
        return Err(Error::new_spanned(
          &f.ty,
          "non-extensible enum variant fields do not support #[icode(default)]; mark the enum #[icode(extensible)] or wrap variant fields in a struct",
        ));
      }
      let member = f
        .ident
        .clone()
        .map_or_else(|| Member::Unnamed(i.into()), Member::Named);
      Ok(Field {
        member,
        ty: f.ty,
        bind: Ident::new(&format!("{prefix}{i}"), Span::call_site()),
        skip,
        reserved,
        default,
      })
    })
    .collect()
}

pub fn live(field_li: &[Field]) -> impl Iterator<Item = &Field> {
  field_li.iter().filter(|f| !f.skip && !f.reserved)
}

pub fn slots(field_li: &[Field]) -> impl Iterator<Item = &Field> {
  field_li.iter().filter(|f| !f.skip)
}

/// Returns `(slot_count, required_slot_prefix, has_live_default)`.
pub fn slot_layout(field_li: &[Field]) -> (usize, usize, bool) {
  let mut field_n = 0usize;
  let mut required = 0usize;
  let mut has_default = false;
  for f in field_li {
    if f.skip {
      continue;
    }
    if !f.reserved {
      if matches!(f.default, DefaultMode::None) {
        required = field_n + 1;
      } else {
        has_default = true;
      }
    }
    field_n += 1;
  }
  (field_n, required, has_default)
}

/// Pattern binding live fields of a struct / variant by reference (skipped/reserved fields match `_`).
pub fn pattern(path: &TokenStream, field_li: &[Field], style: Style) -> TokenStream {
  let bind = field_li.iter().map(|f| {
    let pat = if f.skip || f.reserved {
      quote!(_)
    } else {
      let b = &f.bind;
      quote!(#b)
    };
    match &f.member {
      Member::Named(n) => quote!(#n: #pat),
      Member::Unnamed(_) => pat,
    }
  });
  match style {
    Style::Named => quote!(#path { #(#bind),* }),
    Style::Tuple => quote!(#path ( #(#bind),* )),
    Style::Unit => quote!(#path),
  }
}

/// Wildcard pattern ignoring all fields of a variant (used by unit enum fast loops).
pub fn unit_pattern(path: &TokenStream, style: Style) -> TokenStream {
  match style {
    Style::Named => quote!(#path { .. }),
    Style::Tuple => quote!(#path ( .. )),
    Style::Unit => quote!(#path),
  }
}

pub fn is_unit_enum(variant_li: &[Variant]) -> bool {
  variant_li.len() > 1
    && variant_li
      .iter()
      .all(|v| live(&v.field_li).next().is_none())
}

pub fn repr_u8_prim(repr_u8_unit: bool, self_ty: &TokenStream) -> TokenStream {
  if repr_u8_unit {
    quote! {
      ::core::mem::size_of::<#self_ty>() == 1
        && ::core::mem::align_of::<#self_ty>() == 1
        && !::core::mem::needs_drop::<#self_ty>()
    }
  } else {
    quote!(false)
  }
}

pub fn coder_struct(
  coder: &Ident,
  impl_g: &syn::ImplGenerics<'_>,
  coder_g: &syn::TypeGenerics<'_>,
  where_c: Option<&syn::WhereClause>,
  col_li: &[(TokenStream, TokenStream)],
  phantom_ty: &TokenStream,
) -> TokenStream {
  let col_name: Vec<_> = col_li.iter().map(|(n, _)| n).collect();
  let col_ty: Vec<_> = col_li.iter().map(|(_, t)| t).collect();
  quote! {
    pub struct #coder #impl_g #where_c {
      #(#col_name: #col_ty,)*
      __p: ::core::marker::PhantomData<#phantom_ty>,
    }

    impl #impl_g ::core::default::Default for #coder #coder_g #where_c {
      fn default() -> Self {
        Self {
          #(#col_name: ::core::default::Default::default(),)*
          __p: ::core::marker::PhantomData,
        }
      }
    }
  }
}
