use std::borrow::Cow;

/// A complete NestedText value tree; leaves are uniformly strings, and parsing borrows from the source with zero copies where possible
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value<'a> {
  Str(Cow<'a, str>),
  List(Vec<Value<'a>>),
  Dict(Vec<(Cow<'a, str>, Value<'a>)>),
}

impl<'a> Value<'a> {
  /// Empty string value
  #[inline]
  pub const fn empty_str() -> Self {
    Self::Str(Cow::Borrowed(""))
  }

  #[inline]
  pub fn as_str(&self) -> Option<&str> {
    match self {
      Self::Str(s) => Some(s),
      _ => None,
    }
  }

  #[inline]
  pub fn as_list(&self) -> Option<&[Value<'a>]> {
    match self {
      Self::List(item_li) => Some(item_li),
      _ => None,
    }
  }

  #[inline]
  pub fn as_dict(&self) -> Option<&[(Cow<'a, str>, Value<'a>)]> {
    match self {
      Self::Dict(pair_li) => Some(pair_li),
      _ => None,
    }
  }

  /// Convert to the `'static` lifetime (an already-Owned buffer is kept as is; Borrowed is copied on demand)
  pub fn into_owned(self) -> Value<'static> {
    match self {
      Self::Str(s) => Value::Str(Cow::Owned(s.into_owned())),
      Self::List(item_li) => Value::List(item_li.into_iter().map(Self::into_owned).collect()),
      Self::Dict(pair_li) => Value::Dict(
        pair_li
          .into_iter()
          .map(|(k, v)| (Cow::Owned(k.into_owned()), v.into_owned()))
          .collect(),
      ),
    }
  }
}
