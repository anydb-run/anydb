//! Binary JSONB wrapper types delegating container logic to `jsonb_doc`.
mod build;
mod encode;
use core::cmp::Ordering;

pub use build::{jsonb_build_array, jsonb_build_object, jsonb_from_datum, write_datum_json};
use hipstr::LocalHipByt;
use jsonb_doc::{JsonbDoc as CoreDoc, JsonbError, JsonbRef as CoreRef};
pub use jsonb_doc::{
  JsonbKind, json_object_member_li, json_object_member_li_with_depth, write_escaped_json_str,
};
use sonic_rs::Value;

use crate::error::Error;
macro_rules! error_impl {
  ($($err:ident),*) => {
    $(impl From<$err> for Error {
      fn from(err: $err) -> Self {
        match err {
          $err::DepthExceeded => Error::LimitExceeded("jsonb nesting exceeds 64 levels"),
          $err::CountOverflow => Error::LimitExceeded("jsonb entry count overflow"),
          $err::OffsetOverflow => Error::LimitExceeded("jsonb container exceeds 512 MiB"),
          $err::InvalidText(msg) | $err::InvalidBinary(msg) => Error::InvalidText(msg),
          $err::InvalidParameter(msg) => Error::InvalidParameter(msg),
        }
      }
    })*
  };
}
error_impl!(JsonbError);
macro_rules! mutate_impl {
  ($($lt:lifetime),*) => {
    $(pub fn jsonb_strip_nulls(value: JsonbRef<$lt>, strip_in_arrays: bool) -> Result<JsonbDoc, Error> { Ok(JsonbDoc(jsonb_doc::jsonb_strip_nulls(value.0, strip_in_arrays)?)) }
    pub fn jsonb_set(target: JsonbRef<$lt>, path_li: &[&str], value: JsonbRef<$lt>, create_missing: bool) -> Result<JsonbDoc, Error> { Ok(JsonbDoc(jsonb_doc::jsonb_set(target.0, path_li, value.0, create_missing)?)) }
    pub fn jsonb_insert(target: JsonbRef<$lt>, path_li: &[&str], value: JsonbRef<$lt>, insert_after: bool) -> Result<JsonbDoc, Error> { Ok(JsonbDoc(jsonb_doc::jsonb_insert(target.0, path_li, value.0, insert_after)?)) })*
  };
}
mutate_impl!('_);
/// Owned indexed binary JSONB document.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct JsonbDoc(pub(crate) jsonb_doc::JsonbDoc);
/// Zero-copy reader over one validated binary JSONB document.
#[derive(Debug, Clone, Copy)]
#[repr(transparent)]
pub struct JsonbRef<'a>(pub(crate) jsonb_doc::JsonbRef<'a>);
/// Zero-copy view over one validated container block.
#[derive(Debug, Clone, Copy)]
pub struct JsonbContainer<'a> {
  pub(crate) root: jsonb_doc::JsonbRef<'a>,
  pub(crate) inner: jsonb_doc::JsonbContainer<'a>,
}
/// Borrowed element or scalar extracted from a [`JsonbRef`].
#[derive(Debug, Clone, Copy)]
pub struct JsonbValRef<'a> {
  pub(crate) root: jsonb_doc::JsonbRef<'a>,
  pub(crate) inner: jsonb_doc::JsonbValRef<'a>,
}
macro_rules! value_ord {
  ($lt:lifetime; $($ty:ident),* $(,)?) => {
    $(impl<$lt> PartialEq for $ty<$lt> { fn eq(&self, other: &Self) -> bool { self.inner == other.inner } }
    impl<$lt> Eq for $ty<$lt> {}
    impl<$lt> PartialOrd for $ty<$lt> { fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) } }
    impl<$lt> Ord for $ty<$lt> { fn cmp(&self, other: &Self) -> Ordering { self.inner.cmp(&other.inner) } })*
  };
}
value_ord!('a; JsonbContainer, JsonbValRef);
macro_rules! ref_ord {
  ($($lt:lifetime),*) => {
    $(impl<$lt> PartialEq for JsonbRef<$lt> { fn eq(&self, other: &Self) -> bool { self.0 == other.0 } }
    impl<$lt> Eq for JsonbRef<$lt> {}
    impl<$lt> PartialOrd for JsonbRef<$lt> { fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) } }
    impl<$lt> Ord for JsonbRef<$lt> { fn cmp(&self, other: &Self) -> Ordering { self.0.cmp(&other.0) } })*
  };
}
ref_ord!('a);
macro_rules! doc_impl {
  ($($lt:lifetime),*) => {
    $(pub fn from_json_bytes(raw: &[u8]) -> Result<Self, Error> { Ok(Self(CoreDoc::from_json_bytes(raw)?)) }
    pub fn from_json_str(raw: &str) -> Result<Self, Error> { Ok(Self(CoreDoc::from_json_str(raw)?)) }
    pub fn from_raw_bytes(raw: LocalHipByt<'static>) -> Option<Self> { CoreDoc::from_raw_bytes(raw).ok().map(Self) }
    pub fn from_vec(raw: Vec<u8>) -> Option<Self> { CoreDoc::from_vec(raw).ok().map(Self) }
    pub fn from_ref(view: &JsonbRef<$lt>) -> Self { Self(CoreDoc::from_ref(&view.0)) }
    pub fn from_value(value: &Value) -> Result<Self, Error> { Ok(Self(CoreDoc::from_value(value)?)) }
    pub fn as_ref(&self) -> JsonbRef<$lt> { JsonbRef(self.0.as_ref()) }
    pub fn as_bytes(&self) -> &[u8] { self.0.as_bytes() }
    pub fn into_bytes(self) -> LocalHipByt<'static> { self.0.into_bytes() }
    pub fn to_json_string(&self) -> String { self.0.to_json_string() })*
  };
}
impl JsonbDoc {
  doc_impl!('_);
}
macro_rules! ref_impl {
  ($lt:lifetime) => {
    pub fn from_bytes(raw: &$lt [u8]) -> Option<Self> { CoreRef::from_bytes(raw).map(Self) }
    pub fn as_bytes(&self) -> &$lt [u8] { self.0.as_bytes() }
    pub fn container(&self) -> JsonbContainer<$lt> { JsonbContainer { root: self.0, inner: self.0.container() } }
    pub fn kind(&self) -> JsonbKind { self.0.kind() }
    pub fn array_len(&self) -> Option<usize> { self.0.array_len() }
    pub fn object_len(&self) -> Option<usize> { self.0.object_len() }
    pub fn exists_key(&self, key: &str) -> bool { self.0.exists_key(key) }
    pub fn contains(&self, needle: JsonbRef<'_>) -> bool { self.0.contains(needle.0) }
    pub fn as_value(&self) -> JsonbValRef<$lt> { JsonbValRef { root: self.0, inner: self.0.as_value() } }
    pub fn object_pair(&self, idx: usize) -> Option<(&$lt str, JsonbValRef<$lt>)> { let (key, inner) = self.0.object_pair(idx)?; Some((key, JsonbValRef { root: self.0, inner })) }
    pub fn get_index_usize(&self, idx: usize) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.0, inner: self.0.get_index_usize(idx)? }) }
    pub fn get_index(&self, idx: i64) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.0, inner: self.0.get_index(idx)? }) }
    pub fn get_key(&self, key: &str) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.0, inner: self.0.get_key(key)? }) }
    pub fn navigate(&self, key: &str) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.0, inner: self.0.navigate(key)? }) }
    pub fn navigate_path(&self, path_li: &[&str]) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.0, inner: self.0.navigate_path(path_li)? }) }
    pub fn try_write_json(&self, out: &mut Vec<u8>) -> Result<(), Error> { self.0.write_json(out).map_err(Error::from) }
    pub fn try_write_json_string(&self, out: &mut String) -> Result<(), Error> { self.0.write_json_string(out).map_err(Error::from) }
    pub fn try_write_canonical_key(&self, out: &mut Vec<u8>) -> Result<(), Error> { self.0.write_canonical_key(out).map_err(Error::from) }
    pub(crate) fn try_write_canonical_json(&self, out: &mut Vec<u8>) -> Result<(), Error> { self.0.write_canonical_key(out).map_err(Error::from) }
    pub fn write_json(&self, out: &mut Vec<u8>) { let _ = self.try_write_json(out); }
    pub fn write_json_string(&self, out: &mut String) { let _ = self.try_write_json_string(out); }
    pub fn write_canonical_key(&self, out: &mut Vec<u8>) { let _ = self.try_write_canonical_key(out); }
  };
}
impl<'a> JsonbRef<'a> {
  ref_impl!('a);
}
macro_rules! container_impl {
  ($lt:lifetime) => {
    pub fn kind(&self) -> JsonbKind { self.inner.kind() }
    pub fn array_len(&self) -> Option<usize> { self.inner.array_len() }
    pub fn object_len(&self) -> Option<usize> { self.inner.object_len() }
    pub fn exists_key(&self, key: &str) -> bool { self.inner.exists_key(key) }
    pub fn contains(&self, needle: JsonbContainer<'_>) -> bool { self.inner.contains(needle.inner) }
    pub fn as_value(&self) -> JsonbValRef<$lt> { JsonbValRef { root: self.root, inner: self.inner.as_value() } }
    pub fn object_pair(&self, idx: usize) -> Option<(&$lt str, JsonbValRef<$lt>)> { let (key, inner) = self.inner.object_pair(idx)?; Some((key, JsonbValRef { root: self.root, inner })) }
    pub fn get_index_usize(&self, idx: usize) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.root, inner: self.inner.get_index_usize(idx)? }) }
    pub fn get_index(&self, idx: i64) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.root, inner: self.inner.get_index(idx)? }) }
    pub fn get_key(&self, key: &str) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.root, inner: self.inner.get_key(key)? }) }
    pub fn navigate(&self, key: &str) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.root, inner: self.inner.navigate(key)? }) }
    pub fn navigate_path(&self, path_li: &[&str]) -> Option<JsonbValRef<$lt>> { Some(JsonbValRef { root: self.root, inner: self.inner.navigate_path(path_li)? }) }
    pub fn try_write_json(&self, out: &mut Vec<u8>) -> Result<(), Error> { self.inner.write_json(out).map_err(Error::from) }
    pub fn try_write_json_string(&self, out: &mut String) -> Result<(), Error> { self.inner.write_json_string(out).map_err(Error::from) }
    pub fn write_json(&self, out: &mut Vec<u8>) { let _ = self.try_write_json(out); }
    pub fn write_json_string(&self, out: &mut String) { let _ = self.try_write_json_string(out); }
  };
}
impl<'a> JsonbContainer<'a> {
  container_impl!('a);
}
macro_rules! val_impl {
  ($lt:lifetime) => {
    pub fn kind(&self) -> JsonbKind { self.inner.kind() }
    pub fn as_str(&self) -> Option<&$lt str> { self.inner.as_str() }
    pub fn as_i64(&self) -> Option<i64> { self.inner.as_i64() }
    pub fn as_bool(&self) -> Option<bool> { self.inner.as_bool() }
    pub fn is_null(&self) -> bool { self.inner.is_null() }
    pub fn as_container(&self) -> Option<JsonbContainer<$lt>> { let inner = self.inner.as_container()?; Some(JsonbContainer { root: self.root, inner }) }
    pub fn write_text(&self, out: &mut Vec<u8>) -> bool { self.inner.write_text(out).unwrap_or(false) }
    pub fn to_doc(&self) -> Result<JsonbDoc, Error> { self.inner.to_doc().map(JsonbDoc).map_err(Error::from) }
    pub fn write_root_bin_ref<'b>(&self, out: &'b mut Vec<u8>) -> Result<JsonbRef<'b>, Error> where $lt: 'b { self.inner.write_root_bin_ref(out).map(JsonbRef).map_err(Error::from) }
    pub fn write_root_bin(&self, out: &mut Vec<u8>) -> Result<(), Error> { self.inner.write_root_bin(out).map_err(Error::from) }
    pub fn write_json(&self, out: &mut Vec<u8>) -> Result<(), Error> { self.inner.write_json(out).map_err(Error::from) }
  };
}
impl<'a> JsonbValRef<'a> {
  val_impl!('a);
}
