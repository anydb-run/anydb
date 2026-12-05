//! List, vector and map implementations with depth and size budgets.

use core::hash::Hash;
use std::collections::BTreeMap;

use ihash::HashMap;

use super::{
  DecodeContext, EncodeContext, ForyDecode, ForyEncode, LIST_CAPACITY_MAX, MAX_CONTAINER_ITEM,
  MAX_UNBACKED_ITEM,
};
use crate::{
  error::{Error, Result},
  type_id as tid,
  wire::put_var_u32,
};

impl<T: ForyEncode> ForyEncode for Vec<T> {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::LIST
  }

  #[inline]
  fn type_id_opt() -> Option<u32> {
    T::type_id_opt()
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    let len = u32::try_from(self.len()).map_err(|_| Error::Value("list is too long"))?;
    put_var_u32(ctx.out(), len);
    if self.is_empty() {
      return Ok(());
    }
    let declared = !T::needs_type_info();
    let has_null = T::is_option() && self.iter().any(ForyEncode::is_none);
    let mut header = tid::IS_SAME_TYPE;
    if declared {
      header |= tid::DECL_ELEMENT_TYPE;
    }
    if has_null {
      header |= tid::HAS_NULL;
    }
    ctx.out().push(header);
    if !declared {
      put_collection_type::<T>(ctx)?;
    }
    for item in self {
      item.encode_nullable(ctx, has_null)?;
    }
    Ok(())
  }
}

impl<'a, T: ForyDecode<'a>> ForyDecode<'a> for Vec<T> {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let len = ctx.reader().read_var_u32()? as usize;
    if len > MAX_CONTAINER_ITEM {
      return Err(Error::Corrupt("list length exceeds the container limit"));
    }
    if len == 0 {
      return Ok(Vec::new());
    }
    let header = ctx.reader().read_u8()?;
    if header & tid::IS_SAME_TYPE == 0 || header & tid::TRACKING_REF != 0 {
      return Err(Error::UnsupportedType(tid::LIST));
    }
    let declared = header & tid::DECL_ELEMENT_TYPE != 0;
    let has_null = header & tid::HAS_NULL != 0;
    if has_null && !T::is_option() {
      return Err(Error::Value("nullable elements require Option"));
    }
    if !declared {
      // The inline element type is validated by the depth-limited metadata
      // reader even when the element decoder ignores it.
      ctx.skip_type_info()?;
    }
    ctx.with_depth(|ctx| {
      let capacity = len
        .min(ctx.peek_reader().remaining())
        .min(LIST_CAPACITY_MAX);
      let mut item_li = Vec::with_capacity(capacity);
      let mut unbacked = 0;
      for _ in 0..len {
        let before = ctx.peek_reader().position();
        item_li.push(T::decode_nullable(ctx, has_null)?);
        if ctx.peek_reader().position() == before {
          unbacked += 1;
          if unbacked > MAX_UNBACKED_ITEM {
            return Err(Error::Corrupt("list items consume no wire bytes"));
          }
        } else {
          unbacked = 0;
        }
      }
      Ok(item_li)
    })
  }
}

impl<K: ForyEncode, V: ForyEncode> ForyEncode for BTreeMap<K, V> {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::MAP
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    encode_map_body(ctx, self.len(), self.iter())
  }
}

impl<'a, K: ForyDecode<'a> + Ord, V: ForyDecode<'a>> ForyDecode<'a> for BTreeMap<K, V> {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let len = ctx.reader().read_var_u32()? as usize;
    let mut map = BTreeMap::new();
    ctx.with_depth(|ctx| {
      read_map_body(ctx, len, |key, value| {
        map.insert(key, value);
      })
    })?;
    Ok(map)
  }
}

impl<K: ForyEncode, V: ForyEncode> ForyEncode for HashMap<K, V> {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::MAP
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    encode_map_body(ctx, self.len(), self.iter())
  }
}

impl<'a, K, V> ForyDecode<'a> for HashMap<K, V>
where
  K: ForyDecode<'a> + Hash + Eq,
  V: ForyDecode<'a>,
{
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let len = ctx.reader().read_var_u32()? as usize;
    let mut map = HashMap::default();
    ctx.with_depth(|ctx| {
      read_map_body(ctx, len, |key, value| {
        map.insert(key, value);
      })
    })?;
    Ok(map)
  }
}

fn put_collection_type<T: ForyEncode>(ctx: &mut EncodeContext<'_>) -> Result<()> {
  if let Some(type_id) = T::type_id_opt()
    && ctx.has_type(type_id)
  {
    return ctx.write_type_ref(type_id);
  }
  let type_def =
    T::type_def_opt()?.ok_or(Error::Value("collection element type metadata is missing"))?;
  ctx.write_type_def(&type_def)
}

fn encode_map_body<'a, K: ForyEncode + 'a, V: ForyEncode + 'a>(
  ctx: &mut EncodeContext<'_>,
  len: usize,
  iter: impl Iterator<Item = (&'a K, &'a V)>,
) -> Result<()> {
  if K::is_option() {
    return Err(Error::Value("map keys cannot be optional"));
  }
  let len_u32 = u32::try_from(len).map_err(|_| Error::Value("map is too long"))?;
  put_var_u32(ctx.out(), len_u32);
  if len == 0 {
    return Ok(());
  }
  let key_declared = !K::needs_type_info();
  let value_declared = !V::needs_type_info();
  let value_nullable = V::is_option();
  let mut iter = iter.peekable();
  // Entries stream straight into the output; the one-byte chunk count is
  // backfilled after the chunk, so no stack array of entries is needed.
  while let Some((mut key, mut value)) = iter.next() {
    if value_nullable && value.is_none() {
      let mut header = tid::VALUE_NULL;
      if key_declared {
        header |= tid::DECL_KEY_TYPE;
      }
      ctx.out().push(header);
      if !key_declared {
        put_collection_type::<K>(ctx)?;
      }
      key.encode(ctx)?;
      continue;
    }
    let mut header = 0u8;
    if key_declared {
      header |= tid::DECL_KEY_TYPE;
    }
    if value_declared {
      header |= tid::DECL_VALUE_TYPE;
    }
    ctx.out().push(header);
    let count_slot = ctx.out().len();
    ctx.out().push(0);
    if !key_declared {
      put_collection_type::<K>(ctx)?;
    }
    if !value_declared {
      put_collection_type::<V>(ctx)?;
    }
    let mut count = 0usize;
    loop {
      key.encode(ctx)?;
      value.encode_nullable(ctx, false)?;
      count += 1;
      if count == tid::MAP_CHUNK_MAX {
        break;
      }
      let next_null = iter
        .peek()
        .is_some_and(|(_, next_value)| value_nullable && next_value.is_none());
      if next_null {
        break;
      }
      match iter.next() {
        Some((next_key, next_value)) => {
          key = next_key;
          value = next_value;
        }
        None => break,
      }
    }
    if let Some(slot) = ctx.out().get_mut(count_slot) {
      *slot = count as u8;
    }
  }
  Ok(())
}

fn read_map_body<'a, K, V>(
  ctx: &mut DecodeContext<'a>,
  len: usize,
  mut insert: impl FnMut(K, V),
) -> Result<()>
where
  K: ForyDecode<'a>,
  V: ForyDecode<'a>,
{
  if len > MAX_CONTAINER_ITEM {
    return Err(Error::Corrupt("map length exceeds the container limit"));
  }
  let mut read = 0usize;
  let mut unbacked = 0;
  while read < len {
    let header = ctx.reader().read_u8()?;
    if header & (tid::TRACKING_REF | tid::TRACKING_VALUE_REF) != 0 {
      return Err(Error::UnsupportedType(tid::MAP));
    }
    if header & tid::KEY_NULL != 0 {
      return Err(Error::Value("null map keys are unsupported"));
    }
    let key_declared = header & tid::DECL_KEY_TYPE != 0;
    let value_declared = header & tid::DECL_VALUE_TYPE != 0;
    if header & tid::VALUE_NULL != 0 {
      if !key_declared {
        ctx.skip_type_info()?;
      }
      let key = K::decode(ctx)?;
      let value = V::null_value()?;
      insert(key, value);
      read += 1;
      continue;
    }
    let chunk = usize::from(ctx.reader().read_u8()?);
    if chunk == 0 || chunk > len - read {
      return Err(Error::Corrupt("map chunk exceeds the entry count"));
    }
    if !key_declared {
      ctx.skip_type_info()?;
    }
    if !value_declared {
      ctx.skip_type_info()?;
    }
    for _ in 0..chunk {
      let before = ctx.peek_reader().position();
      let key = K::decode(ctx)?;
      let value = V::decode_nullable(ctx, false)?;
      insert(key, value);
      if ctx.peek_reader().position() == before {
        unbacked += 1;
        if unbacked > MAX_UNBACKED_ITEM {
          return Err(Error::Corrupt("map entries consume no wire bytes"));
        }
      } else {
        unbacked = 0;
      }
    }
    read += chunk;
  }
  Ok(())
}
