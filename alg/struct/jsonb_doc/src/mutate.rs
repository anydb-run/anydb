//! Direct binary JSONB document mutation and null stripping without JSON text roundtrips.

use hipstr::LocalHipByt;

use crate::{
  JSONB_BIN_MAGIC, JsonbContainer, JsonbDoc, JsonbError, JsonbRef, JsonbValRef, KIND_ARRAY,
  KIND_OBJECT, KIND_SCALAR, MAX_JSON_DEPTH, TAG_CONTAINER,
  build::{
    write_array_block_with_depth, write_embedded_jsonb_with_depth,
    write_sorted_object_block_with_depth,
  },
  reader::parse_array_index,
};

#[derive(Clone, Copy)]
enum MutateOp {
  Set { create_missing: bool },
  Insert { insert_after: bool },
}

#[derive(Clone, Copy)]
struct MutateCtx<'a> {
  patch: JsonbRef<'a>,
  op: MutateOp,
  max_depth: usize,
}

/// Removes object members whose value is JSON `null`, recursively.
///
/// When `strip_in_arrays` is set, `null` array elements are removed as well.
pub fn jsonb_strip_nulls(
  value: JsonbRef<'_>,
  strip_in_arrays: bool,
) -> Result<JsonbDoc, JsonbError> {
  jsonb_strip_nulls_with_depth(value, strip_in_arrays, MAX_JSON_DEPTH)
}

/// Removes object members whose value is JSON `null`, recursively, enforcing `max_depth`.
pub fn jsonb_strip_nulls_with_depth(
  value: JsonbRef<'_>,
  strip_in_arrays: bool,
  max_depth: usize,
) -> Result<JsonbDoc, JsonbError> {
  if value.container().header().0 == KIND_SCALAR {
    return Ok(JsonbDoc::from_ref(&value));
  }
  let mut out = Vec::with_capacity(value.as_bytes().len());
  out.push(JSONB_BIN_MAGIC);
  strip_container(value.container(), strip_in_arrays, &mut out, 0, max_depth)?;
  Ok(JsonbDoc::from_validated(LocalHipByt::from(out)))
}

/// Replaces the value addressed by `path_li`, optionally creating missing final keys/elements.
pub fn jsonb_set(
  target: JsonbRef<'_>,
  path_li: &[&str],
  value: JsonbRef<'_>,
  create_missing: bool,
) -> Result<JsonbDoc, JsonbError> {
  jsonb_set_with_depth(target, path_li, value, create_missing, MAX_JSON_DEPTH)
}

/// Replaces the value addressed by `path_li` while enforcing `max_depth`.
pub fn jsonb_set_with_depth(
  target: JsonbRef<'_>,
  path_li: &[&str],
  value: JsonbRef<'_>,
  create_missing: bool,
  max_depth: usize,
) -> Result<JsonbDoc, JsonbError> {
  mutate_path(
    target,
    path_li,
    value,
    MutateOp::Set { create_missing },
    max_depth,
  )
}

/// Inserts `value` at `path_li` before or after an array element, or as a new object key.
pub fn jsonb_insert(
  target: JsonbRef<'_>,
  path_li: &[&str],
  value: JsonbRef<'_>,
  insert_after: bool,
) -> Result<JsonbDoc, JsonbError> {
  jsonb_insert_with_depth(target, path_li, value, insert_after, MAX_JSON_DEPTH)
}

/// Inserts `value` at `path_li` while enforcing `max_depth`.
pub fn jsonb_insert_with_depth(
  target: JsonbRef<'_>,
  path_li: &[&str],
  value: JsonbRef<'_>,
  insert_after: bool,
  max_depth: usize,
) -> Result<JsonbDoc, JsonbError> {
  mutate_path(
    target,
    path_li,
    value,
    MutateOp::Insert { insert_after },
    max_depth,
  )
}

fn strip_container(
  container: JsonbContainer<'_>,
  strip_in_arrays: bool,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
) -> Result<(), JsonbError> {
  if depth >= max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  let (kind_tag, count) = container.header();
  match kind_tag {
    KIND_ARRAY => {
      let mut kept = Vec::with_capacity(count);
      for idx in 0..count {
        let item = container
          .entry(idx)
          .ok_or(JsonbError::InvalidBinary("truncated array entry"))?;
        if strip_in_arrays && item.is_null() {
          continue;
        }
        kept.push(item);
      }
      write_array_block_with_depth(
        kept.len(),
        out,
        depth,
        max_depth,
        |idx, buf, child_depth| {
          write_stripped_val(kept[idx], strip_in_arrays, buf, child_depth, max_depth)
        },
      )
    }
    KIND_OBJECT => {
      let mut kept = Vec::with_capacity(count);
      for idx in 0..count {
        let (key, val) = container
          .object_pair(idx)
          .ok_or(JsonbError::InvalidBinary("truncated object pair"))?;
        if !val.is_null() {
          kept.push((key, val));
        }
      }
      write_sorted_object_block_with_depth(kept, out, depth, max_depth, |val, buf, child_depth| {
        write_stripped_val(val, strip_in_arrays, buf, child_depth, max_depth)
      })
    }
    KIND_SCALAR => {
      out.extend_from_slice(container.as_bytes());
      Ok(())
    }
    _ => Err(JsonbError::InvalidBinary("unknown container kind")),
  }
}

fn write_stripped_val(
  val: JsonbValRef<'_>,
  strip_in_arrays: bool,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
) -> Result<u32, JsonbError> {
  if val.tag == TAG_CONTAINER {
    strip_container(
      JsonbContainer::from_validated(val.data),
      strip_in_arrays,
      out,
      depth,
      max_depth,
    )?;
    Ok(TAG_CONTAINER)
  } else {
    out.extend_from_slice(val.data);
    Ok(val.tag)
  }
}

fn mutate_path(
  target: JsonbRef<'_>,
  path_li: &[&str],
  patch: JsonbRef<'_>,
  op: MutateOp,
  max_depth: usize,
) -> Result<JsonbDoc, JsonbError> {
  let Some((&last, prefix)) = path_li.split_last() else {
    return Ok(JsonbDoc::from_ref(&target));
  };
  let root = target.container();
  let mut cur = root;
  for &seg in prefix {
    match cur.header().0 {
      KIND_OBJECT => {
        let Some(val) = cur.get_key(seg) else {
          return Ok(JsonbDoc::from_ref(&target));
        };
        let Some(next) = val.as_container() else {
          return Ok(JsonbDoc::from_ref(&target));
        };
        cur = next;
      }
      KIND_ARRAY => {
        let raw_idx =
          parse_array_index(seg).ok_or(JsonbError::InvalidParameter("invalid array index"))?;
        let Some(val) = cur.get_index(raw_idx) else {
          return Ok(JsonbDoc::from_ref(&target));
        };
        let Some(next) = val.as_container() else {
          return Ok(JsonbDoc::from_ref(&target));
        };
        cur = next;
      }
      _ => return Ok(JsonbDoc::from_ref(&target)),
    }
  }
  match cur.header().0 {
    KIND_OBJECT => {
      let exists = cur.get_key(last).is_some();
      match op {
        MutateOp::Set {
          create_missing: false,
        } if !exists => return Ok(JsonbDoc::from_ref(&target)),
        MutateOp::Insert { .. } if exists => {
          return Err(JsonbError::InvalidParameter("cannot replace existing key"));
        }
        _ => {}
      }
    }
    KIND_ARRAY => {
      let raw_idx =
        parse_array_index(last).ok_or(JsonbError::InvalidParameter("invalid array index"))?;
      if matches!(
        op,
        MutateOp::Set {
          create_missing: false
        }
      ) && cur.get_index(raw_idx).is_none()
      {
        return Ok(JsonbDoc::from_ref(&target));
      }
    }
    _ => return Ok(JsonbDoc::from_ref(&target)),
  }

  let mut out = Vec::with_capacity(
    target
      .as_bytes()
      .len()
      .saturating_add(patch.as_bytes().len()),
  );
  out.push(JSONB_BIN_MAGIC);
  let ctx = MutateCtx {
    patch,
    op,
    max_depth,
  };
  rebuild_mut(root, prefix, last, ctx, &mut out, 0)?;
  Ok(JsonbDoc::from_validated(LocalHipByt::from(out)))
}

fn rebuild_mut(
  cur: JsonbContainer<'_>,
  prefix: &[&str],
  last: &str,
  ctx: MutateCtx<'_>,
  out: &mut Vec<u8>,
  depth: usize,
) -> Result<(), JsonbError> {
  if depth >= ctx.max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  if let Some((&seg, rest)) = prefix.split_first() {
    return match cur.header() {
      (KIND_OBJECT, count) => {
        let hit = cur
          .find_key_slot(count, seg.as_bytes())
          .map_err(|_| JsonbError::InvalidBinary("missing intermediate object key"))?;
        let mut pairs = Vec::with_capacity(count);
        for idx in 0..count {
          let (key, val) = cur
            .object_pair(idx)
            .ok_or(JsonbError::InvalidBinary("truncated object pair"))?;
          pairs.push((key, (idx == hit, val)));
        }
        write_sorted_object_block_with_depth(
          pairs,
          out,
          depth,
          ctx.max_depth,
          |(is_target, val), buf, child_depth| {
            if is_target {
              let child = val
                .as_container()
                .ok_or(JsonbError::InvalidBinary("expected nested container"))?;
              rebuild_mut(child, rest, last, ctx, buf, child_depth)?;
              Ok(TAG_CONTAINER)
            } else {
              buf.extend_from_slice(val.data);
              Ok(val.tag)
            }
          },
        )
      }
      (KIND_ARRAY, count) => {
        let raw_idx =
          parse_array_index(seg).ok_or(JsonbError::InvalidParameter("invalid array index"))?;
        let hit = resolve_existing_index(count, raw_idx).ok_or(JsonbError::InvalidBinary(
          "missing intermediate array element",
        ))?;
        write_array_block_with_depth(count, out, depth, ctx.max_depth, |idx, buf, child_depth| {
          let item = cur
            .entry(idx)
            .ok_or(JsonbError::InvalidBinary("truncated array entry"))?;
          if idx == hit {
            let child = item
              .as_container()
              .ok_or(JsonbError::InvalidBinary("expected nested container"))?;
            rebuild_mut(child, rest, last, ctx, buf, child_depth)?;
            Ok(TAG_CONTAINER)
          } else {
            buf.extend_from_slice(item.data);
            Ok(item.tag)
          }
        })
      }
      _ => Err(JsonbError::InvalidBinary("expected container along path")),
    };
  }

  match cur.header() {
    (KIND_OBJECT, count) => {
      let mut pairs: Vec<(&str, Option<JsonbValRef<'_>>)> = Vec::with_capacity(count + 1);
      match cur.find_key_slot(count, last.as_bytes()) {
        Ok(hit) => {
          for idx in 0..count {
            let (key, val) = cur
              .object_pair(idx)
              .ok_or(JsonbError::InvalidBinary("truncated object pair"))?;
            pairs.push((key, (idx != hit).then_some(val)));
          }
        }
        Err(ins) => {
          for idx in 0..ins {
            let (key, val) = cur
              .object_pair(idx)
              .ok_or(JsonbError::InvalidBinary("truncated object pair"))?;
            pairs.push((key, Some(val)));
          }
          pairs.push((last, None));
          for idx in ins..count {
            let (key, val) = cur
              .object_pair(idx)
              .ok_or(JsonbError::InvalidBinary("truncated object pair"))?;
            pairs.push((key, Some(val)));
          }
        }
      }
      write_sorted_object_block_with_depth(
        pairs,
        out,
        depth,
        ctx.max_depth,
        |slot, buf, child_depth| match slot {
          Some(val) => {
            buf.extend_from_slice(val.data);
            Ok(val.tag)
          }
          None => Ok(
            write_embedded_jsonb_with_depth(ctx.patch, buf, child_depth, ctx.max_depth)?.as_u32(),
          ),
        },
      )
    }
    (KIND_ARRAY, count) => {
      let raw_idx =
        parse_array_index(last).ok_or(JsonbError::InvalidParameter("invalid array index"))?;
      let (new_len, patch_pos, replace_mode) = resolve_array_mutation(count, raw_idx, ctx.op);
      write_array_block_with_depth(
        new_len,
        out,
        depth,
        ctx.max_depth,
        |idx, buf, child_depth| {
          if idx == patch_pos {
            Ok(
              write_embedded_jsonb_with_depth(ctx.patch, buf, child_depth, ctx.max_depth)?.as_u32(),
            )
          } else {
            let src_idx = if replace_mode || idx < patch_pos {
              idx
            } else {
              idx - 1
            };
            let item = cur
              .entry(src_idx)
              .ok_or(JsonbError::InvalidBinary("truncated array entry"))?;
            buf.extend_from_slice(item.data);
            Ok(item.tag)
          }
        },
      )
    }
    _ => Err(JsonbError::InvalidBinary("expected container at leaf")),
  }
}

fn resolve_existing_index(len: usize, raw: i64) -> Option<usize> {
  let resolved = if raw < 0 {
    i64::try_from(len).ok()?.checked_add(raw)?
  } else {
    raw
  };
  usize::try_from(resolved).ok().filter(|&idx| idx < len)
}

fn resolve_array_mutation(len: usize, raw: i64, op: MutateOp) -> (usize, usize, bool) {
  let pos_in_bounds = |raw_idx: i64| -> Option<usize> {
    if raw_idx < 0 {
      let abs = usize::try_from(raw_idx.unsigned_abs()).ok()?;
      len.checked_sub(abs)
    } else {
      let idx = usize::try_from(raw_idx).ok()?;
      (idx < len).then_some(idx)
    }
  };
  match op {
    MutateOp::Set { .. } => match pos_in_bounds(raw) {
      Some(pos) => (len, pos, true),
      None if raw < 0 => (len + 1, 0, false),
      None => (len + 1, len, false),
    },
    MutateOp::Insert { insert_after } => {
      let at = match pos_in_bounds(raw) {
        Some(pos) if insert_after => pos + 1,
        Some(pos) => pos,
        None if raw < 0 => 0,
        None => len,
      };
      (len + 1, at, false)
    }
  }
}
