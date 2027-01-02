//! Exact structural decoder validation for binary canonical index expressions.

use core::str::from_utf8;

use super::{
  MAX_AST_DEPTH, TAG_ARRAY, TAG_AT_TIME_ZONE, TAG_BETWEEN, TAG_BINARY, TAG_CASE, TAG_CAST,
  TAG_COLLATE, TAG_COLUMN_REF, TAG_DEFAULT, TAG_EXISTS, TAG_FIELD, TAG_FUNC, TAG_IN_LIST,
  TAG_IN_SUBQUERY, TAG_IS_BOOL, TAG_IS_DISTINCT, TAG_IS_NULL, TAG_IS_PREDICATE, TAG_LIKE,
  TAG_LITERAL, TAG_NAMED_PARAM, TAG_PARAM, TAG_QUANTIFIED, TAG_ROW, TAG_SIMILAR, TAG_SUBQUERY,
  TAG_SUBSCRIPT, TAG_UNARY,
};

pub(super) fn read_u8(buf: &[u8], cursor: &mut usize) -> core::result::Result<u8, &'static str> {
  let byte = *buf
    .get(*cursor)
    .ok_or("truncated canonical index expression byte")?;
  *cursor += 1;
  Ok(byte)
}

pub(super) fn read_u16(buf: &[u8], cursor: &mut usize) -> core::result::Result<u16, &'static str> {
  let end = cursor
    .checked_add(2)
    .filter(|&end| end <= buf.len())
    .ok_or("truncated canonical index expression u16")?;
  let bytes: [u8; 2] = buf[*cursor..end]
    .try_into()
    .map_err(|_| "invalid canonical index expression u16")?;
  *cursor = end;
  Ok(u16::from_le_bytes(bytes))
}

pub(super) fn read_u32(buf: &[u8], cursor: &mut usize) -> core::result::Result<u32, &'static str> {
  let end = cursor
    .checked_add(4)
    .filter(|&end| end <= buf.len())
    .ok_or("truncated canonical index expression u32")?;
  let bytes: [u8; 4] = buf[*cursor..end]
    .try_into()
    .map_err(|_| "invalid canonical index expression u32")?;
  *cursor = end;
  Ok(u32::from_le_bytes(bytes))
}

pub(super) fn read_bytes<'a>(
  buf: &'a [u8],
  cursor: &mut usize,
) -> core::result::Result<&'a [u8], &'static str> {
  let len = usize::try_from(read_u32(buf, cursor)?)
    .map_err(|_| "canonical index expression slice length overflow")?;
  let end = cursor
    .checked_add(len)
    .filter(|&end| end <= buf.len())
    .ok_or("truncated canonical index expression byte slice")?;
  let slice = &buf[*cursor..end];
  *cursor = end;
  Ok(slice)
}

pub(super) fn read_str<'a>(
  buf: &'a [u8],
  cursor: &mut usize,
) -> core::result::Result<&'a str, &'static str> {
  let bytes = read_bytes(buf, cursor)?;
  from_utf8(bytes).map_err(|_| "non-UTF-8 string in canonical index expression")
}

pub(super) fn validate_expr_bytes(buf: &[u8]) -> core::result::Result<(), &'static str> {
  let mut cursor = 0_usize;
  validate_expr_node(buf, &mut cursor, 0)?;
  if cursor != buf.len() {
    return Err("trailing bytes in canonical index expression AST");
  }
  Ok(())
}

fn validate_ident_chain(buf: &[u8], cursor: &mut usize) -> core::result::Result<(), &'static str> {
  let count = read_u32(buf, cursor)?;
  for _ in 0..count {
    let _part = read_str(buf, cursor)?;
  }
  Ok(())
}

fn validate_opt_expr(
  buf: &[u8],
  cursor: &mut usize,
  depth: usize,
) -> core::result::Result<(), &'static str> {
  match read_u8(buf, cursor)? {
    0 => Ok(()),
    1 => validate_expr_node(buf, cursor, depth),
    _ => Err("invalid optional marker in canonical index expression"),
  }
}

fn validate_node_item(
  buf: &[u8],
  cursor: &mut usize,
  depth: usize,
) -> core::result::Result<(), &'static str> {
  if depth > MAX_AST_DEPTH {
    return Err("canonical index expression exceeds maximum depth");
  }
  match read_u8(buf, cursor)? {
    0 => validate_expr_node(buf, cursor, depth),
    1 => {
      let _name = read_str(buf, cursor)?;
      validate_expr_node(buf, cursor, depth)
    }
    2 | 7 => Ok(()),
    3 => {
      let _ident = read_str(buf, cursor)?;
      Ok(())
    }
    4 => {
      match read_u8(buf, cursor)? {
        1 => {
          let _type_id = read_u32(buf, cursor)?;
        }
        0 => validate_ident_chain(buf, cursor)?,
        _ => return Err("invalid type tag in canonical index expression"),
      }
      let _dim = read_u16(buf, cursor)?;
      let mod_cnt = read_u32(buf, cursor)?;
      for _ in 0..mod_cnt {
        validate_node_item(buf, cursor, depth + 1)?;
      }
      Ok(())
    }
    5 => {
      validate_expr_node(buf, cursor, depth)?;
      if read_u8(buf, cursor)? > 2 {
        return Err("invalid sort dir in canonical index expression");
      }
      if read_u8(buf, cursor)? > 2 {
        return Err("invalid null order in canonical index expression");
      }
      match read_u8(buf, cursor)? {
        0 => Ok(()),
        1 => {
          let _op = read_str(buf, cursor)?;
          Ok(())
        }
        _ => Err("invalid order marker in canonical index expression"),
      }
    }
    6 => {
      validate_expr_node(buf, cursor, depth)?;
      validate_expr_node(buf, cursor, depth)
    }
    _ => Err("invalid node item tag in canonical index expression"),
  }
}

fn validate_expr_node(
  buf: &[u8],
  cursor: &mut usize,
  depth: usize,
) -> core::result::Result<(), &'static str> {
  if depth > MAX_AST_DEPTH {
    return Err("canonical index expression exceeds maximum depth");
  }
  let next = depth + 1;
  match read_u8(buf, cursor)? {
    TAG_COLUMN_REF => {
      let count = read_u32(buf, cursor)?;
      for _ in 0..count {
        match read_u8(buf, cursor)? {
          0 => {
            let _ident = read_str(buf, cursor)?;
          }
          1 | 2 => {}
          _ => return Err("invalid column field tag in canonical index expression"),
        }
      }
      Ok(())
    }
    TAG_LITERAL => match read_u8(buf, cursor)? {
      1 | 2 => {
        let _text = read_str(buf, cursor)?;
        Ok(())
      }
      3 => {
        let _b = read_u8(buf, cursor)?;
        Ok(())
      }
      4 => Ok(()),
      _ => Err("invalid literal tag in canonical index expression"),
    },
    TAG_PARAM => {
      let _id = read_u32(buf, cursor)?;
      Ok(())
    }
    TAG_NAMED_PARAM => {
      let _name = read_str(buf, cursor)?;
      Ok(())
    }
    TAG_UNARY => {
      match read_u8(buf, cursor)? {
        0..=3 => {}
        4 => {
          let _op = read_str(buf, cursor)?;
        }
        _ => return Err("invalid unary op tag in canonical index expression"),
      }
      validate_expr_node(buf, cursor, next)
    }
    TAG_BINARY => {
      let _op = read_str(buf, cursor)?;
      validate_expr_node(buf, cursor, next)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_IS_NULL => {
      let _neg = read_u8(buf, cursor)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_IS_BOOL => {
      let _val = read_u8(buf, cursor)?;
      let _neg = read_u8(buf, cursor)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_IS_DISTINCT => {
      let _neg = read_u8(buf, cursor)?;
      validate_expr_node(buf, cursor, next)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_BETWEEN => {
      let _neg = read_u8(buf, cursor)?;
      let _sym = read_u8(buf, cursor)?;
      validate_expr_node(buf, cursor, next)?;
      validate_expr_node(buf, cursor, next)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_IN_LIST => {
      let _neg = read_u8(buf, cursor)?;
      validate_expr_node(buf, cursor, next)?;
      let cnt = read_u32(buf, cursor)?;
      for _ in 0..cnt {
        validate_node_item(buf, cursor, next)?;
      }
      Ok(())
    }
    TAG_IS_PREDICATE => {
      let _neg = read_u8(buf, cursor)?;
      let _kind = read_str(buf, cursor)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_QUANTIFIED => {
      let _all = read_u8(buf, cursor)?;
      let _neg = read_u8(buf, cursor)?;
      let _op = read_str(buf, cursor)?;
      validate_expr_node(buf, cursor, next)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_LIKE => {
      let _neg = read_u8(buf, cursor)?;
      let _ci = read_u8(buf, cursor)?;
      validate_expr_node(buf, cursor, next)?;
      validate_expr_node(buf, cursor, next)?;
      validate_opt_expr(buf, cursor, next)
    }
    TAG_SIMILAR => {
      let _neg = read_u8(buf, cursor)?;
      validate_expr_node(buf, cursor, next)?;
      validate_expr_node(buf, cursor, next)?;
      validate_opt_expr(buf, cursor, next)
    }
    TAG_CAST => {
      validate_node_item(buf, cursor, next)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_SUBSCRIPT => {
      let _slice = read_u8(buf, cursor)?;
      validate_expr_node(buf, cursor, next)?;
      validate_opt_expr(buf, cursor, next)?;
      validate_opt_expr(buf, cursor, next)
    }
    TAG_FIELD => {
      let _star = read_u8(buf, cursor)?;
      let _field = read_str(buf, cursor)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_FUNC => {
      validate_ident_chain(buf, cursor)?;
      let _dist = read_u8(buf, cursor)?;
      let _var = read_u8(buf, cursor)?;
      match read_u8(buf, cursor)? {
        0 => {}
        1 => {
          let _fmt = read_u8(buf, cursor)?;
          let _enc = read_u8(buf, cursor)?;
          let _uniq = read_u8(buf, cursor)?;
        }
        _ => return Err("invalid json option marker in canonical index expression"),
      }
      let arg_cnt = read_u32(buf, cursor)?;
      for _ in 0..arg_cnt {
        validate_node_item(buf, cursor, next)?;
      }
      let order_cnt = read_u32(buf, cursor)?;
      for _ in 0..order_cnt {
        validate_node_item(buf, cursor, next)?;
      }
      validate_opt_expr(buf, cursor, next)?;
      let _over = read_u8(buf, cursor)?;
      Ok(())
    }
    TAG_CASE => {
      validate_opt_expr(buf, cursor, next)?;
      let arm_cnt = read_u32(buf, cursor)?;
      for _ in 0..arm_cnt {
        validate_node_item(buf, cursor, next)?;
      }
      validate_opt_expr(buf, cursor, next)
    }
    TAG_ARRAY => {
      let _has_q = read_u8(buf, cursor)?;
      let cnt = read_u32(buf, cursor)?;
      for _ in 0..cnt {
        validate_node_item(buf, cursor, next)?;
      }
      Ok(())
    }
    TAG_ROW => {
      let cnt = read_u32(buf, cursor)?;
      for _ in 0..cnt {
        validate_node_item(buf, cursor, next)?;
      }
      Ok(())
    }
    TAG_COLLATE => {
      validate_ident_chain(buf, cursor)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_AT_TIME_ZONE => {
      validate_expr_node(buf, cursor, next)?;
      validate_opt_expr(buf, cursor, next)
    }
    TAG_DEFAULT => Ok(()),
    TAG_IN_SUBQUERY => {
      let _neg = read_u8(buf, cursor)?;
      let _q = read_u32(buf, cursor)?;
      validate_expr_node(buf, cursor, next)
    }
    TAG_SUBQUERY => {
      let _q = read_u32(buf, cursor)?;
      Ok(())
    }
    TAG_EXISTS => {
      let _neg = read_u8(buf, cursor)?;
      let _q = read_u32(buf, cursor)?;
      Ok(())
    }
    _ => Err("unknown AST node tag in canonical index expression"),
  }
}
