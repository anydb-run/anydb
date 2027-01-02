//! Atomic list transfer and multi-key pop commands (`LMOVE`, `LMPOP`, `RPOPLPUSH`).

use anydb_spi_kv::KvStore;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  Batch, Failure, INTEGER, Result, SYNTAX, TAG_LIST,
  inline_pack::try_encode_inline_list,
  inline_state::ListState,
  key,
  list::{ListHead, chunk_key, encode_chunk, fresh_list_head, remaining_payload_bytes},
  number, pack_tag,
};
use crate::Access;

const NUMKEYS_POSITIVE: Failure = Failure::Command("ERR numkeys should be greater than 0");
const NUMKEYS_EXCEEDS_ARGS: Failure =
  Failure::Command("ERR Number of keys can't be greater than number of args");
const COUNT_POSITIVE: Failure = Failure::Command("ERR count should be greater than 0");

/// List transfer and multi-key pop commands dispatched through `Batch`.
#[derive(Clone, Copy)]
pub(super) enum ListMoveCmd {
  Lmove,
  Lmpop,
  Rpoplpush,
}

#[derive(Clone, Copy)]
struct MoveDir {
  from_left: bool,
  to_left: bool,
}

#[derive(Clone, Copy)]
struct LmpopOpts {
  key_end: usize,
  left: bool,
  count: u64,
}

fn parse_dir(raw: &[u8]) -> Result<bool> {
  if raw.eq_ignore_ascii_case(b"LEFT") {
    Ok(true)
  } else if raw.eq_ignore_ascii_case(b"RIGHT") {
    Ok(false)
  } else {
    Err(SYNTAX)
  }
}

fn parse_lmpop_opts(args: &[CmdArg<'_>]) -> Result<LmpopOpts> {
  let numkeys = number::<i64>(args.first().ok_or(SYNTAX)?.as_bytes())?;
  if numkeys <= 0 {
    return Err(NUMKEYS_POSITIVE);
  }
  let remaining = i64::try_from(args.len().saturating_sub(1)).map_err(|_| INTEGER)?;
  if numkeys > remaining {
    return Err(NUMKEYS_EXCEEDS_ARGS);
  }
  let numkeys_usize = usize::try_from(numkeys).map_err(|_| NUMKEYS_EXCEEDS_ARGS)?;
  let key_end = 1_usize.checked_add(numkeys_usize).ok_or(SYNTAX)?;
  let left = parse_dir(args.get(key_end).ok_or(SYNTAX)?.as_bytes())?;
  let count = match &args[key_end + 1..] {
    [] => 1_u64,
    [opt, val] if opt.as_bytes().eq_ignore_ascii_case(b"COUNT") => {
      let n = number::<i64>(val.as_bytes())?;
      if n <= 0 {
        return Err(COUNT_POSITIVE);
      }
      u64::try_from(n).map_err(|_| INTEGER)?
    }
    _ => return Err(SYNTAX),
  };
  Ok(LmpopOpts {
    key_end,
    left,
    count,
  })
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `LMOVE`, `LMPOP`, and `RPOPLPUSH` atomically inside this transaction.
  pub(super) async fn list_move_cmd(
    &mut self,
    access: &Access,
    cmd: ListMoveCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    match cmd {
      ListMoveCmd::Lmove => self.lmove_cmd(access, args).await,
      ListMoveCmd::Lmpop => self.lmpop_cmd(access, args).await,
      ListMoveCmd::Rpoplpush => self.rpoplpush_cmd(access, args).await,
    }
  }

  async fn lmove_cmd(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [src, dst, from, to] = args else {
      return Err(SYNTAX);
    };
    let dir = MoveDir {
      from_left: parse_dir(from.as_bytes())?,
      to_left: parse_dir(to.as_bytes())?,
    };
    self
      .lmove_inner(access, src.as_bytes(), dst.as_bytes(), dir)
      .await
  }

  async fn rpoplpush_cmd(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [src, dst] = args else {
      return Err(SYNTAX);
    };
    let dir = MoveDir {
      from_left: false,
      to_left: true,
    };
    self
      .lmove_inner(access, src.as_bytes(), dst.as_bytes(), dir)
      .await
  }

  async fn lmove_inner(
    &mut self,
    access: &Access,
    src_raw: &[u8],
    dst_raw: &[u8],
    dir: MoveDir,
  ) -> Result<Reply> {
    access.check(src_raw, true)?;
    access.check(dst_raw, true)?;
    let src_k = key(self.head, src_raw);
    let Some(src_state) = self.load_list_state(&src_k).await? else {
      return Ok(Reply::NullBulk);
    };
    if src_raw == dst_raw {
      return self.rotate_self(src_k, src_state, dir).await;
    }
    let dst_k = key(self.head, dst_raw);
    // Validate destination type before mutating source.
    let dst_state = self.load_list_state(&dst_k).await?;
    let item = match src_state {
      ListState::Inline { expiry, mut items } => {
        let item = if dir.from_left {
          if items.is_empty() {
            return Err(Failure::Storage);
          }
          items.remove(0)
        } else {
          items.pop().ok_or(Failure::Storage)?
        };
        self.save_list_items(src_k, expiry, items)?;
        item
      }
      ListState::Outline(mut src_head) => {
        let mut popped = self
          .pop_chunks(&src_k, &mut src_head, dir.from_left, 1)
          .await?;
        let item = popped.pop().ok_or(Failure::Storage)?;
        if src_head.len == 0 {
          self.delete_main_key(src_k, src_head.expiry)?;
        } else {
          self.put_list_head(src_k, &src_head)?;
        }
        item
      }
    };
    match dst_state {
      None => {
        if let Some(encoded) = try_encode_inline_list(1, [item.as_slice()])? {
          self.put(dst_k, pack_tag(TAG_LIST, &encoded, 0))?;
        } else {
          let mut dst_head = fresh_list_head(0, self.next_instance_id()?);
          if dir.to_left {
            self.push_chunks_left(&dst_k, &mut dst_head, None, [item.as_slice()])?;
          } else {
            self.push_chunks_right(&dst_k, &mut dst_head, None, [item.as_slice()])?;
          }
          self.put_list_head(dst_k, &dst_head)?;
        }
      }
      Some(ListState::Inline { expiry, mut items }) => {
        if dir.to_left {
          items.insert(0, item.clone());
        } else {
          items.push(item.clone());
        }
        self.save_list_items(dst_k, expiry, items)?;
      }
      Some(ListState::Outline(mut dst_head)) => {
        let idx = if dir.to_left {
          dst_head.head_chunk
        } else {
          dst_head.tail_chunk
        };
        let dst_chunk = self.load_list_chunk(&dst_k, dst_head.instance, idx).await?;
        if dir.to_left {
          self.push_chunks_left(&dst_k, &mut dst_head, Some(dst_chunk), [item.as_slice()])?;
        } else {
          self.push_chunks_right(&dst_k, &mut dst_head, Some(dst_chunk), [item.as_slice()])?;
        }
        self.put_list_head(dst_k, &dst_head)?;
      }
    }
    Ok(Reply::Bulk(item))
  }

  async fn rotate_self(&mut self, k: Vec<u8>, state: ListState, dir: MoveDir) -> Result<Reply> {
    match state {
      ListState::Inline { expiry, mut items } => {
        if items.is_empty() {
          return Err(Failure::Storage);
        }
        if dir.from_left == dir.to_left || items.len() == 1 {
          let item = if dir.from_left {
            items[0].clone()
          } else {
            items[items.len() - 1].clone()
          };
          return Ok(Reply::Bulk(item));
        }
        let item = if dir.from_left {
          items.rotate_left(1);
          items.last().cloned().ok_or(Failure::Storage)?
        } else {
          items.rotate_right(1);
          items.first().cloned().ok_or(Failure::Storage)?
        };
        self.save_list_items(k, expiry, items)?;
        Ok(Reply::Bulk(item))
      }
      ListState::Outline(head) => self.rotate_self_outline(k, head, dir).await,
    }
  }

  async fn rotate_self_outline(
    &mut self,
    k: Vec<u8>,
    mut head: ListHead,
    dir: MoveDir,
  ) -> Result<Reply> {
    if dir.from_left == dir.to_left || head.len == 1 {
      let idx = if dir.from_left {
        head.head_chunk
      } else {
        head.tail_chunk
      };
      let (items, _) = self.load_list_chunk(&k, head.instance, idx).await?;
      let item = if dir.from_left {
        items.into_iter().next().ok_or(Failure::Storage)?
      } else {
        items.into_iter().next_back().ok_or(Failure::Storage)?
      };
      return Ok(Reply::Bulk(item));
    }
    if head.head_chunk == head.tail_chunk {
      let idx = head.head_chunk;
      let (mut items, payload_bytes) = self.load_list_chunk(&k, head.instance, idx).await?;
      if items.len() < 2 || items.len() as u64 != head.len {
        return Err(Failure::Storage);
      }
      let item = if dir.from_left {
        items.rotate_left(1);
        items.last().cloned().ok_or(Failure::Storage)?
      } else {
        items.rotate_right(1);
        items.first().cloned().ok_or(Failure::Storage)?
      };
      let encoded = encode_chunk(items.len(), payload_bytes, items.iter().map(Vec::as_slice))?;
      self.put(chunk_key(&k, head.instance, idx), encoded)?;
      return Ok(Reply::Bulk(item));
    }
    let item = self.rotate_multi_chunk(k, &mut head, dir).await?;
    Ok(Reply::Bulk(item))
  }

  async fn rotate_multi_chunk(
    &mut self,
    k: Vec<u8>,
    head: &mut ListHead,
    dir: MoveDir,
  ) -> Result<Vec<u8>> {
    let from_idx = if dir.from_left {
      head.head_chunk
    } else {
      head.tail_chunk
    };
    let dst_idx = if dir.to_left {
      head.head_chunk
    } else {
      head.tail_chunk
    };
    if from_idx == dst_idx {
      return Err(Failure::Storage);
    }
    // Load both distinct boundary chunks before writing to avoid read-your-writes reliance.
    let (from_items, _) = self.load_list_chunk(&k, head.instance, from_idx).await?;
    let dst_data = self.load_list_chunk(&k, head.instance, dst_idx).await?;
    let item = self.pop_one_from_loaded(&k, head, dir.from_left, (from_idx, from_items))?;
    if dir.to_left {
      self.push_chunks_left(&k, head, Some(dst_data), [item.as_slice()])?;
    } else {
      self.push_chunks_right(&k, head, Some(dst_data), [item.as_slice()])?;
    }
    self.put_list_head(k, head)?;
    Ok(item)
  }

  fn pop_one_from_loaded(
    &mut self,
    k: &[u8],
    head: &mut ListHead,
    from_left: bool,
    loaded: (u64, Vec<Vec<u8>>),
  ) -> Result<Vec<u8>> {
    let (idx, mut items) = loaded;
    if items.is_empty() {
      return Err(Failure::Storage);
    }
    let key = chunk_key(k, head.instance, idx);
    let item = if from_left {
      items.remove(0)
    } else {
      items.pop().ok_or(Failure::Storage)?
    };
    if items.is_empty() {
      self.delete(key)?;
      if from_left {
        head.head_chunk = head.head_chunk.checked_add(1).ok_or(Failure::Storage)?;
      } else {
        head.tail_chunk = head.tail_chunk.checked_sub(1).ok_or(Failure::Storage)?;
      }
    } else {
      let payload_bytes = remaining_payload_bytes(&items)?;
      let encoded = encode_chunk(items.len(), payload_bytes, items.iter().map(Vec::as_slice))?;
      self.put(key, encoded)?;
    }
    head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
    Ok(item)
  }

  async fn lmpop_cmd(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let opts = parse_lmpop_opts(args)?;
    let key_args = &args[1..opts.key_end];
    for arg in key_args {
      access.check(arg.as_bytes(), true)?;
    }
    for arg in key_args {
      let raw_key = arg.as_bytes();
      let k = key(self.head, raw_key);
      match self.load_list_state(&k).await? {
        None => continue,
        Some(ListState::Inline { expiry, mut items }) => {
          let take =
            usize::try_from(opts.count.min(items.len() as u64)).map_err(|_| Failure::Storage)?;
          let popped: Vec<Reply> = if opts.left {
            items.drain(..take).map(Reply::Bulk).collect()
          } else {
            let split_at = items.len() - take;
            items.drain(split_at..).rev().map(Reply::Bulk).collect()
          };
          self.save_list_items(k, expiry, items)?;
          return Ok(Reply::Array(vec![
            Reply::Bulk(raw_key.to_vec()),
            Reply::Array(popped),
          ]));
        }
        Some(ListState::Outline(mut head)) => {
          let want = opts.count.min(head.len);
          let popped = self.pop_chunks(&k, &mut head, opts.left, want).await?;
          if head.len == 0 {
            self.delete_main_key(k, head.expiry)?;
          } else {
            self.put_list_head(k, &head)?;
          }
          return Ok(Reply::Array(vec![
            Reply::Bulk(raw_key.to_vec()),
            Reply::Array(popped.into_iter().map(Reply::Bulk).collect()),
          ]));
        }
      }
    }
    Ok(Reply::NullArray)
  }
}
