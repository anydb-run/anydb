//! `BITOP` over unified string chunks.
//!
//! Because a bitmap is a string, sources may be written by `SET` and a result
//! may be read by `GET`. Chunks are combined one at a time, so a 512 MiB result
//! streams through a single 64 KiB scratch buffer per source instead of loading
//! every source in full. Sources are read before the destination is replaced,
//! so `BITOP ... dst dst other` keeps working.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  bitmap::BitOp,
  key::{STRING_CHUNK_BYTES, chunk_key},
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE},
  store::View,
};

/// One source of a `BITOP` combination.
struct Source {
  /// Logical byte length.
  len: usize,
  /// Decoded value of an inline source, or `None` for a chunked source.
  inline: Option<Vec<u8>>,
  /// Container version owning the chunk rows.
  version: u64,
  /// Whether the source is stored as chunk rows.
  chunked: bool,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `BITOP`: combines sources into `dst` and returns its byte length.
  pub async fn bit_op(&self, op: BitOp, dst: &[u8], src_li: &[Vec<u8>]) -> Result<u64> {
    self.bit_op_with_hook(op, dst, src_li, &NoHook).await
  }

  /// `BITOP` with a secondary-index hook running in the same transaction.
  pub async fn bit_op_with_hook<H, E>(
    &self,
    op: BitOp,
    dst: &[u8],
    src_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if src_li.is_empty() || (op == BitOp::Not && src_li.len() != 1) {
      return Err(Error::BadOption.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let dst_meta = self
      .string_load_dst_view(&view, dst, &mut mutation_li)
      .await?;
    let mut src_plan_li = Vec::with_capacity(src_li.len());
    let mut max_len = 0_usize;
    for src in src_li {
      let meta = self.string_load_view(&view, src, &mut mutation_li).await?;
      let Some(meta) = meta else {
        src_plan_li.push(Source {
          len: 0,
          inline: Some(Vec::new()),
          version: 0,
          chunked: false,
        });
        continue;
      };
      let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
      max_len = max_len.max(len);
      let chunked = meta.encoding_tag() == STRING_ENC_CHUNKED;
      let inline = if chunked {
        None
      } else {
        Some(self.read_value_view(&view, &meta).await?)
      };
      src_plan_li.push(Source {
        len,
        inline,
        version: meta.version,
        chunked,
      });
    }
    if max_len == 0 {
      if let Some(meta) = &dst_meta {
        self.push_drop(dst, meta, &mut mutation_li)?;
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &[dst], hook)
        .await?;
      return Ok(0);
    }
    let version = self.next_version(&txn, dst_meta.as_ref()).await?;
    let total_chunk = max_len.div_ceil(STRING_CHUNK_BYTES);
    for chunk_idx in 0..total_chunk {
      let chunk_idx_u32 = u32::try_from(chunk_idx).map_err(|_| Error::TooLarge)?;
      let key_li: Vec<Vec<u8>> = src_plan_li
        .iter()
        .filter(|src| src.chunked && chunk_idx * STRING_CHUNK_BYTES < src.len)
        .map(|src| {
          chunk_key(
            self.tenant_id,
            self.phys_db_id.get(),
            src.version,
            chunk_idx_u32,
          )
        })
        .collect();
      let value_li = if key_li.is_empty() {
        Vec::new()
      } else {
        self.view_get_li(&view, key_li).await?
      };
      let mut fetched = value_li.into_iter();
      let chunk_len = (max_len - chunk_idx * STRING_CHUNK_BYTES).min(STRING_CHUNK_BYTES);
      let mut out = vec![if op == BitOp::And { 0xFF_u8 } else { 0 }; chunk_len];
      for src in &src_plan_li {
        let bytes: Vec<u8> = if src.chunked {
          if chunk_idx * STRING_CHUNK_BYTES < src.len {
            let expected = (src.len - chunk_idx * STRING_CHUNK_BYTES).min(STRING_CHUNK_BYTES);
            match fetched.next().flatten() {
              Some(raw) => {
                if raw.len() != expected {
                  return Err(Error::CorruptChunk.into());
                }
                raw
              }
              None => vec![0_u8; expected],
            }
          } else {
            Vec::new()
          }
        } else {
          let value = src.inline.as_deref().unwrap_or_default();
          let start = chunk_idx * STRING_CHUNK_BYTES;
          value.get(start..).unwrap_or_default().to_vec()
        };
        for (pos, byte) in out.iter_mut().enumerate() {
          let src_byte = bytes.get(pos).copied().unwrap_or(0);
          match op {
            BitOp::And => *byte &= src_byte,
            BitOp::Or => *byte |= src_byte,
            BitOp::Xor => *byte ^= src_byte,
            BitOp::Not => *byte = !src_byte,
          }
        }
      }
      if total_chunk == 1 {
        let next = ValkeyMeta {
          kind: ValkeyType::String,
          version,
          expire_at_ms: 0,
          encoding: STRING_ENC_INLINE,
          len_mode: 0,
          exact_len: i64::try_from(max_len).map_err(|_| Error::TooLarge)?,
          ext_header: out,
        };
        self.push_meta(dst, &next, &mut mutation_li)?;
      } else {
        let row_key = chunk_key(
          self.tenant_id,
          self.phys_db_id.get(),
          version,
          chunk_idx_u32,
        );
        if out.iter().all(|byte| *byte == 0) {
          mutation_li.push(MutationEntry::delete(&row_key));
        } else {
          mutation_li.push(MutationEntry::put(&row_key, &out));
        }
      }
    }
    if total_chunk > 1 {
      let next = ValkeyMeta {
        kind: ValkeyType::String,
        version,
        expire_at_ms: 0,
        encoding: STRING_ENC_CHUNKED,
        len_mode: 0,
        exact_len: i64::try_from(max_len).map_err(|_| Error::TooLarge)?,
        ext_header: Vec::new(),
      };
      self.push_meta(dst, &next, &mut mutation_li)?;
    }
    if let Some(meta) = &dst_meta {
      self.push_gc(meta, &mut mutation_li)?;
    }
    self
      .finish_txn_with_hook(txn, mutation_li, &[dst], hook)
      .await?;
    Ok(u64::try_from(max_len).map_err(|_| Error::TooLarge)?)
  }
}
