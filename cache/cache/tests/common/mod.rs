use hio_cache::{BlockKey, BlockKind};

pub fn mk_key(obj_id: u64, block_off: u64, block_len: u32) -> BlockKey {
  BlockKey {
    shard_id: 1,
    obj_id,
    block_off,
    block_len,
    block_kind: BlockKind::Data,
  }
}
