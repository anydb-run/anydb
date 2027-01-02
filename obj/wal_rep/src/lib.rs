//! Multi-replica quorum object channel for high-frequency WAL and Manifest files.

#![forbid(unsafe_code)]

mod gc;
mod ops;
mod page;
mod quorum;
mod record;
mod replica;
mod slot;
mod stream_page;

use anydb_spi_obj::{ObjErr, ObjKey, ObjResult, ObjStore};
pub use gc::{WalGcCfg, WalGcStats};
pub(crate) use hio_ctrl::pin_inline_slots;
use ihash::hash128;
pub use record::{INLINE_META_MAX, WriteVer};
use record::{RecordKind, blob_key, meta_key, unary_etag};
pub use replica::{ReplicaNode, WalRepStore};
use slot::read_slot_on;

/// Slot codecs and compact version-bound blob key helpers shared with replica recovery tools.
pub mod wire {
  pub use crate::record::{
    BLOB_PREFIX, RecordKind, SlotState, StateEntry, blob_key, blob_key_str, parse_blob_key,
    unary_etag,
  };
}

/// Local evidence for a small metadata object, never a quorum decision.
#[derive(Debug, PartialEq, Eq)]
pub enum ReplicaProbe {
  /// Only the metadata slot is absent. Orphan blobs and other keys may exist.
  Empty,
  /// One live, committed slot and its verified, version-bound payload.
  Committed {
    /// Compare the entire stamp across replicas, including the writer and attempt.
    ver: WriteVer,
    /// Compare the bytes as well before accepting a common version.
    data: Vec<u8>,
  },
  /// A prepare, tombstone, cleared slot, or missing payload precludes a vote.
  Unresolved,
}

/// Reads one physical replica of a key written with [`ObjStore::put`].
///
/// Pass the underlying store, never a repairing [`WalRepStore`]. This performs
/// only local gets, without resolving prepares, repairing replicas or fencing.
/// Streamed objects use a different, chunk-dependent ETag and are unsupported.
/// Read and integrity errors propagate. A missing slot alone cannot prove a
/// fresh volume or authorize initialization.
pub async fn probe_replica<B: ObjStore>(store: &B, key: &ObjKey) -> ObjResult<ReplicaProbe> {
  let Some(slot) = read_slot_on(store, &meta_key(key)?).await? else {
    return Ok(ReplicaProbe::Empty);
  };
  let (Some(entry), None) = (slot.state.committed, slot.state.prepared) else {
    return Ok(ReplicaProbe::Unresolved);
  };
  if entry.kind == RecordKind::Tombstone {
    return Ok(ReplicaProbe::Unresolved);
  }
  let ver = entry.ver;
  if ver.seq == 0 || ver.writer_id == 0 {
    return Err(ObjErr::Protocol("invalid committed replica version".into()));
  }
  let data = if let Some(inline) = slot.state.committed_data {
    inline
  } else {
    let data = match store.get(&blob_key(key, ver)?).await {
      Ok(obj) => obj.data,
      Err(ObjErr::NotFound) => return Ok(ReplicaProbe::Unresolved),
      Err(err) => return Err(err),
    };
    if data.len() as u64 != entry.size_byte {
      return Err(ObjErr::Protocol("replica payload size mismatch".into()));
    }
    entry.checksum.verify(&data)?;
    data
  };
  if unary_etag(&data, ver.seq) != entry.etag {
    return Err(ObjErr::Protocol("replica unary ETag mismatch".into()));
  }
  if let Some(want_digest) = slot.committed_digest {
    let actual_digest = hash128(&data).to_le_bytes();
    if actual_digest != want_digest {
      return Err(ObjErr::Corrupt {
        expected: u32::from_le_bytes([
          want_digest[0],
          want_digest[1],
          want_digest[2],
          want_digest[3],
        ]),
        actual: u32::from_le_bytes([
          actual_digest[0],
          actual_digest[1],
          actual_digest[2],
          actual_digest[3],
        ]),
      });
    }
  }
  Ok(ReplicaProbe::Committed { ver, data })
}
