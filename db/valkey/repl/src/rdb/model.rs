//! Snapshot row model streamed into the RDB encoder.

use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::error::{Error, Result};

/// One hash field with its optional absolute deadline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashField {
  /// Raw field bytes.
  pub field: Vec<u8>,
  /// Raw field value.
  pub value: Vec<u8>,
  /// Absolute Unix-millisecond deadline; `None` means persistent.
  pub expire_at_ms: Option<u64>,
}

/// One sorted-set member and its score.
#[derive(Debug, Clone, PartialEq)]
pub struct ZSetItem {
  /// Raw member bytes.
  pub member: Vec<u8>,
  /// Member score.
  pub score: f64,
}

/// 128-bit stream entry identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct StreamId {
  /// Millisecond component.
  pub ms: u64,
  /// Sequence component.
  pub seq: u64,
}

/// Fixed-width zero-copy wire form of one stream identifier.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct StreamIdWire {
  ms: U64,
  seq: U64,
}

impl StreamId {
  /// Builds one identifier.
  #[inline]
  #[must_use]
  pub const fn new(ms: u64, seq: u64) -> Self {
    Self { ms, seq }
  }

  /// Serializes the identifier as two big-endian 64-bit words.
  #[must_use]
  pub fn to_wire(self) -> [u8; 16] {
    let wire = StreamIdWire {
      ms: U64::new(self.ms),
      seq: U64::new(self.seq),
    };
    let mut out = [0_u8; 16];
    out.copy_from_slice(wire.as_bytes());
    out
  }

  /// Decodes one exactly 16-byte big-endian identifier.
  pub(crate) fn from_wire(raw: &[u8]) -> Result<Self> {
    let (wire, rest) = StreamIdWire::ref_from_prefix(raw).map_err(|_| Error::Corrupt)?;
    if !rest.is_empty() {
      return Err(Error::Corrupt);
    }
    Ok(Self {
      ms: wire.ms.get(),
      seq: wire.seq.get(),
    })
  }
}

/// One raw listpack blob of a stream radix tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamListpack {
  /// 16-byte radix-tree key holding the first entry identifier.
  pub id: [u8; 16],
  /// Opaque listpack bytes.
  pub body: Vec<u8>,
}

/// One pending stream entry with its delivery metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamPending {
  /// Entry identifier.
  pub id: StreamId,
  /// Last delivery Unix-millisecond timestamp.
  pub delivery_time_ms: u64,
  /// Delivery attempt count.
  pub delivery_count: u64,
}

/// One stream consumer and the identifiers it owns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamConsumer {
  /// Consumer name.
  pub name: Vec<u8>,
  /// Last interaction Unix-millisecond timestamp.
  pub seen_time_ms: u64,
  /// Last successful read Unix-millisecond timestamp.
  pub active_time_ms: u64,
  /// Identifiers pending for this consumer.
  pub pel_id_li: Vec<StreamId>,
}

/// One stream consumer group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamGroup {
  /// Group name.
  pub name: Vec<u8>,
  /// Last delivered identifier.
  pub last_id: StreamId,
  /// Logical read counter.
  pub entries_read: u64,
  /// Group-level pending entries.
  pub pending_li: Vec<StreamPending>,
  /// Consumers attached to the group.
  pub consumer_li: Vec<StreamConsumer>,
}

/// Complete body of one stream container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRecord {
  /// Raw listpack blobs ordered by identifier.
  pub listpack_li: Vec<StreamListpack>,
  /// Live entry count.
  pub length: u64,
  /// Last generated identifier.
  pub last_id: StreamId,
  /// First live identifier.
  pub first_id: StreamId,
  /// Largest tombstone identifier.
  pub max_deleted_id: StreamId,
  /// Number of entries ever added.
  pub entries_added: u64,
  /// Consumer groups.
  pub group_li: Vec<StreamGroup>,
}

/// One `(field, value)` pair stored under a path-hash path.
pub type FieldPair = (Vec<u8>, Vec<u8>);

/// One path group inside a Valkey 9.2 path-hash container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathHashPath {
  /// Logical path bytes.
  pub path: Vec<u8>,
  /// Ordered `(field, value)` pairs stored under `path`.
  pub field_li: Vec<FieldPair>,
}

/// Body of one snapshot key.
#[derive(Debug, Clone, PartialEq)]
pub enum SnapshotValue {
  /// String value.
  String(Vec<u8>),
  /// Hash fields.
  Hash(Vec<HashField>),
  /// Set members.
  Set(Vec<Vec<u8>>),
  /// Sorted-set members.
  ZSet(Vec<ZSetItem>),
  /// List elements in list order.
  List(Vec<Vec<u8>>),
  /// Stream body, boxed because it dwarfs every other variant.
  Stream(Box<StreamRecord>),
  /// Valkey 9.2 path-hash paths and their field/value pairs.
  PathHash(Vec<PathHashPath>),
}

/// One key of a consistent MVCC snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct SnapshotEntry {
  /// Valkey database number.
  pub db_id: u64,
  /// User key bytes.
  pub key: Vec<u8>,
  /// Absolute Unix-millisecond deadline; `None` means persistent.
  pub expire_at_ms: Option<u64>,
  /// Container body.
  pub value: SnapshotValue,
}
