//! Streaming replication frames and the `pgoutput` logical decoding codec.
//!
//! A logical replication connection exchanges `CopyData` frames after
//! `START_REPLICATION`. The payload inside one `CopyData` frame starts with a
//! one-byte replication tag ([`ReplMsg`]); the server's `XLogData` payload is
//! itself a `pgoutput` message ([`PgOutputMsg`]) whose layout depends on the
//! negotiated `proto_version` 1 through 4.
//!
//! Every decoder borrows strings and column bytes directly from the received
//! frame, and every count is validated before a vector is allocated.

use core::{fmt, str::FromStr};

/// Microseconds between the Unix epoch and the PostgreSQL epoch (2000-01-01).
pub use crate::value::PG_EPOCH_UNIX_MICRO;
use crate::{
  buf::{Reader, check_field_count, nullable_len, write},
  error::{ProtoError, Result},
  limit::MAX_FIELD_COUNT,
};

/// `Relation` column flag: the column is part of the replica identity key.
pub const COLUMN_FLAG_PART_OF_KEY: u8 = 0x01;

/// A PostgreSQL log sequence number.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PgLsn(pub u64);

impl PgLsn {
  /// Wraps a raw LSN.
  #[inline]
  pub const fn new(raw: u64) -> Self {
    Self(raw)
  }

  /// Raw 64-bit LSN.
  #[inline]
  pub const fn as_u64(self) -> u64 {
    self.0
  }
}

impl fmt::Display for PgLsn {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{:X}/{:08X}", self.0 >> 32, self.0 as u32)
  }
}

impl FromStr for PgLsn {
  type Err = ProtoError;

  fn from_str(text: &str) -> Result<Self> {
    let (hi, lo) = text.split_once('/').ok_or(ProtoError::BadValue("pg lsn"))?;
    if hi.is_empty() || lo.is_empty() || hi.len() > 8 || lo.len() > 8 {
      return Err(ProtoError::BadValue("pg lsn"));
    }
    let hi = u32::from_str_radix(hi, 16).map_err(|_| ProtoError::BadValue("pg lsn"))?;
    let lo = u32::from_str_radix(lo, 16).map_err(|_| ProtoError::BadValue("pg lsn"))?;
    Ok(Self((u64::from(hi) << 32) | u64::from(lo)))
  }
}

/// One frame on the `CopyBoth` replication stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplMsg<'a> {
  /// WAL data from the publisher (`'w'`).
  XLogData {
    /// First WAL position covered by the payload.
    wal_start: u64,
    /// End WAL position after the payload.
    wal_end: u64,
    /// Send time in microseconds since the PostgreSQL epoch.
    send_time: i64,
    /// `pgoutput` message bytes.
    data: &'a [u8],
  },
  /// Publisher heartbeat (`'k'`).
  PrimaryKeepalive {
    /// Current end WAL position.
    wal_end: u64,
    /// Send time in microseconds since the PostgreSQL epoch.
    send_time: i64,
    /// Whether the subscriber should answer immediately.
    reply_requested: bool,
  },
  /// Subscriber progress report (`'r'`).
  StandbyStatusUpdate {
    /// WAL written locally.
    write_lsn: u64,
    /// WAL flushed locally.
    flush_lsn: u64,
    /// WAL applied locally.
    apply_lsn: u64,
    /// Send time in microseconds since the PostgreSQL epoch.
    reply_time: i64,
    /// Whether the subscriber wants an immediate heartbeat.
    reply_requested: bool,
  },
  /// Subscriber hot-standby feedback (`'h'`).
  HotStandbyFeedback {
    /// Send time in microseconds since the PostgreSQL epoch.
    send_time: i64,
    /// Oldest running transaction.
    xmin: u32,
    /// Epoch of `xmin`.
    xmin_epoch: u32,
    /// Oldest catalog transaction.
    catalog_xmin: u32,
    /// Epoch of `catalog_xmin`.
    catalog_xmin_epoch: u32,
  },
}

impl<'a> ReplMsg<'a> {
  /// Decodes one replication frame from the payload of a `CopyData` message.
  pub fn parse(raw: &'a [u8]) -> Result<Self> {
    let mut r = Reader::new(raw);
    let tag = r.u8()?;
    let message = match tag {
      b'w' => Self::XLogData {
        wal_start: r.u64()?,
        wal_end: r.u64()?,
        send_time: r.i64()?,
        data: r.take(r.remaining())?,
      },
      b'k' => Self::PrimaryKeepalive {
        wal_end: r.u64()?,
        send_time: r.i64()?,
        reply_requested: decode_flag(r.u8()?, "keepalive reply flag")?,
      },
      b'r' => Self::StandbyStatusUpdate {
        write_lsn: r.u64()?,
        flush_lsn: r.u64()?,
        apply_lsn: r.u64()?,
        reply_time: r.i64()?,
        reply_requested: decode_flag(r.u8()?, "standby reply flag")?,
      },
      b'h' => Self::HotStandbyFeedback {
        send_time: r.i64()?,
        xmin: r.u32()?,
        xmin_epoch: r.u32()?,
        catalog_xmin: r.u32()?,
        catalog_xmin_epoch: r.u32()?,
      },
      tag => return Err(ProtoError::UnknownTag(tag)),
    };
    r.finish()?;
    Ok(message)
  }

  /// Appends one replication frame, without the surrounding `CopyData` tag.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::XLogData {
        wal_start,
        wal_end,
        send_time,
        data,
      } => {
        write::u8(out, b'w');
        write::u64(out, *wal_start);
        write::u64(out, *wal_end);
        write::i64(out, *send_time);
        out.extend_from_slice(data);
      }
      Self::PrimaryKeepalive {
        wal_end,
        send_time,
        reply_requested,
      } => {
        write::u8(out, b'k');
        write::u64(out, *wal_end);
        write::i64(out, *send_time);
        write::u8(out, u8::from(*reply_requested));
      }
      Self::StandbyStatusUpdate {
        write_lsn,
        flush_lsn,
        apply_lsn,
        reply_time,
        reply_requested,
      } => {
        write::u8(out, b'r');
        write::u64(out, *write_lsn);
        write::u64(out, *flush_lsn);
        write::u64(out, *apply_lsn);
        write::i64(out, *reply_time);
        write::u8(out, u8::from(*reply_requested));
      }
      Self::HotStandbyFeedback {
        send_time,
        xmin,
        xmin_epoch,
        catalog_xmin,
        catalog_xmin_epoch,
      } => {
        write::u8(out, b'h');
        write::i64(out, *send_time);
        write::u32(out, *xmin);
        write::u32(out, *xmin_epoch);
        write::u32(out, *catalog_xmin);
        write::u32(out, *catalog_xmin_epoch);
      }
    }
    Ok(())
  }
}

/// `pgoutput` protocol version negotiated by `START_REPLICATION`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum PgOutputVersion {
  /// Transactional messages only.
  V1 = 1,
  /// Streaming transactions.
  V2 = 2,
  /// Streaming with two-phase commit.
  V3 = 3,
  /// Parallel streaming with the extended abort record.
  V4 = 4,
}

impl PgOutputVersion {
  /// Decodes a `proto_version` value in `1..=4`.
  pub const fn from_u8(value: u8) -> Option<Self> {
    match value {
      1 => Some(Self::V1),
      2 => Some(Self::V2),
      3 => Some(Self::V3),
      4 => Some(Self::V4),
      _ => None,
    }
  }

  /// Wire value of the version.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }
}

/// One column of a `Relation` message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgOutputColumn<'a> {
  /// Column flag; [`COLUMN_FLAG_PART_OF_KEY`] marks a replica identity key.
  pub flag: u8,
  /// Column name.
  pub name: &'a str,
  /// Publisher type OID.
  pub data_type: u32,
  /// Type modifier, `-1` when unspecified.
  pub type_modifier: i32,
}

impl PgOutputColumn<'_> {
  /// Whether the column belongs to the replica identity key.
  #[inline]
  pub const fn is_part_of_key(self) -> bool {
    self.flag & COLUMN_FLAG_PART_OF_KEY != 0
  }
}

/// One column value in a `TupleData`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TupleValue<'a> {
  /// SQL NULL (`'n'`).
  Null,
  /// Unchanged TOAST value (`'u'`).
  Toast,
  /// Text representation (`'t'`).
  Text(&'a [u8]),
  /// Binary representation (`'b'`).
  Binary(&'a [u8]),
}

/// A decoded `TupleData` record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TupleData<'a> {
  /// Column values in relation order.
  pub col_li: Vec<TupleValue<'a>>,
}

/// Old tuple carried by `Update` and `Delete`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OldTuple<'a> {
  /// Replica identity key tuple (`'K'`).
  Key(TupleData<'a>),
  /// Full old tuple (`'O'`).
  Full(TupleData<'a>),
}

/// One `pgoutput` logical decoding message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgOutputMsg<'a> {
  /// Transaction start (`'B'`).
  Begin {
    /// Final LSN of the transaction.
    final_lsn: u64,
    /// Commit time in microseconds since the PostgreSQL epoch.
    commit_time: i64,
    /// Transaction id.
    xid: u32,
  },
  /// Transaction end (`'C'`).
  Commit {
    /// Commit flag.
    flag: u8,
    /// Commit LSN.
    commit_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Commit time in microseconds since the PostgreSQL epoch.
    commit_time: i64,
  },
  /// Origin of the changes (`'O'`).
  Origin {
    /// Commit LSN on the origin node.
    origin_lsn: u64,
    /// Origin name.
    name: &'a str,
  },
  /// Logical decoding message (`'M'`).
  Message {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Message flags; bit `0x01` marks a transactional message.
    flag: u8,
    /// LSN of the message.
    lsn: u64,
    /// Message prefix.
    prefix: &'a str,
    /// Message content; `None` when the publisher sent a NULL body.
    content: Option<&'a [u8]>,
  },
  /// Extension type announcement (`'Y'`).
  Type {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Publisher type OID.
    remote_oid: u32,
    /// Type schema.
    nspname: &'a str,
    /// Type name.
    typname: &'a str,
  },
  /// Relation metadata (`'R'`).
  Relation {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Relation OID.
    rel_id: u32,
    /// Relation schema.
    nspname: &'a str,
    /// Relation name.
    relname: &'a str,
    /// Replica identity setting.
    replica_identity: u8,
    /// Column metadata.
    col_li: Vec<PgOutputColumn<'a>>,
  },
  /// Two-phase prepare start (`'b'`, v3).
  BeginPrepare {
    /// Final LSN of the transaction.
    final_lsn: u64,
    /// End LSN of the prepare record.
    end_lsn: u64,
    /// Prepare time in microseconds since the PostgreSQL epoch.
    prepare_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
  /// Row insert (`'I'`).
  Insert {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Relation OID.
    rel_id: u32,
    /// New tuple.
    tuple: TupleData<'a>,
  },
  /// Row update (`'U'`).
  Update {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Relation OID.
    rel_id: u32,
    /// Optional old tuple.
    old: Option<OldTuple<'a>>,
    /// New tuple.
    tuple: TupleData<'a>,
  },
  /// Row delete (`'D'`).
  Delete {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Relation OID.
    rel_id: u32,
    /// Replica identity tuple.
    old: OldTuple<'a>,
  },
  /// Table truncation (`'T'`).
  Truncate {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Truncate options.
    opt: u8,
    /// Truncated relation OIDs.
    rel_id_li: Vec<u32>,
  },
  /// Streaming transaction start (`'S'`, v2).
  StreamStart {
    /// Transaction id.
    xid: u32,
    /// Whether this is the first segment.
    first_seg: u8,
  },
  /// Streaming transaction end (`'E'`, v2).
  StreamStop,
  /// Streaming transaction commit (`'c'`, v2).
  StreamCommit {
    /// Transaction id.
    xid: u32,
    /// Commit flag.
    flag: u8,
    /// Commit LSN.
    commit_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Commit time in microseconds since the PostgreSQL epoch.
    commit_time: i64,
  },
  /// Streaming transaction abort (`'A'`, v2; extended in v4).
  StreamAbort {
    /// Transaction id.
    xid: u32,
    /// Subtransaction id.
    subxid: u32,
    /// Abort LSN; present from v4.
    abort_lsn: Option<u64>,
    /// Abort time in microseconds since the PostgreSQL epoch; present from v4.
    abort_time: Option<i64>,
  },
  /// Two-phase prepare (`'P'`, v3).
  Prepare {
    /// Prepare flag.
    flag: u8,
    /// Prepare LSN.
    prepare_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Prepare time in microseconds since the PostgreSQL epoch.
    prepare_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
  /// Prepared transaction commit (`'K'`, v3).
  CommitPrepared {
    /// Commit flag.
    flag: u8,
    /// Commit LSN.
    commit_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Commit time in microseconds since the PostgreSQL epoch.
    commit_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
  /// Prepared transaction rollback (`'r'`, v3).
  RollbackPrepared {
    /// Rollback flag.
    flag: u8,
    /// Prepare end LSN.
    prepare_end_lsn: u64,
    /// Rollback end LSN.
    rollback_end_lsn: u64,
    /// Prepare time in microseconds since the PostgreSQL epoch.
    prepare_time: i64,
    /// Rollback time in microseconds since the PostgreSQL epoch.
    rollback_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
  /// Streaming two-phase prepare (`'p'`, v3).
  ///
  /// The wire layout is identical to `Prepare`: the flag precedes the LSN
  /// fields and the global id.
  StreamPrepare {
    /// Prepare flag.
    flag: u8,
    /// Prepare LSN.
    prepare_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Prepare time in microseconds since the PostgreSQL epoch.
    prepare_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
}

impl<'a> PgOutputMsg<'a> {
  /// Decodes one non-streaming `pgoutput` message under the negotiated version.
  pub fn parse(version: PgOutputVersion, raw: &'a [u8]) -> Result<Self> {
    Self::parse_in_stream(version, false, raw)
  }

  /// Decodes one `pgoutput` message, expecting leading streaming `xid` fields
  /// on `Message`, `Type`, and `Relation` when `in_streaming` is `true`.
  pub fn parse_in_stream(
    version: PgOutputVersion,
    in_streaming: bool,
    raw: &'a [u8],
  ) -> Result<Self> {
    let mut r = Reader::new(raw);
    let tag = r.u8()?;
    let message = match tag {
      b'B' => Self::Begin {
        final_lsn: r.u64()?,
        commit_time: r.i64()?,
        xid: r.u32()?,
      },
      b'C' => Self::Commit {
        flag: r.u8()?,
        commit_lsn: r.u64()?,
        end_lsn: r.u64()?,
        commit_time: r.i64()?,
      },
      b'O' => Self::Origin {
        origin_lsn: r.u64()?,
        name: r.cstr()?,
      },
      b'M' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let flag = r.u8()?;
        let lsn = r.u64()?;
        let prefix = r.cstr()?;
        let content = match nullable_len(r.i32()?, "logical message length")? {
          Some(len) => Some(r.take(len)?),
          None => None,
        };
        Self::Message {
          stream_xid,
          flag,
          lsn,
          prefix,
          content,
        }
      }
      b'Y' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let remote_oid = r.u32()?;
        let nspname = normalize_nspname(r.cstr()?);
        let typname = r.cstr()?;
        Self::Type {
          stream_xid,
          remote_oid,
          nspname,
          typname,
        }
      }
      b'R' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_id = r.u32()?;
        let nspname = normalize_nspname(r.cstr()?);
        let relname = r.cstr()?;
        let replica_identity = r.u8()?;
        let col_cnt = check_field_count(r.i16()?, "relation column count")?;
        let mut col_li = Vec::with_capacity(col_cnt.min(r.remaining() / 10));
        for _ in 0..col_cnt {
          let flag = r.u8()?;
          let name = r.cstr()?;
          let data_type = r.u32()?;
          let type_modifier = r.i32()?;
          col_li.push(PgOutputColumn {
            flag,
            name,
            data_type,
            type_modifier,
          });
        }
        Self::Relation {
          stream_xid,
          rel_id,
          nspname,
          relname,
          replica_identity,
          col_li,
        }
      }
      b'I' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_id = r.u32()?;
        expect_tag(&mut r, b'N')?;
        Self::Insert {
          stream_xid,
          rel_id,
          tuple: decode_tuple_data(&mut r)?,
        }
      }
      b'U' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_id = r.u32()?;
        let marker = r.u8()?;
        let old = match marker {
          b'K' => Some(OldTuple::Key(decode_tuple_data(&mut r)?)),
          b'O' => Some(OldTuple::Full(decode_tuple_data(&mut r)?)),
          b'N' => None,
          _ => return Err(ProtoError::UnknownTag(marker)),
        };
        if old.is_some() {
          expect_tag(&mut r, b'N')?;
        }
        Self::Update {
          stream_xid,
          rel_id,
          old,
          tuple: decode_tuple_data(&mut r)?,
        }
      }
      b'D' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_id = r.u32()?;
        let marker = r.u8()?;
        let old = match marker {
          b'K' => OldTuple::Key(decode_tuple_data(&mut r)?),
          b'O' => OldTuple::Full(decode_tuple_data(&mut r)?),
          _ => return Err(ProtoError::UnknownTag(marker)),
        };
        Self::Delete {
          stream_xid,
          rel_id,
          old,
        }
      }
      b'T' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_cnt = r.u32()?;
        let cnt = usize::try_from(rel_cnt)
          .map_err(|_| ProtoError::BadNumber("truncate relation count", i64::from(rel_cnt)))?;
        if cnt > MAX_FIELD_COUNT {
          return Err(ProtoError::LengthLimit {
            what: "truncate relation count",
            len: cnt,
          });
        }
        let opt = r.u8()?;
        let mut rel_id_li = Vec::with_capacity(cnt.min(r.remaining() / 4));
        for _ in 0..cnt {
          rel_id_li.push(r.u32()?);
        }
        Self::Truncate {
          stream_xid,
          opt,
          rel_id_li,
        }
      }
      b'S' => {
        require_version(version, PgOutputVersion::V2)?;
        Self::StreamStart {
          xid: r.u32()?,
          first_seg: r.u8()?,
        }
      }
      b'E' => {
        require_version(version, PgOutputVersion::V2)?;
        Self::StreamStop
      }
      b'c' => {
        require_version(version, PgOutputVersion::V2)?;
        Self::StreamCommit {
          xid: r.u32()?,
          flag: r.u8()?,
          commit_lsn: r.u64()?,
          end_lsn: r.u64()?,
          commit_time: r.i64()?,
        }
      }
      b'A' => {
        require_version(version, PgOutputVersion::V2)?;
        let xid = r.u32()?;
        let subxid = r.u32()?;
        // PostgreSQL only appends the abort LSN and time under
        // `streaming = 'parallel'`, so the 16 extra bytes are optional even in
        // protocol v4.
        let (abort_lsn, abort_time) = if version >= PgOutputVersion::V4 && r.remaining() > 0 {
          (Some(r.u64()?), Some(r.i64()?))
        } else {
          (None, None)
        };
        Self::StreamAbort {
          xid,
          subxid,
          abort_lsn,
          abort_time,
        }
      }
      b'b' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::BeginPrepare {
          final_lsn: r.u64()?,
          end_lsn: r.u64()?,
          prepare_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      b'P' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::Prepare {
          flag: r.u8()?,
          prepare_lsn: r.u64()?,
          end_lsn: r.u64()?,
          prepare_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      b'K' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::CommitPrepared {
          flag: r.u8()?,
          commit_lsn: r.u64()?,
          end_lsn: r.u64()?,
          commit_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      b'r' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::RollbackPrepared {
          flag: r.u8()?,
          prepare_end_lsn: r.u64()?,
          rollback_end_lsn: r.u64()?,
          prepare_time: r.i64()?,
          rollback_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      b'p' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::StreamPrepare {
          flag: r.u8()?,
          prepare_lsn: r.u64()?,
          end_lsn: r.u64()?,
          prepare_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      tag => return Err(ProtoError::UnknownTag(tag)),
    };
    r.finish()?;
    Ok(message)
  }

  /// Appends one `pgoutput` message under the negotiated version.
  ///
  /// On failure the buffer is truncated back to its starting length.
  pub fn encode(&self, version: PgOutputVersion, out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    let res = self.encode_inner(version, out);
    if res.is_err() {
      out.truncate(start);
    }
    res
  }

  fn encode_inner(&self, version: PgOutputVersion, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::Begin {
        final_lsn,
        commit_time,
        xid,
      } => {
        write::u8(out, b'B');
        write::u64(out, *final_lsn);
        write::i64(out, *commit_time);
        write::u32(out, *xid);
      }
      Self::Commit {
        flag,
        commit_lsn,
        end_lsn,
        commit_time,
      } => {
        write::u8(out, b'C');
        write::u8(out, *flag);
        write::u64(out, *commit_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *commit_time);
      }
      Self::Origin { origin_lsn, name } => {
        write::u8(out, b'O');
        write::u64(out, *origin_lsn);
        write::cstr(out, name)?;
      }
      Self::Message {
        stream_xid,
        flag,
        lsn,
        prefix,
        content,
      } => {
        write::u8(out, b'M');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u8(out, *flag);
        write::u64(out, *lsn);
        write::cstr(out, prefix)?;
        match content {
          Some(content) => {
            write::i32(
              out,
              i32::try_from(content.len()).map_err(|_| ProtoError::TooLarge)?,
            );
            out.extend_from_slice(content);
          }
          // PostgreSQL never writes a negative message length here.
          None => write::i32(out, 0),
        }
      }
      Self::Type {
        stream_xid,
        remote_oid,
        nspname,
        typname,
      } => {
        write::u8(out, b'Y');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *remote_oid);
        write::cstr(out, nspname)?;
        write::cstr(out, typname)?;
      }
      Self::Relation {
        stream_xid,
        rel_id,
        nspname,
        relname,
        replica_identity,
        col_li,
      } => {
        write::u8(out, b'R');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *rel_id);
        write::cstr(out, nspname)?;
        write::cstr(out, relname)?;
        write::u8(out, *replica_identity);
        write::i16(out, write::count_i16(col_li.len())?);
        for col in col_li {
          write::u8(out, col.flag);
          write::cstr(out, col.name)?;
          write::u32(out, col.data_type);
          write::i32(out, col.type_modifier);
        }
      }
      Self::BeginPrepare {
        final_lsn,
        end_lsn,
        prepare_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'b');
        write::u64(out, *final_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *prepare_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
      Self::Insert {
        stream_xid,
        rel_id,
        tuple,
      } => {
        write::u8(out, b'I');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *rel_id);
        write::u8(out, b'N');
        encode_tuple_data(tuple, out)?;
      }
      Self::Update {
        stream_xid,
        rel_id,
        old,
        tuple,
      } => {
        write::u8(out, b'U');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *rel_id);
        if let Some(old) = old {
          encode_old_tuple(old, out)?;
        }
        write::u8(out, b'N');
        encode_tuple_data(tuple, out)?;
      }
      Self::Delete {
        stream_xid,
        rel_id,
        old,
      } => {
        write::u8(out, b'D');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *rel_id);
        encode_old_tuple(old, out)?;
      }
      Self::Truncate {
        stream_xid,
        opt,
        rel_id_li,
      } => {
        let cnt = u32::try_from(rel_id_li.len()).map_err(|_| ProtoError::TooLarge)?;
        write::u8(out, b'T');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, cnt);
        write::u8(out, *opt);
        for rel_id in rel_id_li {
          write::u32(out, *rel_id);
        }
      }
      Self::StreamStart { xid, first_seg } => {
        require_version(version, PgOutputVersion::V2)?;
        write::u8(out, b'S');
        write::u32(out, *xid);
        write::u8(out, *first_seg);
      }
      Self::StreamStop => {
        require_version(version, PgOutputVersion::V2)?;
        write::u8(out, b'E');
      }
      Self::StreamCommit {
        xid,
        flag,
        commit_lsn,
        end_lsn,
        commit_time,
      } => {
        require_version(version, PgOutputVersion::V2)?;
        write::u8(out, b'c');
        write::u32(out, *xid);
        write::u8(out, *flag);
        write::u64(out, *commit_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *commit_time);
      }
      Self::StreamAbort {
        xid,
        subxid,
        abort_lsn,
        abort_time,
      } => {
        require_version(version, PgOutputVersion::V2)?;
        write::u8(out, b'A');
        write::u32(out, *xid);
        write::u32(out, *subxid);
        match (abort_lsn, abort_time) {
          (Some(lsn), Some(time)) => {
            require_version(version, PgOutputVersion::V4)?;
            write::u64(out, *lsn);
            write::i64(out, *time);
          }
          (None, None) => {}
          _ => return Err(ProtoError::BadValue("stream abort payload")),
        }
      }
      Self::Prepare {
        flag,
        prepare_lsn,
        end_lsn,
        prepare_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'P');
        write::u8(out, *flag);
        write::u64(out, *prepare_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *prepare_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
      Self::CommitPrepared {
        flag,
        commit_lsn,
        end_lsn,
        commit_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'K');
        write::u8(out, *flag);
        write::u64(out, *commit_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *commit_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
      Self::RollbackPrepared {
        flag,
        prepare_end_lsn,
        rollback_end_lsn,
        prepare_time,
        rollback_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'r');
        write::u8(out, *flag);
        write::u64(out, *prepare_end_lsn);
        write::u64(out, *rollback_end_lsn);
        write::i64(out, *prepare_time);
        write::i64(out, *rollback_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
      Self::StreamPrepare {
        flag,
        prepare_lsn,
        end_lsn,
        prepare_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'p');
        write::u8(out, *flag);
        write::u64(out, *prepare_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *prepare_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
    }
    Ok(())
  }
}

/// Maps the wire's empty schema name to `pg_catalog`, as
/// `logicalrep_read_namespace` does for catalog objects.
#[inline]
fn normalize_nspname(name: &str) -> &str {
  if name.is_empty() { "pg_catalog" } else { name }
}

/// Rejects a message introduced after `version`.
fn require_version(version: PgOutputVersion, min: PgOutputVersion) -> Result<()> {
  if version < min {
    return Err(ProtoError::BadValue("pgoutput protocol version"));
  }
  Ok(())
}

/// Reads the optional leading streaming transaction id of `Message`, `Type`, and `Relation`.
///
/// Inside a streaming transaction from protocol v2+, PostgreSQL sends `Int32`
/// `xid` immediately after the message tag byte.
fn decode_stream_xid(
  r: &mut Reader<'_>,
  version: PgOutputVersion,
  in_streaming: bool,
) -> Result<Option<u32>> {
  if !in_streaming {
    return Ok(None);
  }
  require_version(version, PgOutputVersion::V2)?;
  Ok(Some(r.u32()?))
}

/// Writes the optional leading streaming transaction id of `Message`, `Type`, and `Relation`.
fn encode_stream_xid(out: &mut Vec<u8>, xid: Option<u32>, version: PgOutputVersion) -> Result<()> {
  if let Some(xid) = xid {
    require_version(version, PgOutputVersion::V2)?;
    write::u32(out, xid);
  }
  Ok(())
}

/// Decodes a boolean wire flag.
fn decode_flag(value: u8, what: &'static str) -> Result<bool> {
  match value {
    0 => Ok(false),
    1 => Ok(true),
    _ => Err(ProtoError::BadValue(what)),
  }
}

/// Consumes one expected marker byte.
fn expect_tag(r: &mut Reader<'_>, expected: u8) -> Result<()> {
  let tag = r.u8()?;
  if tag == expected {
    Ok(())
  } else {
    Err(ProtoError::UnknownTag(tag))
  }
}

/// Decodes the `Int16` column count and every column of one `TupleData`.
fn decode_tuple_data<'a>(r: &mut Reader<'a>) -> Result<TupleData<'a>> {
  let col_cnt = check_field_count(r.i16()?, "tuple column count")?;
  let mut col_li = Vec::with_capacity(col_cnt.min(r.remaining() / 5));
  for _ in 0..col_cnt {
    col_li.push(match r.u8()? {
      b'n' => TupleValue::Null,
      b'u' => TupleValue::Toast,
      b't' => {
        let len = nullable_len(r.i32()?, "tuple text length")?
          .ok_or(ProtoError::BadValue("tuple text length"))?;
        TupleValue::Text(r.take(len)?)
      }
      b'b' => {
        let len = nullable_len(r.i32()?, "tuple binary length")?
          .ok_or(ProtoError::BadValue("tuple binary length"))?;
        TupleValue::Binary(r.take(len)?)
      }
      tag => return Err(ProtoError::UnknownTag(tag)),
    });
  }
  Ok(TupleData { col_li })
}

/// Appends one `TupleData` without its `'N'`, `'K'` or `'O'` marker.
fn encode_tuple_data(tuple: &TupleData<'_>, out: &mut Vec<u8>) -> Result<()> {
  write::i16(out, write::count_i16(tuple.col_li.len())?);
  for value in &tuple.col_li {
    match value {
      TupleValue::Null => write::u8(out, b'n'),
      TupleValue::Toast => write::u8(out, b'u'),
      TupleValue::Text(data) => {
        write::u8(out, b't');
        write::i32(
          out,
          i32::try_from(data.len()).map_err(|_| ProtoError::TooLarge)?,
        );
        out.extend_from_slice(data);
      }
      TupleValue::Binary(data) => {
        write::u8(out, b'b');
        write::i32(
          out,
          i32::try_from(data.len()).map_err(|_| ProtoError::TooLarge)?,
        );
        out.extend_from_slice(data);
      }
    }
  }
  Ok(())
}

/// Appends one old tuple with its `'K'` or `'O'` marker.
fn encode_old_tuple(old: &OldTuple<'_>, out: &mut Vec<u8>) -> Result<()> {
  match old {
    OldTuple::Key(tuple) => {
      write::u8(out, b'K');
      encode_tuple_data(tuple, out)
    }
    OldTuple::Full(tuple) => {
      write::u8(out, b'O');
      encode_tuple_data(tuple, out)
    }
  }
}
