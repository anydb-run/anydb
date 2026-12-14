//! Asynchronous per-core spill manager.
//!
//! A sealed run is a `anydb_frame` frame (CRC32 plus adaptive LZ4) holding
//! column values, optionally followed by an independently CRC32-protected
//! static filter. The filter is only consulted after its checksum matches,
//! because the borrowed `xor_filter` views validate layout, not fingerprints.
//! A mismatch drops the filter and falls back to scanning the run.
//!
//! The manager registers with the core scheduler so a cancelled statement's
//! runs are released by `Drop`, which also unregisters the hook. The reclaim
//! callback never touches a live manager: an operator owns its runs until it
//! is dropped, so a slow merge cannot lose its partitions to an idle tick.

use core::{
  cell::{Cell, Ref, RefCell, RefMut},
  future::Future,
  mem::take,
  str::{FromStr, from_utf8},
};
use std::{borrow::Cow, fs, path::PathBuf, rc::Rc};

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlArray, SqlDecimal, SqlType, crc32};
use anydb_frame::Frame;
use anydb_kv::KvClient;
use anydb_sql_dialect::SqlDialect;
use anydb_tuple::{KeyDatum, encode_key_li};
use hio::fs::{open, read, remove_file, write_owned};
use hio_buf::AlignedBuf;
use ihash::HashMap;
use jiff::Timestamp;
use uuid::Uuid;
use xor_filter::{DEFAULT_MAX_LEN, RangeDigest, push_prefix_hash_after};

use crate::{
  chunk::{DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  runtime_filter::{
    RuntimeFilter, canonical_encode_datum_unified, canonical_hash, probe_blob, probe_range_blob,
    range_blob,
  },
};

include!("spill/device.rs");

include!("spill/manager.rs");

include!("spill/reader.rs");

include!("spill/codec.rs");
