//! Asynchronous per-core spill manager.
//!
//! A sealed run is a `lz4_frame` frame (CRC32 plus adaptive LZ4) holding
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
};
use std::{collections::VecDeque, fs, path::PathBuf, rc::Rc};

use anydb_base::{Datum, OwnedDatum, SqlType};
use crc32fast::hash as crc32;
use anydb_spi_kv::KvStore;
use anydb_sql_dialect::SqlDialect;
use hio::fs::remove_file;
use ihash::HashMap;
use lz4_frame::Frame;

use crate::{
  chunk::{DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  runtime_filter::{RuntimeFilter, canonical_hash, probe_blob},
};

include!("spill/device.rs");

include!("spill/manager.rs");

include!("spill/reader.rs");

include!("spill/codec.rs");
