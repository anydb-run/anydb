//! Asynchronous per-core spill manager.
//!
//! A sealed run is a `tier_codec` frame (CRC32C plus adaptive LZ4) holding
//! column values, optionally followed by an independently CRC32C-protected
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
  pin::pin,
};
use std::{
  collections::VecDeque,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{MAX_SMALL_SCALE, OwnedDatum};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::SqlDialect;
use crc32c_simd::crc32c;
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt, HashSet, hash64};
use tier_codec::{
  CodecError, CodecKind, DEFAULT_MAX_FRAME_RAW_BYTES, DefaultCodecPolicy, TierProfile,
  with_local_tier_codec,
};

use crate::{
  chunk::{DataChunk, DataRow},
  context::{ExecBackend, ExecContext},
  error::{Error, Result},
  eval::SysViewHostSpi,
  runtime_filter::{RuntimeFilter, canonical_hash, probe_blob},
};

include!("spill/device.rs");

include!("spill/discard.rs");

include!("spill/manager.rs");

include!("spill/reader.rs");

include!("spill/text_lane.rs");

include!("spill/block_v3.rs");

include!("spill/codec.rs");
