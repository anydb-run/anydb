//! Configuration and runtime library for `anydb-compactd`.

mod config;

pub use config::{
  CompactCfg, ConfigErr, DEFAULT_CONFIG_PATH, load_config, parse_config, validate_config,
};
