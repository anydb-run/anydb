//! Host pattern matching shared by the dictionary filter and the listener.
//!
//! MariaDB accounts are `'user'@'host'` pairs. The host half is a glob over the
//! client address, where `%` matches any sequence and `_` matches one byte; a
//! backslash makes the next byte literal. An IPv4 or IPv6 network with a prefix
//! length (`10.0.0.0/8`, `2001:db8::/32`) matches every address inside the
//! network's masked prefix. Matching is ASCII case-insensitive, mirroring the
//! server's host comparison.
//!
//! The listener and the tenant auth plane already share
//! [`anydb_base::host_match`], so this module re-exports it instead of keeping
//! a second CIDR or glob implementation.

pub use anydb_base::host_match;
