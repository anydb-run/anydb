//! DDL lifecycle, recovery, lease and garbage collection tests.

mod barrier;
mod column_resume;
mod common;
mod epoch_sequence;
mod flashback;
mod gc;
mod gc_lock_contract;
mod gc_route;
mod gc_valkey;
mod gc_watermark;
mod gin_resume;
mod index;
mod index_family;
mod index_merge;
mod lease_expiry;
mod r2g;
mod r3f2;
mod r6s4_archive_order;
mod r9k7_column_barrier;
mod r9k15_schema_shard_concurrent;
mod r9k5a_lease_renew_liveness;
mod r9k7a_table_name_atomic;
mod r9k7b_identity_reset_yield;
mod r9k8_index_backfill;
mod r9k8a_flashback_write_mutex;
mod table;
